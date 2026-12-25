#include "s3/util/http.hh"

#include <algorithm>
#include <cctype>
#include <cstring>
#include <utility>
#include <vector>

#include <boost/algorithm/string/classification.hpp>
#include <boost/algorithm/string/split.hpp>
#include <seastar/http/url.hh>

namespace s3 {

http_op op_from_method(const char *method)
{
  if (!method)
    return OP_UNKNOWN;
  if (strcmp(method, "GET") == 0)
    return OP_GET;
  if (strcmp(method, "PUT") == 0)
    return OP_PUT;
  if (strcmp(method, "DELETE") == 0)
    return OP_DELETE;
  if (strcmp(method, "HEAD") == 0)
    return OP_HEAD;
  if (strcmp(method, "POST") == 0)
    return OP_POST;
  if (strcmp(method, "COPY") == 0)
    return OP_COPY;
  if (strcmp(method, "OPTIONS") == 0)
    return OP_OPTIONS;

  return OP_UNKNOWN;
}

seastar::sstring url_encode_s3(std::string_view input) {
    static constexpr char hex[] = "0123456789ABCDEF";
    std::vector<char> out;
    out.reserve(input.size());
    for (unsigned char c : input) {
        if ((c >= 'A' && c <= 'Z') ||
            (c >= 'a' && c <= 'z') ||
            (c >= '0' && c <= '9') ||
            c == '*' || c == '-' || c == '.' || c == '_') {
            out.push_back(static_cast<char>(c));
        } else if (c == ' ') {
            out.push_back('+');
        } else {
            out.push_back('%');
            out.push_back(hex[(c >> 4) & 0xF]);
            out.push_back(hex[c & 0xF]);
        }
    }
    return seastar::sstring(out.data(), out.size());
}

// Strict percent-decoding for query components: leaves '+' literal instead of mapping to ' '.
// Validates hex escapes first because http::internal::path_decode() does not reject non-hex digits.
bool percent_decode_query_component(std::string_view in, seastar::sstring& out) {
    for (size_t i = 0; i < in.size(); ++i) {
        if (in[i] == '%') {
            if (i + 2 >= in.size()
                    || !std::isxdigit(static_cast<unsigned char>(in[i + 1]))
                    || !std::isxdigit(static_cast<unsigned char>(in[i + 2]))) {
                return false;
            }
            i += 2;
        }
    }
    return seastar::http::internal::path_decode(in, out);
}

// Preserves valid %XX escapes (uppercasing hex digits) to avoid double-encoding S3 keys,
// while encoding any raw non-unreserved bytes other than '/'. Redundant slashes are kept as-is per S3 spec.
std::string build_canonical_uri(std::string_view raw_url) {
    const size_t qpos = raw_url.find('?');
    std::string_view path = (qpos == std::string_view::npos) ? raw_url : raw_url.substr(0, qpos);
    if (path.empty()) {
        return "/";
    }

    std::string out;
    out.reserve(path.size());
    for (size_t i = 0; i < path.size(); ++i) {
        if (path[i] == '%' && i + 2 < path.size()
                && std::isxdigit(static_cast<unsigned char>(path[i + 1]))
                && std::isxdigit(static_cast<unsigned char>(path[i + 2]))) {
            out.push_back('%');
            out.push_back(static_cast<char>(std::toupper(static_cast<unsigned char>(path[i + 1]))));
            out.push_back(static_cast<char>(std::toupper(static_cast<unsigned char>(path[i + 2]))));
            i += 2;
        } else if (path[i] == '/') {
            out.push_back('/');
        } else {
            out += seastar::http::internal::url_encode(path.substr(i, 1));
        }
    }
    return out;
}

std::string build_canonical_query_string(std::string_view raw_url) {
    const size_t qpos = raw_url.find('?');
    if (qpos == std::string_view::npos || qpos + 1 >= raw_url.size()) {
        return {};
    }

    std::string_view qs = raw_url.substr(qpos + 1);
    std::vector<seastar::sstring> raw_params;
    boost::split(raw_params, qs, boost::is_any_of("&"));

    std::vector<std::pair<seastar::sstring, seastar::sstring>> params;
    params.reserve(raw_params.size());
    for (const seastar::sstring& part : raw_params) {
        if (part.empty()) {
            continue;
        }
        const std::string_view part_sv = part;
        const size_t eq = part_sv.find('=');
        const std::string_view raw_k = (eq == std::string_view::npos) ? part_sv : part_sv.substr(0, eq);
        const std::string_view raw_v = (eq == std::string_view::npos) ? std::string_view{} : part_sv.substr(eq + 1);
        seastar::sstring dec_k, dec_v;
        seastar::sstring enc_k = percent_decode_query_component(raw_k, dec_k)
                ? seastar::http::internal::url_encode(dec_k)
                : seastar::http::internal::url_encode(raw_k);
        seastar::sstring enc_v = percent_decode_query_component(raw_v, dec_v)
                ? seastar::http::internal::url_encode(dec_v)
                : seastar::http::internal::url_encode(raw_v);
        params.emplace_back(std::move(enc_k), std::move(enc_v));
    }

    std::sort(params.begin(), params.end());
    std::string out;
    for (size_t i = 0; i < params.size(); ++i) {
        if (i > 0) {
            out.push_back('&');
        }
        out += params[i].first;
        out.push_back('=');
        out += params[i].second;
    }
    return out;
}

} // namespace s3
