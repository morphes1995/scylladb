#include "utils.hh"
#include <array>
#include <cctype>
#include <charconv>
#include <cstdio>
#include <cstring>
#include <ctime>
#include <stdexcept>
#include <vector>

#include <fmt/format.h>
#include <gnutls/crypto.h>

#include "bytes.hh"
#include "utils/base64.hh"

namespace s3{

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


int32_t bucket_shard(const seastar::sstring& key, int max_shards) {
    uint32_t hash = 0;
    const char *str = key.c_str();
    int length = key.size();
	while (length--) {
		unsigned char c = *str++;
		hash = (hash + (c << 4) + (c >> 4)) * 11;
	}
    hash = hash ^ ((hash & 0xFF) << 24);

    return hash % max_shards;
}

seastar::sstring format_time_gmt(int64_t nanoseconds){
    std::chrono::nanoseconds duration(nanoseconds);
    std::chrono::system_clock::time_point tp(
        std::chrono::duration_cast<std::chrono::system_clock::duration>(duration)
    );

    std::time_t time = std::chrono::system_clock::to_time_t(tp);
    std::tm gmt_time{};
    gmtime_r(&time, &gmt_time);

    char buffer[100];
    std::strftime(buffer, sizeof(buffer), "%a, %d %b %Y %H:%M:%S GMT", &gmt_time);
    return seastar::sstring(buffer);
}

seastar::sstring format_time_iso8601(int64_t nanoseconds) {
    std::chrono::nanoseconds duration(nanoseconds);
    auto secs = std::chrono::duration_cast<std::chrono::seconds>(duration);
    auto millis = std::chrono::duration_cast<std::chrono::milliseconds>(duration - secs).count();
    if (millis < 0) {
        secs -= std::chrono::seconds(1);
        millis += 1000;
    }
    std::time_t time = secs.count();
    std::tm gmt_time{};
    gmtime_r(&time, &gmt_time);

    char buf[100];
    size_t n = std::strftime(buf, sizeof(buf), "%Y-%m-%dT%H:%M:%S", &gmt_time);
    std::snprintf(buf + n, sizeof(buf) - n, ".%03ldZ", static_cast<long>(millis));
    return seastar::sstring(buf);
}

seastar::sstring xml_escape(std::string_view input) {
    std::vector<char> out;
    out.reserve(input.size());
    auto push_str = [&out] (std::string_view s) {
        out.insert(out.end(), s.begin(), s.end());
    };
    for (char c : input) {
        switch (c) {
            case '&':  push_str("&amp;"); break;
            case '<':  push_str("&lt;"); break;
            case '>':  push_str("&gt;"); break;
            case '"':  push_str("&quot;"); break;
            case '\'': push_str("&apos;"); break;
            default:   out.push_back(c); break;
        }
    }
    return seastar::sstring(out.data(), out.size());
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

bool parse_uint32(std::string_view sv, uint32_t& out) {
    if (sv.empty()) {
        return false;
    }
    uint32_t val = 0;
    auto [ptr, ec] = std::from_chars(sv.data(), sv.data() + sv.size(), val);
    if (ec != std::errc{} || ptr != sv.data() + sv.size()) {
        return false;
    }
    out = val;
    return true;
}

std::string_view trim_ascii_whitespace(std::string_view sv) noexcept {
    while (!sv.empty() && std::isspace(static_cast<unsigned char>(sv.front()))) {
        sv.remove_prefix(1);
    }
    while (!sv.empty() && std::isspace(static_cast<unsigned char>(sv.back()))) {
        sv.remove_suffix(1);
    }
    return sv;
}

static bool is_ipv4_format(std::string_view sv) noexcept {
    int parts = 0;
    size_t pos = 0;
    while (pos <= sv.size()) {
        auto dot = sv.find('.', pos);
        auto seg = (dot == std::string_view::npos) ? sv.substr(pos) : sv.substr(pos, dot - pos);
        if (seg.empty() || seg.size() > 3) {
            return false;
        }
        uint32_t val = 0;
        for (char c : seg) {
            if (c < '0' || c > '9') {
                return false;
            }
            val = val * 10 + static_cast<uint32_t>(c - '0');
        }
        if (val > 255) {
            return false;
        }
        ++parts;
        if (dot == std::string_view::npos) {
            break;
        }
        pos = dot + 1;
    }
    return parts == 4;
}

bool validate_bucket_name(std::string_view bucket) noexcept {
    if (bucket.size() < 3 || bucket.size() > 63) {
        return false;
    }
    auto is_lower_alnum = [] (char c) noexcept {
        return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9');
    };
    if (!is_lower_alnum(bucket.front()) || !is_lower_alnum(bucket.back())) {
        return false;
    }
    char prev = '\0';
    for (char c : bucket) {
        if (!is_lower_alnum(c) && c != '-' && c != '.') {
            return false;
        }
        if (c == '.' && prev == '.') {
            return false;
        }
        prev = c;
    }
    if (is_ipv4_format(bucket)) {
        return false;
    }
    return true;
}

bool validate_user_id(std::string_view user_id) noexcept {
    if (user_id.size() < 3 || user_id.size() > 64) {
        return false;
    }
    if (user_id == "default" || user_id.front() == '_') {
        return false;
    }
    for (char c : user_id) {
        const bool ok = (c >= 'A' && c <= 'Z')
                || (c >= 'a' && c <= 'z')
                || (c >= '0' && c <= '9')
                || c == '.' || c == '_' || c == '-';
        if (!ok) {
            return false;
        }
    }
    return true;
}

bool validate_secret_key(std::string_view secret_key) noexcept {
    if (secret_key.size() < 8 || secret_key.size() > 128) {
        return false;
    }
    for (char c : secret_key) {
        const auto uc = static_cast<unsigned char>(c);
        if (uc < 0x21 || uc > 0x7E) {
            return false;
        }
    }
    return true;
}

seastar::sstring generate_secret_key() {
    // 30 random bytes encode to exactly 40 Base64 characters with no '=' padding.
    std::array<uint8_t, 30> raw{};
    const int ret = gnutls_rnd(GNUTLS_RND_KEY, raw.data(), raw.size());
    if (ret != 0) {
        throw std::runtime_error(fmt::format("Failed to generate random secret key ({}): {}", ret, gnutls_strerror(ret)));
    }
    return seastar::sstring(base64_encode(bytes_view(reinterpret_cast<const int8_t*>(raw.data()), raw.size())));
}

std::optional<seastar::sstring> smallest_str_strictly_greater_than(std::string_view prefix) {
    if (prefix.empty()) {
        return std::nullopt;
    }
    seastar::sstring ub(prefix);
    for (size_t i = ub.size(); i > 0; --i) {
        auto uc = static_cast<unsigned char>(ub[i - 1]);
        if (uc < 0xFF) {
            ub[i - 1] = static_cast<char>(uc + 1);
            ub.resize(i); // truncates any trailing 0xFF bytes
            return ub;
        }
    }
    return std::nullopt;
}

bool is_common_prefix_marker(
        std::string_view marker,
        std::string_view prefix,
        std::string_view delimiter) noexcept {
    if (delimiter.empty() || !marker.starts_with(prefix)) {
        return false;
    }
    // delimiter position: pos of the first occurrence of the delimiter in marker, starting from index prefix.size()
    // npos if not found.
    const auto delimiter_pos = marker.find(delimiter, prefix.size());
    return delimiter_pos != std::string_view::npos
           && delimiter_pos + delimiter.size() == marker.size();
}

}

