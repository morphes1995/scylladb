#include "s3/util/string.hh"

#include <cctype>
#include <charconv>
#include <vector>

namespace s3 {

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

seastar::sstring to_lower_sstring(std::string_view sv) {
    seastar::sstring out(seastar::sstring::initialized_later(), sv.size());
    for (size_t i = 0; i < sv.size(); ++i) {
        out[i] = static_cast<char>(std::tolower(static_cast<unsigned char>(sv[i])));
    }
    return out;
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

} // namespace s3
