#include "s3/util/crypto.hh"

#include <algorithm>
#include <array>
#include <cctype>
#include <cstdint>
#include <stdexcept>

#include <fmt/format.h>
#include <gnutls/crypto.h>

#include "bytes.hh"
#include "utils/base64.hh"

namespace s3 {

bool is_sha256_hex(std::string_view value) noexcept {
    if (value.size() != 64) {
        return false;
    }
    return std::all_of(value.begin(), value.end(), [] (char c) {
        return std::isxdigit(static_cast<unsigned char>(c)) != 0;
    });
}

bool constant_time_hex_equal(std::string_view a, std::string_view b) noexcept {
    if (a.size() != b.size()) {
        return false;
    }
    unsigned char diff = 0;
    for (size_t i = 0; i < a.size(); ++i) {
        const auto la = static_cast<unsigned char>(std::tolower(static_cast<unsigned char>(a[i])));
        const auto lb = static_cast<unsigned char>(std::tolower(static_cast<unsigned char>(b[i])));
        // Returning early on first mismatch leaks how many leading characters matched,
        // turning a brute-force attack on a 64-char hex signature from exponential into linear.
        diff |= static_cast<unsigned char>(la ^ lb);
    }
    return diff == 0;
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

} // namespace s3
