#pragma once

#include <string_view>

#include <seastar/core/sstring.hh>

namespace s3 {

// Constant-time equality comparison for two lowercase hex SHA-256 digests.
bool constant_time_hex_equal(std::string_view a, std::string_view b) noexcept;
// Returns true if `value` is a valid 64-character hex string.
bool is_sha256_hex(std::string_view value) noexcept;

seastar::sstring generate_secret_key();

} // namespace s3
