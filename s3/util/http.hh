#pragma once

#include <string>
#include <string_view>

#include <seastar/core/sstring.hh>

namespace s3 {

enum http_op {
  OP_GET,
  OP_PUT,
  OP_DELETE,
  OP_HEAD,
  OP_POST,
  OP_COPY,
  OP_OPTIONS,
  OP_UNKNOWN,
};
http_op op_from_method(const char *method);

inline bool is_write_op(http_op op) noexcept {
    return op == OP_PUT
        || op == OP_DELETE
        || op == OP_POST
        || op == OP_COPY;
}

inline bool is_read_op(http_op op) noexcept {
    return op == OP_GET
        || op == OP_HEAD
        || op == OP_OPTIONS;
}

// Encodes `input` using application/x-www-form-urlencoded semantics as used by S3 `encoding-type=url`
//   - ASCII alphanumerics and '*', '-', '.', '_' are kept as-is
//   - ' ' (0x20) is encoded as '+'
//   - All other bytes (including '/', '~', and multi-byte UTF-8) are encoded as '%XX'
seastar::sstring url_encode_s3(std::string_view input);
// Strict percent-decoding for query components: leaves '+' literal instead of mapping to ' '.
// Validates hex escapes first because http::internal::path_decode() does not reject non-hex digits.
bool percent_decode_query_component(std::string_view in, seastar::sstring& out);
// Preserves valid %XX escapes (uppercasing hex digits) to avoid double-encoding S3 keys,
// while encoding any raw non-unreserved bytes other than '/'. Redundant slashes are kept as-is per S3 spec.
std::string build_canonical_uri(std::string_view raw_url);
std::string build_canonical_query_string(std::string_view raw_url);

} // namespace s3
