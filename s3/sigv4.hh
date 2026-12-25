/*
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

#pragma once

#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <seastar/core/sstring.hh>
#include <seastar/http/reply.hh>
#include <seastar/http/request.hh>

namespace s3 {

struct sigv4_error {
    seastar::http::reply::status_type status;
    std::string_view code;
    seastar::sstring message;
};

struct sigv4_auth_request {
    seastar::sstring access_key_id;
    seastar::sstring date_stamp;       // YYYYMMDD
    seastar::sstring amz_date;         // YYYYMMDDTHHMMSSZ (from x-amz-date or Date)
    seastar::sstring region;
    seastar::sstring service;          // Always "s3"
    seastar::sstring signed_headers_str;
    std::vector<seastar::sstring> signed_headers;
    seastar::sstring payload_sha256;   // Lowercase 64-char hex digest or "UNSIGNED-PAYLOAD"
    seastar::sstring signature;        // Lowercase 64-char hex digest, client side computed signature
};

// Parses and validates the AWS SigV4 Authorization header, timestamp skew (+/-15 min),
// and x-amz-content-sha256 header without consuming req.content_stream.
// Returns std::nullopt on success (populating `out`), or an S3 error descriptor otherwise.
std::optional<sigv4_error> parse_sigv4_request(
        const seastar::http::request& req,
        sigv4_auth_request& out);

// Computes the expected AWS SigV4 signature using `secret_key` and performs a
// constant-time comparison against `auth_req.signature`.
// Returns std::nullopt if valid, or a 403 SignatureDoesNotMatch / 500 InternalError otherwise.
std::optional<sigv4_error> verify_sigv4_signature(
        const seastar::http::request& req,
        const sigv4_auth_request& auth_req,
        std::string_view secret_key);

// Constant-time equality comparison for two lowercase hex SHA-256 digests.
bool constant_time_hex_equal(std::string_view a, std::string_view b) noexcept;

// Returns true if `value` is a valid 64-character hex string.
bool is_sha256_hex(std::string_view value) noexcept;

} // namespace s3
