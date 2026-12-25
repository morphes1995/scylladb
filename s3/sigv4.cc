/*
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

#include "s3/sigv4.hh"

#include <algorithm>
#include <cctype>
#include <chrono>
#include <cstdint>
#include <string>
#include <utility>

#include <boost/algorithm/string/classification.hpp>
#include <boost/algorithm/string/split.hpp>
#include <fmt/format.h>

#include "bytes.hh"
#include "db_clock.hh"
#include "s3/util/crypto.hh"
#include "s3/util/http.hh"
#include "s3/util/string.hh"
#include "s3/util/time.hh"
#include "utils/aws_sigv4.hh"
#include "utils/hashers.hh"

namespace s3 {

using namespace seastar;

namespace {

constexpr auto max_clock_skew = std::chrono::minutes(15);
constexpr std::string_view unsigned_payload_value = "UNSIGNED-PAYLOAD";
constexpr std::string_view sigv4_algorithm = "AWS4-HMAC-SHA256";
constexpr std::string_view sigv4_terminator = "aws4_request";

std::string canonicalize_header_value(std::string_view val) {
    val = trim_ascii_whitespace(val);
    std::string out;
    out.reserve(val.size());
    bool prev_space = false;
    for (char c : val) {
        if (c == ' ' || c == '\t') {
            if (!prev_space) {
                out.push_back(' ');
                prev_space = true;
            }
        } else {
            out.push_back(c);
            prev_space = false;
        }
    }
    return out;
}

} // namespace

std::optional<sigv4_error> parse_sigv4_request(
        const http::request& req,
        sigv4_auth_request& out) {
    auto auth_it = req._headers.find("Authorization");
    if (auth_it == req._headers.end()) {
        return sigv4_error{
            http::reply::status_type::forbidden,
            "AccessDenied",
            "Access Denied.",
        };
    }

    std::string_view auth = trim_ascii_whitespace(auth_it->second);
    const size_t sp = auth.find(' ');
    if (sp == std::string_view::npos || auth.substr(0, sp) != sigv4_algorithm) {
        return sigv4_error{
            http::reply::status_type::bad_request,
            "InvalidArgument",
            "Unsupported Authorization algorithm; only AWS4-HMAC-SHA256 is supported.",
        };
    }

    std::string_view credential_sv;
    std::string_view signed_headers_sv;
    std::string_view signature_sv;
    bool has_credential = false;
    bool has_signed_headers = false;
    bool has_signature = false;

    std::string_view auth_params = auth.substr(sp + 1);
    std::vector<sstring> auth_entries;
    boost::split(auth_entries, auth_params, boost::is_any_of(","));

    for (const sstring& raw_entry : auth_entries) {
        std::string_view entry = trim_ascii_whitespace(raw_entry);
        if (entry.empty()) {
            continue;
        }
        const size_t eq = entry.find('=');
        if (eq == std::string_view::npos) {
            return sigv4_error{
                http::reply::status_type::bad_request,
                "AuthorizationHeaderMalformed",
                "The authorization header is malformed.",
            };
        }
        const std::string_view key = trim_ascii_whitespace(entry.substr(0, eq));
        const std::string_view val = trim_ascii_whitespace(entry.substr(eq + 1));
        if (key == "Credential") {
            credential_sv = val;
            has_credential = true;
        } else if (key == "SignedHeaders") {
            signed_headers_sv = val;
            has_signed_headers = true;
        } else if (key == "Signature") {
            signature_sv = val;
            has_signature = true;
        }
    }

    if (!has_credential || !has_signed_headers || !has_signature) {
        return sigv4_error{
            http::reply::status_type::bad_request,
            "AuthorizationHeaderMalformed",
            "The authorization header is missing required Credential, SignedHeaders, or Signature components.",
        };
    }

    std::vector<sstring> cred_parts;
    boost::split(cred_parts, credential_sv, boost::is_any_of("/"));
    if (cred_parts.size() != 5
            || cred_parts[0].empty()
            || cred_parts[1].size() != 8
            || !std::all_of(cred_parts[1].begin(), cred_parts[1].end(), [] (char c) {
                return std::isdigit(static_cast<unsigned char>(c)) != 0;
            })
            || cred_parts[2].empty()
            || cred_parts[3] != "s3"
            || cred_parts[4] != sigv4_terminator) {
        return sigv4_error{
            http::reply::status_type::bad_request,
            "AuthorizationHeaderMalformed",
            "The authorization header Credential field is malformed.",
        };
    }

    if (!is_sha256_hex(signature_sv)) {
        return sigv4_error{
            http::reply::status_type::bad_request,
            "AuthorizationHeaderMalformed",
            "The authorization header Signature field must be a 64-character hex string.",
        };
    }

    std::vector<sstring> raw_signed_headers;
    boost::split(raw_signed_headers, signed_headers_sv, boost::is_any_of(";"));
    std::vector<sstring> signed_headers;
    bool has_host = false;
    for (const sstring& raw_h : raw_signed_headers) {
        std::string_view h = trim_ascii_whitespace(raw_h);
        if (h.empty()) {
            return sigv4_error{
                http::reply::status_type::bad_request,
                "AuthorizationHeaderMalformed",
                "The authorization header SignedHeaders field is malformed.",
            };
        }
        sstring lower = to_lower_sstring(h);
        if (lower == "host") {
            has_host = true;
        }
        signed_headers.push_back(std::move(lower));
    }
    if (!has_host) {
        return sigv4_error{
            http::reply::status_type::forbidden,
            "AccessDenied",
            "Host header must be included in SignedHeaders.",
        };
    }
    // Check that SignedHeaders are sorted and unique (required by SigV4).
    for (size_t i = 1; i < signed_headers.size(); ++i) {
        if (!(signed_headers[i - 1] < signed_headers[i])) {
            return sigv4_error{
                http::reply::status_type::bad_request,
                "AuthorizationHeaderMalformed",
                "SignedHeaders must be sorted in ascending lexicographical order without duplicates.",
            };
        }
    }

    // Extract timestamp from x-amz-date (preferred) or Date header.
    std::chrono::system_clock::time_point req_time{};
    sstring amz_date;
    auto amz_date_it = req._headers.find("x-amz-date");
    if (amz_date_it != req._headers.end()) {
        std::string_view raw_date = trim_ascii_whitespace(amz_date_it->second);
        if (!parse_amz_date(raw_date, req_time)) {
            return sigv4_error{
                http::reply::status_type::forbidden,
                "AccessDenied",
                "Invalid x-amz-date header format.",
            };
        }
        amz_date = sstring(raw_date);
    } else if (auto date_it = req._headers.find("Date"); date_it != req._headers.end()) {
        if (!parse_http_date(date_it->second, req_time)) {
            return sigv4_error{
                http::reply::status_type::forbidden,
                "AccessDenied",
                "Invalid Date header format.",
            };
        }
        amz_date = sstring(utils::aws::format_time_point(
                db_clock::from_time_t(std::chrono::system_clock::to_time_t(req_time))));
    } else {
        return sigv4_error{
            http::reply::status_type::forbidden,
            "AccessDenied",
            "AWS authentication requires a valid Date or x-amz-date header.",
        };
    }

    if (std::string_view(amz_date).substr(0, 8) != std::string_view(cred_parts[1])) {
        return sigv4_error{
            http::reply::status_type::bad_request,
            "AuthorizationHeaderMalformed",
            "The date in the Credential scope does not match the request timestamp.",
        };
    }

    const auto now = std::chrono::system_clock::now();
    if (now - req_time > max_clock_skew || req_time - now > max_clock_skew) {
        return sigv4_error{
            http::reply::status_type::forbidden,
            "RequestTimeTooSkewed",
            "The difference between the request time and the current time is too large.",
        };
    }

    // Validate x-amz-content-sha256 without consuming req.content_stream.
    auto sha_it = req._headers.find("x-amz-content-sha256");
    if (sha_it == req._headers.end()) {
        return sigv4_error{
            http::reply::status_type::bad_request,
            "InvalidRequest",
            "Missing required header for this request: x-amz-content-sha256.",
        };
    }
    std::string_view payload_sha = trim_ascii_whitespace(sha_it->second);
    sstring normalized_payload_sha;
    if (payload_sha == unsigned_payload_value) {
        normalized_payload_sha = sstring(unsigned_payload_value);
    } else if (is_sha256_hex(payload_sha)) {
        normalized_payload_sha = to_lower_sstring(payload_sha);
    } else if (payload_sha.starts_with("STREAMING-")) {
        return sigv4_error{
            http::reply::status_type::not_implemented,
            "NotImplemented",
            "Streaming payload signing is not supported.",
        };
    } else {
        return sigv4_error{
            http::reply::status_type::bad_request,
            "InvalidArgument",
            "x-amz-content-sha256 must be a valid SHA-256 hex digest or UNSIGNED-PAYLOAD.",
        };
    }

    out.access_key_id = std::move(cred_parts[0]);
    out.date_stamp = std::move(cred_parts[1]);
    out.amz_date = std::move(amz_date);
    out.region = std::move(cred_parts[2]);
    out.service = std::move(cred_parts[3]);
    out.signed_headers_str = to_lower_sstring(signed_headers_sv);
    out.signed_headers = std::move(signed_headers);
    out.payload_sha256 = std::move(normalized_payload_sha);
    out.signature = to_lower_sstring(signature_sv);
    return std::nullopt;
}

std::optional<sigv4_error> verify_sigv4_signature(
        const http::request& req,
        const sigv4_auth_request& auth_req,
        std::string_view secret_key) {
    std::string canonical_headers;
    for (const auto& header_name : auth_req.signed_headers) {
        auto it = req._headers.find(header_name);
        if (it == req._headers.end()) {
            return sigv4_error{
                http::reply::status_type::forbidden,
                "SignatureDoesNotMatch",
                "A header listed in SignedHeaders is missing from the request.",
            };
        }
        canonical_headers += header_name;
        canonical_headers.push_back(':');
        canonical_headers += canonicalize_header_value(it->second);
        canonical_headers.push_back('\n');
    }

    const std::string canonical_uri = build_canonical_uri(req._url);
    const std::string canonical_query = build_canonical_query_string(req._url);

    // Note: some clients send uppercase hex in x-amz-content-sha256; canonical request must use
    // the exact header value sent by the client.
    auto sha_it = req._headers.find("x-amz-content-sha256");
    const std::string_view raw_payload_hash = (sha_it != req._headers.end())
            ? trim_ascii_whitespace(sha_it->second)
            : std::string_view(auth_req.payload_sha256);

    const std::string canonical_request = fmt::format(
            "{}\n{}\n{}\n{}\n{}\n{}",
            req._method,
            canonical_uri,
            canonical_query,
            canonical_headers,
            auth_req.signed_headers_str,
            raw_payload_hash);

    const std::string scope = fmt::format(
            "{}/{}/{}/{}",
            auth_req.date_stamp,
            auth_req.region,
            auth_req.service,
            sigv4_terminator);

    const std::string string_to_sign = fmt::format(
            "{}\n{}\n{}\n{}",
            sigv4_algorithm,
            auth_req.amz_date,
            scope,
            to_hex(sha256_hasher::calculate(canonical_request)));

    std::string expected_sig;
    try {
        const auto signing_key = utils::aws::get_signature_key(
                secret_key, auth_req.date_stamp, auth_req.region, auth_req.service);
        const auto sig_digest = utils::aws::hmac_sha256(
                std::string_view(signing_key.data(), signing_key.size()),
                string_to_sign);
        expected_sig = to_hex(bytes_view(
                reinterpret_cast<const int8_t*>(sig_digest.data()), sig_digest.size()));
    } catch (const std::exception& e) {
        return sigv4_error{
            http::reply::status_type::internal_server_error,
            "InternalError",
            fmt::format("Failed to compute request signature: {}", e.what()),
        };
    }

    if (!constant_time_hex_equal(expected_sig, auth_req.signature)) {
        return sigv4_error{
            http::reply::status_type::forbidden,
            "SignatureDoesNotMatch",
            "The request signature we calculated does not match the signature you provided. Check your key and signing method.",
        };
    }

    return std::nullopt;
}

} // namespace s3
