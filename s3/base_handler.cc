#include "base_handler.hh"

#include <chrono>
#include <exception>
#include <fmt/ranges.h>
#include <seastar/core/coroutine.hh>

#include "data_dictionary/data_dictionary.hh"
#include "s3/internal/user.hh"
#include "s3/sigv4.hh"
#include "types/types.hh"
#include "s3/util/http.hh"
#include "s3/util/time.hh"

namespace s3 {

static logging::logger base_logger("s3_base_handler");

future<s3_op_handle_result>
base_handler::operator()(s3_req_state&& req_state) {
    s3_op_handle_result res;
    try {
        if (auto pre_err = co_await pre_handle(req_state)) {
            res = std::move(*pre_err);
        } else {
            res = co_await do_handle(req_state);
        }
    } catch (...) {
        res = make_error_result(
            reply::status_type::internal_server_error,
            "InternalError",
            format("unhandled exception handling method={}, bucket={}, object={}: {}",
                req_state.method, req_state.bucket, req_state.object, std::current_exception()));
    }
    co_await post_handle(req_state, res);
    co_return res;
}

future<std::optional<s3_op_handle_result>>
base_handler::pre_handle(s3_req_state& req_state) {
    if (_op_tracker.is_shutting_down()) {
        auto err = make_error_result(
            http::reply::status_type::service_unavailable,
            "ServiceUnavailable",
            "S3 server is shutting down, rejecting new requests.");
        err.header["Connection"] = "close";
        co_return err;
    }

    // Parse SigV4 headers synchronously before entering op_tracker so write ops
    // can acquire both per-bucket and per-user tracking slots in a single try_enter() call.
    sigv4_auth_request sigv4_req;
    if (auto parse_err = parse_sigv4_request(*req_state.req, sigv4_req)) {
        co_return make_error_result(parse_err->status, parse_err->code, parse_err->message);
    }

    // Enter op_tracker
    const auto kind = is_write_op(req_state.op) ? op_kind::write : op_kind::read;
    static const sstring empty_name; // empty bucket name means do not track this op in bucket level
    const sstring& tracked_bucket = needs_bucket_tracking(req_state) ? req_state.bucket : empty_name;
    const auto enter_status = _op_tracker.try_enter(
            kind, tracked_bucket, sigv4_req.access_key_id, req_state.op_guard);

    switch (enter_status) {
        case op_enter_status::ok:
            base_logger.debug("entered op tracker kind={} op={} bucket={} object={} user={} params={} reads={} writes={} bucket_ops={} user_ops={}",
                    kind == op_kind::write ? "write" : "read",
                    req_state.method, req_state.bucket, req_state.object,
                    sigv4_req.access_key_id,
                    req_state.req->query_parameters,
                    _op_tracker.in_flight_read_count(),
                    _op_tracker.in_flight_write_count(),
                    tracked_bucket.empty() ? 0 : _op_tracker.bucket_in_flight_count(tracked_bucket),
                    _op_tracker.user_in_flight_count(sigv4_req.access_key_id));
            break;
        case op_enter_status::server_shutting_down: {
            auto err = make_error_result(
                http::reply::status_type::service_unavailable,
                "ServiceUnavailable",
                "S3 server is shutting down, rejecting new requests.");
            err.header["Connection"] = "close";
            co_return err;
        }
        case op_enter_status::bucket_draining:
            co_return make_error_result(
                http::reply::status_type::forbidden,
                "Operation not allowed",
                ::format("Operation on deleting bucket {} is not allowed", req_state.bucket));
        case op_enter_status::user_draining:
            co_return make_error_result(
                http::reply::status_type::forbidden,
                "AccessDenied",
                ::format("Operation for deleting user {} is not allowed", sigv4_req.access_key_id));
    }

    if (auto auth_err = co_await authenticate(req_state, sigv4_req)) {
        co_return auth_err;
    }

    if (req_state.auth.user->status == internal::user_status::suspended) {
        co_return make_error_result(
            reply::status_type::forbidden,
            "AccessDenied",
            format("Access Denied, user status: {}",
                   internal::user_status_to_string(req_state.auth.user->status)));
    }
    if (is_write_op(req_state.op) && req_state.auth.user->status == internal::user_status::deleting) {
        co_return make_error_result(
            reply::status_type::forbidden,
            "AccessDenied",
            format("Write op Access Denied, user status: {}",
                   internal::user_status_to_string(req_state.auth.user->status)));
    }

    if (needs_bucket_check(req_state)) {
        if (auto bucket_err = co_await get_bucket_info(req_state.bucket, &req_state.bucket_info)) {
            co_return bucket_err;
        }

        if (auto acl_err = co_await check_bucket_permission(req_state)) {
            co_return acl_err;
        }
    }

    co_return std::nullopt;
}

future<>
base_handler::post_handle(s3_req_state& req_state, s3_op_handle_result& res) {
    req_state.op_guard.release();
    auto elapsed_us = std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now() - req_state.start_time).count();
    base_logger.debug("completed op={} bucket={} object={} status={} caller={} elapsed_us={}",
            req_state.method, req_state.bucket, req_state.object, res.status,
            req_state.auth.user_id, elapsed_us);
    co_return;
}

future<std::optional<s3_op_handle_result>>
base_handler::authenticate(s3_req_state& req_state, sigv4_auth_request& sigv4_req) {
    internal::user_info_ptr user = co_await _user_cache.get(sigv4_req.access_key_id);
    if (!user) {
        co_return make_error_result(
            reply::status_type::forbidden,
            "InvalidAccessKeyId",
            "The AWS Access Key Id you provided does not exist");
    }

    if (auto verify_err = verify_sigv4_signature(*req_state.req, sigv4_req, user->secret_key)) {
        co_return make_error_result(verify_err->status, verify_err->code, verify_err->message);
    }

    req_state.auth.user_id = user->user_id;
    req_state.auth.user = std::move(user);
    req_state.auth.payload_sha256 = std::move(sigv4_req.payload_sha256);
    req_state.auth.authenticated = true;

    // auth success
    co_return std::nullopt;
}

future<std::optional<s3_op_handle_result>>
base_handler::check_bucket_permission(const s3_req_state& req_state) {
    if (!req_state.auth.authenticated) {
        co_return make_error_result(
            reply::status_type::forbidden,
            "AccessDenied",
            "Access Denied.");
    }
    if (req_state.bucket_info->owner != req_state.auth.user_id) {
        co_return make_error_result(
            reply::status_type::not_found,
            "AccessDenied",
            "Access Denied. bucket not found");
    }

    if (is_write_op(req_state.op)
        && req_state.bucket_info->status != internal::bucket_status::active) {
        co_return make_error_result(
            http::reply::status_type::forbidden,
            "Operation not allowed",
            ::format("Write operation on deleting bucket {} is not allowed", req_state.bucket_info->name));
    }

    co_return std::nullopt;
}

future<std::optional<s3_op_handle_result>>
base_handler::get_bucket_info(const sstring& bucket, internal::bucket_info_ptr* info_out) {
    internal::bucket_info_ptr bucket_ptr;
    try {
        bucket_ptr = co_await _bucket_cache.get(bucket);
    } catch (...) {
        co_return make_error_result(
            reply::status_type::internal_server_error,
            "InternalError",
            "Failed to check bucket metadata.");
    }

    if (!bucket_ptr) {
        co_return make_error_result(
            http::reply::status_type::not_found,
            "NoSuchBucket",
            ::format("The specified bucket {} does not exist", bucket));
    }

    if (info_out) {
        *info_out = std::move(bucket_ptr);
    }
    co_return std::nullopt;
}

void base_handler::populate_common_headers(
    const sstring& bucket,
    const sstring& object,
    const std::string& column_name,
    bytes_view c,
    s3_op_handle_result& res) {
    if (column_name == "time") {
        int64_t nanoseconds = value_cast<int64_t>(long_type->deserialize(c));
        res.header["Last-Modified"] = format_time_gmt(nanoseconds);
        base_logger.debug("object {} in bucket {}, time: {}", object, bucket, nanoseconds);
    } else if (column_name == "size") {
        int32_t size = value_cast<int32_t>(int32_type->deserialize(c));
        base_logger.debug("object {} in bucket {}, size: {}", object, bucket, size);
        res.header["Content-Length"] = to_sstring(size);
    } else if (column_name == "etag") {
        sstring etag = value_cast<sstring>(utf8_type->deserialize(c));
        base_logger.debug("object {}/{} etag {}", bucket, object, etag);
        res.header["Etag"] = "\"" + etag + "\"";
    }
}

} // namespace s3
