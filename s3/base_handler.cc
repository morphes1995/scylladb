#include "base_handler.hh"

#include <chrono>
#include <exception>
#include <fmt/ranges.h>
#include <seastar/core/coroutine.hh>

#include "data_dictionary/data_dictionary.hh"
#include "types/types.hh"
#include "utils.hh"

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
        base_logger.error("unhandled exception handling method={}, bucket={}, object={}: {}",
                req_state.method, req_state.bucket, req_state.object, std::current_exception());
        res = make_error_result(
            reply::status_type::internal_server_error,
            "InternalError",
            "Internal server error.");
    }
    co_await post_handle(req_state, res);
    co_return res;
}

future<std::optional<s3_op_handle_result>>
base_handler::pre_handle(s3_req_state& req_state) {
    // Enter op_tracker
    const auto kind = is_write_op(req_state.op) ? op_kind::write : op_kind::read;
    const bool bucket_write = (kind == op_kind::write) && needs_bucket_write_tracking(req_state);
    const auto enter_status = bucket_write
            ? _op_tracker.try_enter_bucket_write(req_state.bucket, req_state.op_guard)
            : _op_tracker.try_enter(kind, req_state.op_guard);

    switch (enter_status) {
        case op_enter_status::ok:
            base_logger.debug("entered op tracker kind={} op={} bucket={} object={} params={} reads={} writes={} bucket_writes={}",
                    kind == op_kind::write ? "write" : "read",
                    req_state.method, req_state.bucket, req_state.object,
                    req_state.req->query_parameters,
                    _op_tracker.in_flight_read_count(),
                    _op_tracker.in_flight_write_count(),
                    bucket_write ? _op_tracker.bucket_in_flight_write_count(req_state.bucket) : 0);
            break;
        case op_enter_status::server_shutting_down: {
            base_logger.debug("s3 server is shutting down, reject op={} bucket={} object={}",
                    req_state.method, req_state.bucket, req_state.object);
            auto err = make_error_result(
                http::reply::status_type::service_unavailable,
                "ServiceUnavailable",
                "S3 server is shutting down, rejecting new requests.");
            err.header["Connection"] = "close";
            co_return err;
        }
        case op_enter_status::bucket_draining:
            base_logger.debug("bucket {} is in drain mode, reject write op={} object={}",
                    req_state.bucket, req_state.method, req_state.object);
            co_return make_error_result(
                http::reply::status_type::forbidden,
                "Operation not allowed",
                ::format("Write operation on deleting bucket {} is not allowed", req_state.bucket));
    }

    if (auto auth_err = co_await authenticate(req_state)) {
        co_return auth_err;
    }

    if (needs_bucket_check(req_state)) {
        internal::bucket_info info;
        if (auto bucket_err = co_await get_bucket_info(req_state.bucket, &info)) {
            co_return bucket_err;
        }
        req_state.bucket_info = std::move(info);

        if (auto acl_err = co_await check_bucket_acl(req_state)) {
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
            req_state.auth.caller_id, elapsed_us);
    co_return;
}

future<std::optional<s3_op_handle_result>>
base_handler::authenticate(s3_req_state& req_state) {
    // todo : implement  SigV4 / credential verification.
    req_state.auth.caller_id = "default";
    req_state.auth.authenticated = true;
    co_return std::nullopt;
}

future<std::optional<s3_op_handle_result>>
base_handler::check_bucket_acl(const s3_req_state& req_state) {
    // todo: implement bucket ACL / policy evaluation.
    co_return std::nullopt;
}

future<std::optional<s3_op_handle_result>>
base_handler::get_bucket_info(const sstring& bucket, internal::bucket_info* info_out) {
    std::optional<internal::bucket_info> bucket_opt;
    try {
        bucket_opt = co_await internal::get_bucket(_proxy, bucket);
    } catch (...) {
        base_logger.error("bucket[{}] check failed: {}", bucket, std::current_exception());
        co_return make_error_result(
            reply::status_type::internal_server_error,
            "InternalError",
            "Failed to check bucket metadata.");
    }

    if (!bucket_opt || bucket_opt->status != internal::bucket_status::active) {
        co_return make_error_result(
            http::reply::status_type::not_found,
            "NoSuchBucket",
            ::format("The specified bucket {} does not exist", bucket));
    }

    if (info_out) {
        *info_out = std::move(*bucket_opt);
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
