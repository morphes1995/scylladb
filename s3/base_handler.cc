#include "base_handler.hh"

#include <exception>
#include <seastar/core/coroutine.hh>

#include "data_dictionary/data_dictionary.hh"
#include "types/types.hh"
#include "utils.hh"

namespace s3 {

static logging::logger base_logger("s3_base_handler");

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
