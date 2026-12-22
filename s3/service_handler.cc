#include "service_handler.hh"

#include <exception>

#include <fmt/format.h>
#include <seastar/core/coroutine.hh>

#include "data_dictionary/data_dictionary.hh"
#include "s3/internal/bucket.hh"
#include "utils.hh"

namespace s3 {

static logging::logger slogger("s3_service_handler");

future<s3_op_handle_result>
service_handler::operator()(s3_req_state&& req_state) {
    if (op_from_method(req_state.method.c_str()) == OP_GET) {
        co_return co_await handle_list_buckets(std::move(req_state.req));
    }
    s3_op_handle_result res;
    res.status = reply::status_type::ok;
    co_return res;
}

future<s3_op_handle_result>
service_handler::handle_list_buckets(std::unique_ptr<request> req) {
    slogger.debug("handle list buckets request");

    std::vector<internal::bucket_info> buckets;
    try {
        buckets = co_await internal::list_buckets(_proxy);
    } catch (...) {
        slogger.warn("list_buckets failed: {}", std::current_exception());
        co_return make_error_result(
            reply::status_type::internal_server_error,
            "InternalError",
            "Failed to list buckets.");
    }

    s3_op_handle_result res;
    res.status = reply::status_type::ok;
    res.mime_type = mime_type_xml;
    res.resp_body = build_list_buckets_xml(buckets);
    co_return res;
}

sstring
service_handler::build_list_buckets_xml(const std::vector<internal::bucket_info>& buckets) {
    fmt::memory_buffer xml;
    xml.reserve(256 + buckets.size() * 128);
    auto out = fmt::appender(xml);

    fmt::format_to(out,
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"
            "<ListAllMyBucketsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
            "<Owner><ID>default</ID><DisplayName>default</DisplayName></Owner>"
            "<Buckets>");

    for (const auto& b : buckets) {
        fmt::format_to(out,
                "<Bucket>"
                "<Name>{}</Name>"
                "<CreationDate>{}</CreationDate>"
                "</Bucket>",
                xml_escape(b.name),
                format_time_iso8601(b.creation_time));
    }

    fmt::format_to(out, "</Buckets></ListAllMyBucketsResult>\n");
    return sstring(xml.data(), xml.size());
}

} // namespace s3
