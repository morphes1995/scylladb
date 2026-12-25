#include "service_handler.hh"

#include <exception>

#include <fmt/format.h>
#include <seastar/core/coroutine.hh>

#include "data_dictionary/data_dictionary.hh"
#include "s3/internal/bucket.hh"
#include "s3/util/http.hh"
#include "s3/util/string.hh"
#include "s3/util/time.hh"

namespace s3 {

static logging::logger slogger("s3_service_handler");

future<s3_op_handle_result>
service_handler::do_handle(s3_req_state& req_state) {
    if (req_state.op == OP_GET) {
        co_return co_await handle_list_buckets(req_state);
    }
    s3_op_handle_result res;
    res.status = reply::status_type::ok;
    co_return res;
}

future<s3_op_handle_result>
service_handler::handle_list_buckets(const s3_req_state& req_state) {
    slogger.debug("handle list buckets request caller={}", req_state.auth.user_id);

    std::vector<internal::bucket_info> all_buckets;
    try {
        all_buckets = co_await internal::list_buckets(_proxy);
    } catch (...) {
        co_return make_error_result(
            reply::status_type::internal_server_error,
            "InternalError",
            ::format("Failed to list buckets, err:", std::current_exception()));
    }

    std::vector<internal::bucket_info> owned_buckets;
    owned_buckets.reserve(all_buckets.size());
    for (auto& b : all_buckets) {
        if (b.owner == req_state.auth.user_id) {
            // todo maybe a secondary index is needed to speedup the list
            owned_buckets.push_back(std::move(b));
        }
    }

    const sstring& owner_id = req_state.auth.user_id;
    const sstring& display_name = (req_state.auth.user && !req_state.auth.user->display_name.empty())
            ? req_state.auth.user->display_name
            : owner_id;

    s3_op_handle_result res;
    res.status = reply::status_type::ok;
    res.mime_type = mime_type_xml;
    res.resp_body = build_list_buckets_xml(owner_id, display_name, owned_buckets);
    co_return res;
}

sstring
service_handler::build_list_buckets_xml(
        const sstring& owner_id,
        const sstring& owner_display_name,
        const std::vector<internal::bucket_info>& buckets) {
    fmt::memory_buffer xml;
    xml.reserve(256 + buckets.size() * 128);
    auto out = fmt::appender(xml);

    fmt::format_to(out,
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"
            "<ListAllMyBucketsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
            "<Owner><ID>{}</ID><DisplayName>{}</DisplayName></Owner>"
            "<Buckets>",
            xml_escape(owner_id),
            xml_escape(owner_display_name));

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
