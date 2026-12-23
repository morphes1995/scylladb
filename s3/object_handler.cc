#include "object_handler.hh"
#include "api_router.hh"
#include "data_dictionary/data_dictionary.hh"
#include "s3/internal/object.hh"
#include "types/types.hh"
#include "utils.hh"
#include "utils/hashers.hh"

namespace s3{

static logging::logger ologger("s3_object_handler");

bool object_handler::needs_bucket_write_tracking(const s3_req_state& req_state) const noexcept {
    return is_write_op(req_state.op);
}

future<std::optional<s3_op_handle_result>>
object_handler::pre_handle(s3_req_state& req_state) {
    if (auto err = co_await base_handler::pre_handle(req_state)) {
        co_return err;
    }
    // S3 object keys are limited to 1024 UTF-8 bytes.
    if (req_state.object.size() > 1024) {
        co_return make_error_result(
            reply::status_type::bad_request,
            "KeyTooLongError",
            "Your key is too long.");
    }
    co_return std::nullopt;
}

future<s3_op_handle_result>
object_handler::do_handle(s3_req_state& req_state) {
    switch (req_state.op) {
        case OP_PUT:
            co_return co_await handle_object_put(req_state);
        case OP_HEAD:
            co_return co_await handle_object_head(req_state);
        case OP_GET:
            if (req_state.req->query_parameters.contains("acl")){
                // todo
                ologger.debug("get acl of object {} in bucket {}, ", req_state.object, req_state.bucket);
            }else{
                co_return co_await handle_object_get(req_state);
            }
            break;
        default:
            ologger.debug("{} {} not implemented ", req_state.method, req_state.req->get_url());
    }

    s3_op_handle_result res;
    res.status = reply::status_type::ok;
    co_return res;
}


future<object_handler::payload_info>
object_handler::read_and_hash_payload(input_stream<char>& stream, int32_t size) {
    auto reader = fragmented_temporary_buffer::reader();
    auto buf = co_await reader.read_exactly(stream, size);
    auto view = fragmented_temporary_buffer::view(buf);

    md5_hasher h;
    for (auto&& frag : view) {
        ologger.debug("frag size {}", frag.size());
        h.update(reinterpret_cast<const char*>(frag.data()), frag.size());
    }

    co_return payload_info{
        .buffer = std::move(buf),
        .md5sum = to_sstring(h.finalize())
    };
}

void object_handler::apply_live_cell(
    const schema& s,
    deletable_row& row,
    const bytes& col_name,
    api::timestamp_type now,
    auto&& value) {
    if (const column_definition* cdef = s.get_column_definition(col_name)) {
        row.cells().apply(*cdef, atomic_cell::make_live(*cdef->type, now, std::forward<decltype(value)>(value)));
    }else{
        ologger.debug("col {} didn't exist in {}", col_name, s.cf_name());
    }
}


future<s3_op_handle_result>
object_handler::query_object_cells(
    const internal::bucket_info& bucket_info,
    const sstring& object,
    const std::vector<sstring>& column_names,
    seastar::noncopyable_function<void(const std::string&, bytes_view, s3_op_handle_result&)> handle_cell) {
    s3_op_handle_result res;
    bool found = false;
    try {
        found = co_await internal::query_object(
            _proxy,
            bucket_info.id,
            object,
            bucket_info.shard_count,
            column_names,
            [&] (const std::vector<managed_bytes_opt>& row, const cql3::selection::selection& selection) {
                for_each_present_cell(row, selection, [&] (const std::string& column_name, bytes_view c) {
                    handle_cell(column_name, c, res);
                });
            });
    } catch (...) {
        co_return make_error_result(
            reply::status_type::internal_server_error,
            "InternalError",
            "Failed to query object metadata.");
    }

    if (!found) {
        co_return make_error_result(
            reply::status_type::not_found,
            "NoSuchKey",
            ::format("The specified key (bucket:{} object:{}) does not exist.", bucket_info.name, object));
    }

    res.status = reply::status_type::ok;
    co_return res;
}

future<s3_op_handle_result>
object_handler::handle_object_put(s3_req_state& req_state) {
    const internal::bucket_info& bucket_info = *req_state.bucket_info;
    const sstring& bucket = req_state.bucket;
    const sstring& object = req_state.object;
    request& req = *req_state.req;

    int32_t size = req.content_length;
    auto payload = co_await read_and_hash_payload(*req.content_stream, size);
    auto payload_view = fragmented_temporary_buffer::view(payload.buffer);
    ologger.debug("object {} in bucket {} ({}), md5 hash: {}, size {}",
            object, bucket, bucket_info.id, payload.md5sum, payload_view.size_bytes());

    try {
        co_await internal::mutate_object(
            _proxy,
            bucket_info.id,
            object,
            bucket_info.shard_count,
            object_version_clock::now(),
            [&] (const schema& s, deletable_row& row, api::timestamp_type now) {
                apply_live_cell(s, row, bytes("size"), now, int32_type->decompose(size));
                apply_live_cell(s, row, bytes("etag"), now, utf8_type->decompose(payload.md5sum));
                apply_live_cell(s, row, bytes("payload"), now, payload_view);
                apply_live_cell(s, row, bytes("inlined"), now, boolean_type->decompose(true));
            });
    } catch (...) {
        ologger.error("put object {}/{} failed: {}", bucket, object, std::current_exception());
        co_return make_error_result(
            reply::status_type::internal_server_error,
            "InternalError",
            "Failed to write object metadata.");
    }

    s3_op_handle_result res;
    res.status = reply::status_type::ok;
    res.header["Etag"] = std::move(payload.md5sum);
    co_return res;
}


future<s3_op_handle_result>
object_handler::handle_object_get(const s3_req_state& req_state) {
    const sstring& bucket = req_state.bucket;
    const sstring& object = req_state.object;

    co_return co_await query_object_cells(*req_state.bucket_info, object, {}/*wildcard*/,
        [&bucket, &object, this] (const std::string& column_name, bytes_view c, s3_op_handle_result& res) {
            if (column_name == "payload") {
                sstring payload = sstring(to_sstring_view(c));
                ologger.debug("object {} in bucket {}, payload: {}", object, bucket, payload);
                res.resp_body = std::move(payload);
            } else {
                populate_common_headers(bucket, object, column_name, c, res);
            }
        });
}

future<s3_op_handle_result>
object_handler::handle_object_head(const s3_req_state& req_state) {
    const sstring& bucket = req_state.bucket;
    const sstring& object = req_state.object;

    co_return co_await query_object_cells(*req_state.bucket_info, object, {"size", "etag", "time"},
        [&bucket, &object, this] (const std::string& column_name, bytes_view c, s3_op_handle_result& res) {
            populate_common_headers(bucket, object, column_name, c, res);
        });
}

}