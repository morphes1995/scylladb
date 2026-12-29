#include "object_handler.hh"

#include <algorithm>
#include <limits>

#include "api_router.hh"
#include "data_dictionary/data_dictionary.hh"
#include "s3/stor/object.hh"
#include "types/types.hh"
#include "s3/util/crypto.hh"
#include "s3/util/http.hh"
#include "s3/util/string.hh"
#include "s3/util/time.hh"
#include "utils/hashers.hh"

namespace s3{

static logging::logger ologger("s3_object_handler");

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


future<std::optional<object_handler::payload_info>>
object_handler::read_and_hash_payload(input_stream<char>& stream, size_t size, bool compute_sha256) {
    std::vector<temporary_buffer<char>> fragments;
    if (size > 0) {
        // Seastar ramps socket read buffers from 8 KB up to 128 KB; reserve for steady-state 128 KB chunks + ramp-up.
        fragments.reserve(std::min<size_t>(size / (128 * 1024) + 8, (size + 8191) / 8192));
    }

    md5_hasher md5;
    std::optional<sha256_hasher> sha;
    if (compute_sha256) {
        sha.emplace();
    }

    size_t remaining = size;
    while (remaining > 0) {
        auto chunk = co_await stream.read_up_to(remaining);
        if (chunk.empty()) {
            ologger.warn("Unexpected EOF while reading object payload: {} of {} bytes remaining", remaining, size);
            co_return std::nullopt;
        }
        ologger.debug("read payload chunk size {}", chunk.size());
        md5.update(chunk.get(), chunk.size());
        if (sha) {
            sha->update(chunk.get(), chunk.size());
        }
        remaining -= chunk.size();
        fragments.emplace_back(std::move(chunk));
    }

    co_return payload_info{
        .buffer = fragmented_temporary_buffer(std::move(fragments), size),
        .md5sum = to_sstring(md5.finalize()),
        .sha256sum = sha ? sstring(to_hex(sha->finalize())) : sstring{},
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
    const stor::bucket_info& bucket_info,
    const sstring& object,
    const std::vector<sstring>& column_names,
    seastar::noncopyable_function<void(const std::string&, bytes_view, s3_op_handle_result&)> handle_cell) {
    s3_op_handle_result res;
    bool found = false;
    try {
        found = co_await stor::query_object(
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

static std::optional<s3_op_handle_result> validate_and_extract_put_content_length(const request& req, uint32_t& out_size) {
    // Seastar routes Transfer-Encoding: chunked to chunked_source_impl and leaves req.content_length == 0.
    // PutObject requires an explicit Content-Length without chunked transfer encoding.
    if (auto te_it = req._headers.find("Transfer-Encoding");
        te_it != req._headers.end() && !trim_ascii_whitespace(te_it->second).empty()) {
        return make_error_result(
            reply::status_type::not_implemented,
            "NotImplemented",
            "Transfer-Encoding is not supported for PutObject currently; specify Content-Length.");
    }

    auto cl_it = req._headers.find("Content-Length");
    if (cl_it == req._headers.end()) {
        return make_error_result(
            reply::status_type::length_required,
            "MissingContentLength",
            "You must provide the Content-Length HTTP header.");
    }

    uint32_t parsed_len = 0;
    const std::string_view cl_val = trim_ascii_whitespace(cl_it->second);
    if (!parse_uint32(cl_val, parsed_len)
        || parsed_len > static_cast<uint32_t>(std::numeric_limits<int32_t>::max())) {
        return make_error_result(
            reply::status_type::bad_request,
            "InvalidArgument",
            "Invalid Content-Length HTTP header.");
    }

    out_size = parsed_len;
    return std::nullopt;
}

future<s3_op_handle_result>
object_handler::handle_object_put(s3_req_state& req_state) {
    const stor::bucket_info& bucket_info = *req_state.bucket_info;
    const sstring& bucket = req_state.bucket;
    const sstring& object = req_state.object;
    request& req = *req_state.req;

    uint32_t content_length = 0;
    if (auto err = validate_and_extract_put_content_length(req, content_length)) {
        co_return std::move(*err);
    }
    const int32_t size = static_cast<int32_t>(content_length);
    const bool verify_sha256 = is_sha256_hex(req_state.auth.payload_sha256);
    auto payload_opt = co_await read_and_hash_payload(*req.content_stream, content_length, verify_sha256);
    if (!payload_opt) {
        co_return make_error_result(
            reply::status_type::bad_request,
            "IncompleteBody",
            "You did not provide the number of bytes specified by the Content-Length HTTP header.");
    }
    auto& payload = *payload_opt;
    if (verify_sha256 && !constant_time_hex_equal(payload.sha256sum, req_state.auth.payload_sha256)) {
        co_return make_error_result(
            reply::status_type::bad_request,
            "XAmzContentSHA256Mismatch",
            "The provided 'x-amz-content-sha256' header does not match what was computed from body.");
    }
    ologger.debug("object {} in bucket {} ({}), md5 hash: {}, size {}",
            object, bucket, bucket_info.id, payload.md5sum, payload.buffer.size_bytes());

    try {
        co_await stor::mutate_object(
            _proxy,
            bucket_info.id,
            object,
            bucket_info.shard_count,
            object_version_clock::now(),
            [&] (const schema& s, deletable_row& row, api::timestamp_type now) {
                apply_live_cell(s, row, bytes("size"), now, int32_type->decompose(size));
                apply_live_cell(s, row, bytes("etag"), now, utf8_type->decompose(payload.md5sum));
                apply_live_cell(s, row, bytes("payload"), now, fragmented_temporary_buffer::view(payload.buffer));
                // Release HTTP receive buffers immediately now that the cell owns its copy,
                // rather than pinning them across storage_proxy::mutate() disk/network I/O.
                payload.buffer = {};
                apply_live_cell(s, row, bytes("inlined"), now, boolean_type->decompose(true));
            });
    } catch (...) {
        co_return make_error_result(
            reply::status_type::internal_server_error,
            "InternalError",
            ::format("put object {}/{} failed: {}", bucket, object, std::current_exception()));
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