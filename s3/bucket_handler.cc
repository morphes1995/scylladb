#include "bucket_handler.hh"
#include "data_dictionary/data_dictionary.hh"
#include "s3/internal/bucket.hh"
#include "s3/util/crypto.hh"
#include "s3/util/http.hh"
#include "s3/util/string.hh"
#include "s3/util/time.hh"
#include "utils/base64.hh"
#include "utils/hashers.hh"

#include <fmt/format.h>
#if __has_include(<rapidxml.h>)
#include <rapidxml.h>
#else
#include <rapidxml/rapidxml.hpp>
#endif
#include <seastar/core/lowres_clock.hh>
#include <seastar/util/short_streams.hh>

#include <algorithm>
#include <chrono>
#include <exception>
#include <string_view>
#include <variant>

namespace s3 {

static logging::logger blogger("s3_bucket_handler");

static sstring encode_continuation_token(const internal::list_entry& last_entry) {
    sstring raw(sstring::initialized_later(), 1 + last_entry.key.size());
    raw[0] = last_entry.is_common_prefix ? 'P' : 'O';
    std::copy(last_entry.key.begin(), last_entry.key.end(), raw.begin() + 1);
    return sstring(base64_encode(to_bytes_view(raw)));
}

static bool decode_continuation_token(std::string_view token, bool& is_prefix, sstring& key) {
    try {
        bytes decoded = base64_decode(token);
        if (decoded.empty()) {
            return false;
        }
        auto sv = to_sstring_view(decoded);
        if (sv[0] == 'O') {
            is_prefix = false;
        } else if (sv[0] == 'P') {
            is_prefix = true;
        } else {
            return false;
        }
        key = sstring(sv.substr(1));
        return true;
    } catch (...) {
        return false;
    }
}

static void finalize_empty_range(list_objects_params& params) {
    if (!params.empty_range) {
        params.empty_range = params.prefix_upper
                && !params.lower_key.empty()
                && params.lower_key >= *params.prefix_upper;
    }
}

static void try_tighten_lower_bound(list_objects_params& p, sstring key, bool inclusive) {
    if (key > p.lower_key || (key == p.lower_key && p.lower_inclusive)) {
        p.lower_key = std::move(key);
        p.lower_inclusive = inclusive;
    }
}

static constexpr std::string_view default_bucket_region = "default";

static bool parse_create_bucket_configuration_xml(sstring& body, sstring& region_out) {
    if (trim_ascii_whitespace(body).empty()) {
        return true;
    }

    auto doc = std::make_unique<rapidxml::xml_document<>>();
    try {
        doc->parse<0>(body.data());
    } catch (const rapidxml::parse_error&) {
        return false;
    }

    auto* root = doc->first_node("CreateBucketConfiguration");
    if (!root || root->next_sibling() != nullptr) {
        return false;
    }
    if (auto* loc = root->first_node("LocationConstraint")) {
        auto val = trim_ascii_whitespace(std::string_view(loc->value(), loc->value_size()));
        if (!val.empty()) {
            region_out = sstring(val);
        }
    }
    return true;
}

bool bucket_handler::needs_bucket_check(const s3_req_state& req_state) const noexcept {
    if (req_state.op == OP_PUT && req_state.req->query_parameters.empty()){
        // when CreateBucket no need to check bucket
        return false;
    }

    return true;
}

bool bucket_handler::needs_bucket_tracking(const s3_req_state& req_state) const noexcept {
    // drain_bucket() is called by DeleteBucket, so DeleteBucket must not be tracked
    return req_state.op != OP_DELETE;
}

future<s3_op_handle_result>
bucket_handler::do_handle(s3_req_state& req_state) {
    switch (req_state.op) {
        case OP_PUT:
            co_return co_await handle_create_bucket(req_state);
        case OP_DELETE:
            co_return co_await handle_delete_bucket(req_state);
        case OP_HEAD:
            co_return co_await handle_head_bucket(req_state);
        case OP_GET: {
            const auto& qparams = req_state.req->query_parameters;
            if (qparams.contains("location")) {
                co_return co_await handle_get_bucket_location(req_state);
            } else if (qparams.contains("policy") || qparams.contains("cors") || qparams.contains("acl")) {
                // todo currently unsupported
                s3_op_handle_result res;
                res.status = reply::status_type::ok;
                co_return res;
            }
            if (qparams.contains("list-type")) {
                // handle list objects v2
                co_return co_await handle_list_objects(req_state, true);
            }
            // handle list objects v1
            co_return co_await handle_list_objects(req_state, false);
        }
        default:
            co_return make_error_result(
                reply::status_type::method_not_allowed,
                "MethodNotAllowed",
                "The specified method is not allowed against this bucket resource.");
    }
}

future<s3_op_handle_result>
bucket_handler::handle_create_bucket(const s3_req_state& req_state) {
    const sstring& bucket = req_state.bucket;
    const request& req = *req_state.req;
    blogger.debug("handle create bucket[{}]", bucket);
    if (!validate_bucket_name(bucket)) {
        co_return make_error_result(
            reply::status_type::bad_request,
            "InvalidBucketName",
            "The specified bucket is not valid.");
    }

    sstring region(default_bucket_region);
    sstring body;
    if (req.content_stream) {
        body = co_await seastar::util::read_entire_stream_contiguous(*req.content_stream);
        if (is_sha256_hex(req_state.auth.payload_sha256)) {
            // not UNSIGNED-PAYLOAD, so need recomputing the body SHA-256 and compare
            sha256_hasher h;
            h.update(body.data(), body.size());
            const std::string actual_sha = to_hex(h.finalize());
            if (!constant_time_hex_equal(actual_sha, req_state.auth.payload_sha256)) {
                co_return make_error_result(
                    reply::status_type::bad_request,
                    "XAmzContentSHA256Mismatch",
                    "The provided 'x-amz-content-sha256' header does not match what was computed.");
            }
        }
    }
    if (!body.empty() && !parse_create_bucket_configuration_xml(body, region)) {
        co_return make_error_result(
            reply::status_type::bad_request,
            "MalformedXML",
            "The XML you provided was not well-formed or did not validate against our published schema.");
    }

    internal::create_bucket_result create_res;
    try {
        create_res = co_await internal::create_bucket(
            _proxy, bucket, req_state.auth.user_id, region, internal::default_bucket_shards, _ssg);
    }catch (...) {
        co_return make_error_result(
            reply::status_type::internal_server_error,
            "InternalError",
            format("create bucket[{}] failed: {}", bucket, std::current_exception()));
    }

    switch (create_res.status) {
        case internal::create_bucket_status::created: {
            // invalidate the bucket cache entry cross all cluster nodes
            co_await _bucket_cache.invalidate_cluster(bucket);
            s3_op_handle_result res;
            res.status = reply::status_type::ok;
            res.header["Location"] = "/" + bucket;
            co_return res;
        }
        case internal::create_bucket_status::already_owned_by_you:
            co_return make_error_result(
                reply::status_type::conflict,
                "BucketAlreadyOwnedByYou",
                "Your previous request to create the named bucket succeeded and you already own it.");
        case internal::create_bucket_status::already_exists:
            co_return make_error_result(
                reply::status_type::conflict,
                "BucketAlreadyExists",
                "The requested bucket name is not available. The bucket namespace is shared by all users of the system. Select a different name and try again.");
        default:
            co_return make_error_result(
                reply::status_type::internal_server_error,
                "InternalError",
                ::format("Unexpected bucket creation status {}.", static_cast<int>(create_res.status)));
    }

}

future<s3_op_handle_result>
bucket_handler::handle_delete_bucket(const s3_req_state& req_state) {
    const sstring& bucket = req_state.bucket;
    const sstring& owner = req_state.auth.user_id;
    const internal::bucket_info& bucket_info = *req_state.bucket_info;
    blogger.debug("handle delete bucket[{}] id={} caller={}", bucket, bucket_info.id, owner);

    // Phase 0: Fast-fail emptiness precheck before flipping status to `deleting`,
    // avoiding Paxos LWT, write draining, and write disruption on non-empty buckets.
    if (!co_await internal::is_bucket_empty(_proxy, bucket_info.id, bucket_info.shard_count)) {
        co_return make_error_result(
            reply::status_type::conflict,
            "BucketNotEmpty",
            format("bucket[{}] id={} precheck found non-empty bucket", bucket, bucket_info.id));
    }

    // Phase 1: Atomically mark bucket status active -> deleting via LWT.
    auto mark_res = co_await internal::mark_bucket_deleting(_proxy, bucket, owner, _ssg);
    switch (mark_res.status) {
        case internal::mark_bucket_deleting_status::ok:
            break;
        case internal::mark_bucket_deleting_status::not_found:
            co_return make_error_result(
                reply::status_type::not_found,
                "NoSuchBucket",
                ::format("The specified bucket {} does not exist", bucket));
        case internal::mark_bucket_deleting_status::access_denied:
            co_return make_error_result(
                reply::status_type::forbidden,
                "AccessDenied", "Access Denied.");
    }
    const auto& old_bucket_info = *mark_res.old_bucket_info;

    // Phase 2 & 3: Invalidate cached bucket state, drain in-flight writes across all nodes,
    // then verify the bucket is empty.
    bool empty = false;
    try {
        // invalidate the bucket cache entry cross all cluster nodes, because the effective bucket status is deleting now
        // then drain all bucket write ops cross all cluster nodes
        co_await _bucket_cache.invalidate_cluster(bucket, bucket_cache::default_drain_timeout);
        empty = co_await internal::is_bucket_empty(_proxy, old_bucket_info.id, old_bucket_info.shard_count);
    } catch (...) {
        blogger.error("error while draining and checking bucket[{}] id={} emptiness: {}",
                bucket, old_bucket_info.id, std::current_exception());
    }

    // Phase 4: Delete bucket (only if drain + check succeeded and empty), or restore to active.
    bool applied = co_await internal::finalize_delete_bucket(
            _proxy, bucket, old_bucket_info.id, /*is_delete=*/empty, _ssg);
    // re-invalidate the bucket cache entry cross all cluster nodes,
    // because the bucket is ether deleted or status changed
    co_await _bucket_cache.invalidate_cluster(bucket);
    if (!empty) {
        co_return make_error_result(
            reply::status_type::conflict,
            "BucketNotEmpty",
            "The bucket you tried to delete is not empty.");
    }
    if (!applied) {
        co_return make_error_result(
            reply::status_type::conflict,
            "OperationAborted",
            "A conflicting conditional operation is currently in progress against this resource.");
    }
    blogger.debug("deleted bucket[{}] id={}", bucket, old_bucket_info.id);
    s3_op_handle_result res;
    res.status = reply::status_type::no_content;
    co_return res;
}

future<s3_op_handle_result>
bucket_handler::handle_head_bucket(const s3_req_state& req_state) {
    blogger.debug("handle head bucket[{}]", req_state.bucket);
    s3_op_handle_result res;
    res.status = reply::status_type::ok;
    res.header["x-amz-bucket-region"] = req_state.bucket_info->region;
    co_return res;
}

future<s3_op_handle_result>
bucket_handler::handle_get_bucket_location(const s3_req_state& req_state) {
    blogger.debug("handle get bucket[{}] location request", req_state.bucket);
    s3_op_handle_result res;
    res.status = reply::status_type::ok;
    res.mime_type = mime_type_xml;
    res.resp_body = build_bucket_location_xml(req_state.bucket_info->region);
    co_return res;
}

future<s3_op_handle_result>
bucket_handler::handle_list_objects(const s3_req_state& req_state, bool is_v2) {
    const sstring& bucket = req_state.bucket;
    const char* op_name = is_v2 ? "list_objects_v2" : "list_objects_v1";
    auto parsed = is_v2 ? parse_list_objects_params_v2(*req_state.req) : parse_list_objects_params_v1(*req_state.req);
    if (auto* res = std::get_if<s3_op_handle_result>(&parsed)) {
        blogger.debug("{} bucket[{}] param parse result: status={}", op_name, bucket, res->status);
        co_return std::move(*res);
    }
    const auto& params = std::get<list_objects_params>(parsed);

    const int32_t shard_count = req_state.bucket_info->shard_count;

    blogger.debug("{} bucket[{}]: prefix='{}', delimiter='{}', max_keys={}, "
            "lower='{}' ({}), upper='{}', has_token={}, empty_range={}",
            op_name, bucket, params.prefix, params.delimiter, params.max_keys,
            params.lower_key, params.lower_inclusive ? "incl" : "excl",
            params.prefix_upper.value_or("<unbounded>"),
            !params.continuation_token.empty(), params.empty_range);

    const sstring& owner_id = req_state.bucket_info->owner;
    const sstring& owner_display_name = req_state.auth.user->display_name;

    if (params.max_keys == 0 || params.empty_range) {
        blogger.debug("{} bucket[{}] returning empty result immediately", op_name, bucket);
        s3_op_handle_result res;
        res.status = reply::status_type::ok;
        res.mime_type = mime_type_xml;
        res.resp_body = build_list_objects_xml(bucket, owner_id, owner_display_name, params, {}, false);
        co_return res;
    }

    internal::list_objects_query db_query{
        .bucket = bucket,
        .bucket_id = req_state.bucket_info->id,
        .shard_count = shard_count,
        .prefix = params.prefix,
        .delimiter = params.delimiter,
        .lower_key = params.lower_key,
        .lower_inclusive = params.lower_inclusive,
        .prefix_upper = params.prefix_upper,
        .max_keys = params.max_keys,
    };

    internal::list_objects_result list_res;
    try {
        list_res = co_await internal::list_objects(_proxy, db_query);
    } catch (const data_dictionary::no_such_column_family&) {
        co_return make_error_result(
            reply::status_type::internal_server_error,
            "InternalError",
            format("{} bucket[{}] failed: s3.object_metadata schema not found", op_name, bucket));
    }

    blogger.debug("{} bucket[{}] completed: key_count={}, is_truncated={}",
            op_name, bucket, list_res.entries.size(), list_res.is_truncated);

    s3_op_handle_result res;
    res.status = reply::status_type::ok;
    res.mime_type = mime_type_xml;
    res.resp_body = build_list_objects_xml(bucket, owner_id, owner_display_name, params, list_res.entries, list_res.is_truncated);
    co_return res;
}

std::variant<list_objects_params, s3_op_handle_result>
bucket_handler::parse_list_objects_params_common(const request& req, bool is_v2) {
    auto encoding_type = req.get_query_param("encoding-type");
    if (!encoding_type.empty() && encoding_type != "url") {
        return make_error_result(
            reply::status_type::bad_request,
            "InvalidArgument",
            "Invalid encoding-type specified; only 'url' is supported.");
    }

    uint32_t max_keys = default_max_keys;
    if (auto max_keys_str = req.get_query_param("max-keys"); !max_keys_str.empty()) {
        uint32_t parsed = 0;
        if (!parse_uint32(max_keys_str, parsed)) {
            return make_error_result(
                reply::status_type::bad_request,
                "InvalidArgument",
                "Invalid max-keys parameter.");
        }
        max_keys = std::min(parsed, default_max_keys);
    }

    list_objects_params params{
        .is_v2 = is_v2,
        .prefix = req.get_query_param("prefix"),
        .delimiter = req.get_query_param("delimiter"),
        .encoding_type = std::move(encoding_type),
        .max_keys = max_keys,
    };
    params.prefix_upper = smallest_str_strictly_greater_than(params.prefix);
    params.lower_key = params.prefix;
    return params;
}

std::variant<list_objects_params, s3_op_handle_result>
bucket_handler::parse_list_objects_params_v1(const request& req) {
    auto common = parse_list_objects_params_common(req, false);
    if (auto* res = std::get_if<s3_op_handle_result>(&common)) {
        return std::move(*res);
    }
    auto params = std::move(std::get<list_objects_params>(common));

    // handle v1-specific params
    params.marker = req.get_query_param("marker");
    params.fetch_owner = true;
    if (!params.marker.empty()) {
        if (is_common_prefix_marker(params.marker, params.prefix, params.delimiter)) {
            // marker is a CommonPrefix; skip all objects under
            if (auto start_after_inclusive = smallest_str_strictly_greater_than(params.marker)) {
                try_tighten_lower_bound(params, std::move(*start_after_inclusive), true);
            } else {
                // smallest str greater than marker not exist in lexical order, means no more objects to list
                params.empty_range = true;
            }
        } else {
            try_tighten_lower_bound(params, params.marker, false);
        }
    }

    finalize_empty_range(params);
    return params;
}

std::variant<list_objects_params, s3_op_handle_result>
bucket_handler::parse_list_objects_params_v2(const request& req) {
    if (req.get_query_param("list-type") != "2") {
        return make_error_result(
            reply::status_type::bad_request,
            "InvalidArgument",
            "Unsupported list-type parameter; only list-type=2 is valid.");
    }

    auto common = parse_list_objects_params_common(req, true);
    if (auto* res = std::get_if<s3_op_handle_result>(&common)) {
        return std::move(*res);
    }
    auto params = std::move(std::get<list_objects_params>(common));

    // handle v2-specific params
    params.start_after = req.get_query_param("start-after");
    params.continuation_token = req.get_query_param("continuation-token");
    params.fetch_owner = (req.get_query_param("fetch-owner") == "true");

    sstring continuation_token_key;
    bool token_is_prefix = false;
    if (!params.continuation_token.empty()) {
        if (!decode_continuation_token(params.continuation_token, token_is_prefix, continuation_token_key)) {
            return make_error_result(
                reply::status_type::bad_request,
                "InvalidArgument",
                "The continuation token provided is incorrect.");
        }
    }

    // continuation_token precedence over `start_after`.
    if(!continuation_token_key.empty()){
        // example:the bucket has:
        // "dir1/a.txt"
        // "dir1/b.txt"
        // "dir10"
        // 1. Suppose delimiter = "/", max-keys = 1,
        // Page 1 reads "dir1/a.txt", rolls it up into <CommonPrefixes><Prefix>dir1/</Prefix></CommonPrefixes>, and stops (max-keys = 1).
        // Page 2 decode the continuation_token as dir1/, use dir10 as inclusive lower bound to continue list
        // 2. Suppose delimiter not specified, max-keys = 1,
        // Page 1 reads "dir1/a.txt", and stops (max-keys = 1).
        // Page 2 decode the continuation_token as dir1/a.txt, just use dir1/a.txt as exclusive lower bound to continue list
        if (token_is_prefix) {
            // continuation_token_key is type of common prefix,
            // try to use the smallest str greater than continuation_token_key as inclusive lower bound
            if (auto start_after_inclusive = smallest_str_strictly_greater_than(continuation_token_key)) {
                try_tighten_lower_bound(params, std::move(*start_after_inclusive), true);
            } else {
                // smallest str greater than continuation_token_key not exist, means no more objects to list
                params.empty_range = true;
            }
        } else {
            // continuation_token_key is type of object key,
            // try to use continuation_token_key as exclusive lower bound
            try_tighten_lower_bound(params, std::move(continuation_token_key), false);
        }
    } else if (!params.start_after.empty()) {
        // if continuation_token is empty, try to use start_after (always exclusive)  as lower bound
        try_tighten_lower_bound(params, params.start_after, false);
    }

    finalize_empty_range(params);
    return params;
}

sstring
bucket_handler::build_bucket_location_xml(std::string_view region) {
    fmt::memory_buffer xml;
    xml.reserve(160 + region.size());
    auto out = fmt::appender(xml);
    fmt::format_to(out,
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"
            "<LocationConstraint xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">{}</LocationConstraint>\n",
            xml_escape(region));
    return sstring(xml.data(), xml.size());
}

sstring
bucket_handler::build_list_objects_xml(
        const sstring& bucket,
        const sstring& owner_id,
        const sstring& owner_display_name,
        const list_objects_params& params,
        const std::vector<internal::list_entry>& entries,
        bool is_truncated) {

    const bool url_encode = (params.encoding_type == "url");
    auto format_key = [url_encode] (std::string_view v) -> sstring {
        return url_encode ? xml_escape(url_encode_s3(v)) : xml_escape(v);
    };

    fmt::memory_buffer xml;
    xml.reserve(512 + entries.size() * 192);
    auto out = fmt::appender(xml);
    auto tag = [&out] (std::string_view name, const auto& val) {
        fmt::format_to(out, "<{}>{}</{}>", name, val, name);
    };

    fmt::format_to(out,
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"
            "<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">");

    tag("Name", xml_escape(bucket));
    tag("Prefix", format_key(params.prefix));

    if (params.is_v2) {
        if (!params.start_after.empty()) {
            tag("StartAfter", format_key(params.start_after));
        }
        if (!params.continuation_token.empty()) {
            tag("ContinuationToken", xml_escape(params.continuation_token));
        }
        if (is_truncated && !entries.empty()) {
            tag("NextContinuationToken", xml_escape(encode_continuation_token(entries.back())));
        }
        tag("KeyCount", entries.size());
    } else {
        tag("Marker", format_key(params.marker));
        if (is_truncated && !entries.empty() && !params.delimiter.empty()) {
            // NextMarker only set if you have the delimiter request parameter specified,
            // and the response is truncated
            tag("NextMarker", format_key(entries.back().key));
        }
    }

    tag("IsTruncated", is_truncated ? "true" : "false");
    tag("MaxKeys", params.max_keys);
    if (!params.delimiter.empty()) {
        tag("Delimiter", format_key(params.delimiter));
    }
    if (url_encode) {
        tag("EncodingType", "url");
    }

    fmt::memory_buffer cp_buf;
    auto cp_out = fmt::appender(cp_buf);
    const std::string owner_xml = params.fetch_owner
            ? fmt::format("<Owner><ID>{}</ID><DisplayName>{}</DisplayName></Owner>",
                    xml_escape(owner_id), xml_escape(owner_display_name))
            : std::string{};

    for (const auto& entry : entries) {
        if (entry.is_common_prefix) {
            fmt::format_to(cp_out, "<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>", format_key(entry.key));
            continue;
        }
        fmt::format_to(out,
                "<Contents>"
                "<Key>{}</Key>"
                "<LastModified>{}</LastModified>"
                "<ETag>\"{}\"</ETag>"
                "<Size>{}</Size>"
                "<StorageClass>STANDARD</StorageClass>"
                "{}"
                "</Contents>",
                format_key(entry.key),
                format_time_iso8601(entry.last_modified),
                xml_escape(entry.etag),
                entry.size,
                owner_xml);
    }

    if (cp_buf.size() > 0) {
        fmt::format_to(out, "{}", std::string_view(cp_buf.data(), cp_buf.size()));
    }

    fmt::format_to(out, "</ListBucketResult>\n");
    return sstring(xml.data(), xml.size());
}



} // namespace s3
