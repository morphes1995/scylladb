#include "bucket_handler.hh"
#include "utils.hh"
#include "query-result-reader.hh"
#include "utils/base64.hh"
#include "dht/sharder.hh"
#include "replica/database.hh"
#include "service/client_state.hh"

#include <fmt/format.h>
#include <seastar/core/loop.hh>
#include <seastar/core/smp.hh>
#include <seastar/coroutine/parallel_for_each.hh>

#include <algorithm>
#include <set>
#include <variant>

namespace s3 {

static logging::logger blogger("s3_bucket_handler");

static constexpr size_t max_concurrent_bucket_shards_per_core = 16;

static sstring encode_continuation_token(const list_entry& last_entry) {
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

// Bounded sorted collector maintained locally on a single CPU shard.
// Holds at most `target_limit` (max_keys + 1) smallest distinct entries and
// provides a dynamic exclusive upper-bound cutoff so subsequent bucket shards
// on the same core can tighten the query key range
class shard_entry_collector {
    size_t _target_limit;
    // O(1) current cutoff
    // O(log K) insert + evict
    // Automatic CommonPrefix deduplication
    // todo a heap may be better
    std::set<list_entry> _entries;

public:
    explicit shard_entry_collector(size_t target_limit)
        : _target_limit(target_limit) {}

    void add(list_entry entry) {
        if (_target_limit == 0) {
            return;
        }
        if (_entries.size() < _target_limit) {
            _entries.insert(std::move(entry));
            return;
        }
        const auto& max_elem = *_entries.rbegin();
        if (entry < max_elem) {
            // max elem out, entry in
            auto [it, inserted] = _entries.insert(std::move(entry));
            if (inserted) {
                _entries.erase(std::prev(_entries.end()));
            }
        }
    }

    // returns the largest key currently held this shard
    // when number of entries reaches target_limit
    // inside list_single_bucket_shard, before each query, current_cutoff() can used to:
    // 1) tightening the query upper bound. effective_upper starts as params.prefix_upper
    //    If collector.current_cutoff() returns a smaller string (*cutoff < *effective_upper),
    //    effective_upper is tightened to *cutoff, and passed to query's end_bound as an exclusive clustering bound (< *effective_upper).
    // 2) short-circuiting without query DB in second or even latter pages: If cur_lower >= *effective_upper,
    //    the remaining range [cur_lower, *effective_upper) is empty, so list_single_bucket_shard breaks immediately before issuing any DB query.
    std::optional<sstring> current_cutoff() const {
        if (_target_limit == 0 || _entries.size() < _target_limit) {
            return std::nullopt;
        }
        return _entries.rbegin()->key;
    }

    std::vector<list_entry> take_sorted() {
        std::vector<list_entry> result;
        result.reserve(_entries.size());
        for (auto it = _entries.begin(); it != _entries.end(); ) {
            auto node = _entries.extract(it++);
            result.push_back(std::move(node.value()));
        }
        return result;
    }
};

future<s3_op_handle_result>
bucket_handler::operator()(s3_req_state&& req_state) {
    if (op_from_method(req_state.method.c_str()) != OP_GET) {
        co_return make_error_result(
            reply::status_type::method_not_allowed,
            "MethodNotAllowed",
            "The specified method is not allowed against this bucket resource.");
    }

    const auto& qparams = req_state.req->query_parameters;
    if (qparams.contains("location")) {
        co_return co_await handle_get_bucket_location(req_state.bucket, std::move(req_state.req));
    }

    if (qparams.contains("list-type")) {
        // handle list objects v2
        co_return co_await handle_list_objects(req_state.bucket, std::move(req_state.req), true);
    }

    // handle list objects v1
    co_return co_await handle_list_objects(req_state.bucket, std::move(req_state.req), false);
}

future<s3_op_handle_result>
bucket_handler::handle_get_bucket_location(const sstring& bucket, std::unique_ptr<request> req){
    blogger.debug("handle get bucket[{}] location request", bucket);
    s3_op_handle_result res;
    res.status = reply::status_type::ok;
    res.mime_type = mime_type_xml;
    res.resp_body = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
                    "<LocationConstraint xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">default</LocationConstraint>\n";
    co_return res;
}

future<s3_op_handle_result>
bucket_handler::handle_list_objects(const sstring& bucket, std::unique_ptr<request> req, bool is_v2) {
    const char* op_name = is_v2 ? "list_objects_v2" : "list_objects_v1";
    auto parsed = is_v2 ? parse_list_objects_params_v2(*req) : parse_list_objects_params_v1(*req);
    if (auto* err = std::get_if<s3_op_handle_result>(&parsed)) {
        blogger.debug("{} bucket[{}] invalid request params, status={}", op_name, bucket, err->status);
        co_return std::move(*err);
    }
    const auto& params = std::get<list_objects_params>(parsed);

    blogger.debug("{} bucket[{}]: prefix='{}', delimiter='{}', max_keys={}, "
            "lower='{}' ({}), upper='{}', has_token={}, empty_range={}",
            op_name, bucket, params.prefix, params.delimiter, params.max_keys,
            params.lower_key, params.lower_inclusive ? "incl" : "excl",
            params.prefix_upper.value_or("<unbounded>"),
            !params.continuation_token.empty(), params.empty_range);

    if (params.max_keys == 0 || params.empty_range) {
        blogger.debug("{} bucket[{}] returning empty result immediately", op_name, bucket);
        s3_op_handle_result res;
        res.status = reply::status_type::ok;
        res.mime_type = mime_type_xml;
        res.resp_body = build_list_objects_xml(bucket, params, {}, false);
        co_return res;
    }

    schema_ptr schema;
    try {
        schema = get_object_metadata_schema();
    } catch (const data_dictionary::no_such_column_family&) {
        blogger.debug("{} bucket[{}] failed: s3.object_metadata schema not found", op_name, bucket);
        co_return make_error_result(
            reply::status_type::internal_server_error,
            "InternalError",
            "Object metadata table is not available.");
    }

    // Group the 1024 bucket shards by the Seastar CPU shard owning their partition token,
    auto erm = _proxy.local_db().find_column_family(schema->id()).get_effective_replication_map();
    const auto& sharder = erm->get_sharder(*schema);
    std::vector<std::vector<int32_t>> per_cpu_bucket_shards(smp::count);
    for (int32_t bs = 0; bs < default_bucket_shards; ++bs) {
        partition_key pk = make_bucket_shard_pk(bucket, bs);
        dht::decorated_key dk = dht::decorate_key(*schema, pk);
        unsigned cpu_shard = sharder.shard_for_reads(dk.token());
        per_cpu_bucket_shards[cpu_shard].push_back(bs);
    }

    // lookahead one more to determine IsTruncated or not
    const size_t target_limit = static_cast<size_t>(params.max_keys) + 1;
    std::vector<shard_result_ptr> shard_results(smp::count);
    // some cpu shard may contain no bucket shard
    std::vector<unsigned> effective_shards;
    effective_shards.reserve(smp::count);
    for (unsigned s = 0; s < smp::count; ++s) {
        if (!per_cpu_bucket_shards[s].empty()) {
            effective_shards.push_back(s);
        }
    }

    auto& proxy_sharded = _proxy.container();
    blogger.debug("{} bucket[{}] fanning out {} bucket shards across {} active CPU shards",
            op_name, bucket, default_bucket_shards, effective_shards.size());
    co_await seastar::coroutine::parallel_for_each(effective_shards, [&] (unsigned cpu_shard) -> future<> {
        auto bs_list = std::move(per_cpu_bucket_shards[cpu_shard]);
        shard_results[cpu_shard] = co_await proxy_sharded.invoke_on(
                cpu_shard,
                [bucket, params, target_limit, bs_list = std::move(bs_list)] (service::storage_proxy& local_proxy) mutable {
            return list_bucket_shards_on_core(local_proxy, std::move(bucket), std::move(params), target_limit, std::move(bs_list));
        });
    });

    // K-way merge across shard results using a min-heap
    struct heap_cursor {
        unsigned shard;
        size_t index;
        const std::vector<list_entry>* vec;
    };
    auto heap_cmp = [] (const heap_cursor& a, const heap_cursor& b) noexcept {
        return (*b.vec)[b.index] < (*a.vec)[a.index];
    };

    std::vector<heap_cursor> min_heap;
    min_heap.reserve(effective_shards.size());
    for (unsigned s : effective_shards) {
        if (shard_results[s] && !shard_results[s]->empty()) {
            min_heap.push_back(heap_cursor{s, 0, shard_results[s].get()});
        }
    }
    std::make_heap(min_heap.begin(), min_heap.end(), heap_cmp);

    std::vector<list_entry> page_entries;
    page_entries.reserve(params.max_keys);
    // used to common prefix de-duplication
    std::optional<std::string_view> last_valid_common_prefix;
    bool is_truncated = false;
    while (!min_heap.empty()) {
        // 1. swap the min entry to end
        // 2. fetch min entry from end
        // 3. remove min entry from end
        std::pop_heap(min_heap.begin(), min_heap.end(), heap_cmp);
        heap_cursor cur = min_heap.back();
        min_heap.pop_back();

        const list_entry& candidate = (*cur.vec)[cur.index];
        if (candidate.is_common_prefix && last_valid_common_prefix
                && *last_valid_common_prefix == std::string_view(candidate.key)) {
            // Skip duplicate CommonPrefix entry from another CPU shard.
            // based on the fact that all duplicate CommonPrefix entries from different shards arrive consecutively
        } else if (page_entries.size() >= params.max_keys) {
            is_truncated = true;
            break;
        } else {
            if (candidate.is_common_prefix) {
                last_valid_common_prefix = std::string_view(candidate.key);
            }
            page_entries.push_back(candidate);
        }

        if (++cur.index < cur.vec->size()) {
            // heap cursor re-add to heap with increased index and heap rebuild
            min_heap.push_back(cur);
            std::push_heap(min_heap.begin(), min_heap.end(), heap_cmp);
        }
    }

    blogger.debug("{} bucket[{}] completed: key_count={}, is_truncated={}",
            op_name, bucket, page_entries.size(), is_truncated);

    s3_op_handle_result res;
    res.status = reply::status_type::ok;
    res.mime_type = mime_type_xml;
    res.resp_body = build_list_objects_xml(bucket, params, page_entries, is_truncated);
    co_return res;
}

future<shard_result_ptr>
bucket_handler::list_bucket_shards_on_core(
        service::storage_proxy& local_proxy,
        sstring bucket,
        list_objects_params params,
        size_t target_limit,
        std::vector<int32_t> bs_list) {
    schema_ptr local_schema = local_proxy.data_dictionary().find_schema("s3", "object_metadata");
    shard_entry_collector collector(target_limit);

    blogger.debug("list_objects scanning {} bucket shards for bucket[{}], target_limit={}",
            bs_list.size(), bucket, target_limit);

    co_await seastar::max_concurrent_for_each(
            bs_list,
            max_concurrent_bucket_shards_per_core,
            [&] (int32_t bs) -> future<> {
        return list_single_bucket_shard(local_proxy, local_schema, bucket, bs, params, target_limit, collector);
    });

    auto cutoff = collector.current_cutoff();
    auto sorted = collector.take_sorted();
    blogger.debug("list_objects bucket[{}] collected {} entries (cutoff='{}')",
            bucket, sorted.size(), cutoff ? std::string_view(*cutoff) : std::string_view("<none>"));

    // return list result to the host shard
    co_return make_foreign(std::make_unique<std::vector<list_entry>>(std::move(sorted)));
}

// scan a bucket shard in paged batches until either the range is exhausted or enough distinct entries are found
future<>
bucket_handler::list_single_bucket_shard(
        service::storage_proxy& local_proxy,
        schema_ptr schema,
        const sstring& bucket,
        int32_t bucket_shard_id,
        const list_objects_params& params,
        size_t target_limit,
        shard_entry_collector& collector) {

    const column_definition* size_col = schema->get_column_definition(to_bytes("size"));
    const column_definition* etag_col = schema->get_column_definition(to_bytes("etag"));
    query::column_id_vector column_ids;
    column_ids.push_back(size_col->id);
    column_ids.push_back(etag_col->id);

    partition_key pk = base_handler::make_bucket_shard_pk(bucket, bucket_shard_id);
    dht::decorated_key dk = dht::decorate_key(*schema, pk);

    sstring cur_lower = params.lower_key;
    bool cur_lower_inclusive = params.lower_inclusive;

    // de-duplicates multiple versions of the same object within a bucket shard.
    std::optional<sstring> last_seen_object;
    // distinct S3  objects and CommonPrefixes have been produced by this single bucket shard so far.
    // why needed?
    // collector is shared across all bucket shards on the same CPU core,
    // so collector current size does not tell you how many entries this bucket shard contributed
    size_t local_distinct_count = 0;
    size_t batches = 0;
    uint64_t total_rows = 0;
    const uint64_t batch_row_limit = std::clamp<uint64_t>(target_limit * 2, 64, 4096);

    while (local_distinct_count < target_limit) {
        std::optional<sstring> effective_upper = params.prefix_upper;
        if (auto cutoff = collector.current_cutoff()) {
            // try to tighten the query upper bound
            if (!effective_upper || *cutoff < *effective_upper) {
                effective_upper = std::move(cutoff);
            }
        }

        if (effective_upper && cur_lower >= *effective_upper) {
            // no more keys need to query
            if (batches > 0) {
                blogger.debug("list_objects bucket[{}/{}] stopped by upper bound: lower='{}' >= upper='{}'",
                        bucket, bucket_shard_id, cur_lower, *effective_upper);
            }
            break;
        }
        ++batches;

        // build the query clustering range
        std::optional<query::clustering_range::bound> start_bound;
        if (!cur_lower.empty() || !cur_lower_inclusive) {
            start_bound.emplace(base_handler::make_object_ck(cur_lower, std::nullopt), cur_lower_inclusive);
        }
        std::optional<query::clustering_range::bound> end_bound;
        if (effective_upper) {
            end_bound.emplace(base_handler::make_object_ck(*effective_upper, std::nullopt), false);
        }
        query::clustering_row_ranges ck_bounds{
            query::clustering_range(std::move(start_bound), std::move(end_bound))
        };

        auto slice_opts = query::partition_slice::option_set::of<query::partition_slice::option::send_clustering_key>();
        auto partition_slice = query::partition_slice(std::move(ck_bounds), {}, column_ids, slice_opts);

        auto command = ::make_lw_shared<query::read_command>(
            schema->id(),
            schema->version(),
            partition_slice,
            local_proxy.get_max_result_size(partition_slice),
            query::tombstone_limit(local_proxy.get_tombstone_limit()),
            query::row_limit(batch_row_limit));

        auto qr = co_await local_proxy.query(
            schema,
            std::move(command),
            dht::partition_range_vector{dht::partition_range(dk)},
            db::consistency_level::LOCAL_ONE,
            service::storage_proxy::coordinator_query_options(
                db::no_timeout, empty_service_permit(), service::client_state::for_internal_calls()));

        uint64_t rows_in_batch = 0;
        bool exhausted = false;
        struct row_visitor {
            const schema_ptr& s;
            const column_definition* size_c;
            const column_definition* etag_c;
            const list_objects_params& p;
            size_t target_limit;
            shard_entry_collector& col;
            sstring& cur_low;
            bool& cur_low_inclusive;
            std::optional<sstring>& last_obj;
            size_t& distinct_cnt;
            uint64_t& row_cnt;
            bool& is_exhausted;

            /* unused callbacks */
            void accept_new_partition(const partition_key&, uint64_t) {}
            void accept_new_partition(uint64_t) {}
            void accept_partition_end(const query::result_row_view&) {}
            void accept_new_row(const query::result_row_view&, const query::result_row_view&) {}

            void accept_new_row(const clustering_key& ckey,
                                const query::result_row_view& /* ignore state row handling */,
                                const query::result_row_view& row) {
                ++row_cnt;
                if (distinct_cnt >= target_limit || is_exhausted) {
                    return;
                }

                auto comp_it = ckey.begin(*s);
                sstring object_name = comp_it->with_linearized([] (bytes_view bv) {
                    return sstring(to_sstring_view(bv));
                });
                ++comp_it;
                int64_t obj_time = comp_it->with_linearized([] (bytes_view bv) {
                    return value_cast<int64_t>(long_type->deserialize(bv));
                });

                // Rows within a bucket shard are ordered by (object ASC, time DESC);
                // keep only the latest version of each distinct object key.
                if (last_obj && object_name == *last_obj) {
                    return;
                }
                last_obj = object_name;

                if (object_name < cur_low || (!cur_low_inclusive && object_name == cur_low)) {
                    // Skip objects falling before the last common prefix
                    return;
                }

                if (!p.delimiter.empty()) {
                    auto dpos = object_name.find(p.delimiter, p.prefix.size());
                    if (dpos != sstring::npos) {
                        // find a valid common prefix entry
                        sstring cp = object_name.substr(0, dpos + p.delimiter.size());
                        col.add(list_entry{
                            .key = cp,
                            .is_common_prefix = true,
                        });
                        ++distinct_cnt;
                        auto next_after_cp = smallest_str_strictly_greater_than(cp);
                        if (!next_after_cp) {
                            // no representable string strictly greater than cp
                            // skip all rows left in query result set, and abort the next bucket shard query
                            is_exhausted = true;
                        } else {
                            cur_low = std::move(*next_after_cp);
                            cur_low_inclusive = true;
                        }
                        return;
                    }
                }

                // find a valid object entry
                int32_t obj_size = 0;
                sstring obj_etag;
                auto it = row.iterator();
                if (auto cell = it.next_atomic_cell()) {
                    obj_size = value_cast<int32_t>(int32_type->deserialize(cell->value().linearize()));
                }
                if (auto cell = it.next_atomic_cell()) {
                    obj_etag = value_cast<sstring>(utf8_type->deserialize(cell->value().linearize()));
                }

                // update current lower bound
                cur_low = object_name;
                cur_low_inclusive = false;

                col.add(list_entry{
                    .key = std::move(object_name),
                    .last_modified = obj_time,
                    .size = obj_size,
                    .etag = std::move(obj_etag),
                    .is_common_prefix = false,
                });
                ++distinct_cnt;
            }
        };

        row_visitor visitor{
            schema, size_col, etag_col, params,
            target_limit,
            collector,
            cur_lower, cur_lower_inclusive,
            last_seen_object,
            local_distinct_count, rows_in_batch,
            exhausted
        };
        query::result_view::consume(*qr.query_result, partition_slice, visitor);
        total_rows += rows_in_batch;

        if (exhausted) {
            // no representable string range to query further
            break;
        }
        if (rows_in_batch < batch_row_limit && !qr.query_result->is_short_read()) {
            // this batch is not full and  query result not short read which indicates no keys anymore
            break;
        }
    }

    if (total_rows > 0) {
        blogger.debug("list_objects bucket[{}/{}] finished: batches={}, raw_rows={}, distinct_entries={}",
                bucket, bucket_shard_id, batches, total_rows, local_distinct_count);
    }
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
    if (auto* err = std::get_if<s3_op_handle_result>(&common)) {
        return std::move(*err);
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
    if (auto* err = std::get_if<s3_op_handle_result>(&common)) {
        return std::move(*err);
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
bucket_handler::build_list_objects_xml(
        const sstring& bucket,
        const list_objects_params& params,
        const std::vector<list_entry>& entries,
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
                params.fetch_owner ? "<Owner><ID>default</ID><DisplayName>default</DisplayName></Owner>" : "");
    }

    if (cp_buf.size() > 0) {
        fmt::format_to(out, "{}", std::string_view(cp_buf.data(), cp_buf.size()));
    }

    fmt::format_to(out, "</ListBucketResult>\n");
    return sstring(xml.data(), xml.size());
}

} // namespace s3
