#include "s3/internal/objects_list.hh"
#include "s3/internal/common.hh"

#include <algorithm>
#include <memory>
#include <set>
#include <string_view>

#include <seastar/core/coroutine.hh>
#include <seastar/core/loop.hh>
#include <seastar/core/smp.hh>
#include <seastar/coroutine/parallel_for_each.hh>

#include "dht/i_partitioner.hh"
#include "dht/sharder.hh"
#include "keys.hh"
#include "log.hh"
#include "query-result-reader.hh"
#include "replica/database.hh"
#include "s3/util/string.hh"
#include "schema/schema.hh"
#include "service/client_state.hh"
#include "service/storage_proxy.hh"
#include "types/types.hh"

namespace s3::internal {

using namespace seastar;

static logging::logger logger("s3_objects_list");

// todo configurable
static constexpr size_t max_concurrent_bucket_shards_per_core = 16;

using shard_result_ptr = foreign_ptr<std::unique_ptr<std::vector<list_entry>>>;

// Bounded sorted collector maintained locally on a single CPU shard.
// Holds at most `target_limit` (max_keys + 1) smallest distinct entries and
// provides a dynamic exclusive upper-bound cutoff so subsequent bucket shards
// on the same core can tighten the query key range.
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

    // Returns the largest key currently held on this shard once `_entries` reaches `_target_limit`.
    // Inside `list_single_bucket_shard`, before each query, `current_cutoff()` is used to:
    // 1) tighten `effective_upper` as an exclusive clustering bound (`< *effective_upper`).
    // 2) short-circuit immediately without querying DB when `cur_lower >= *effective_upper`.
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

// Scans a single bucket shard in paged batches until the range is exhausted or enough distinct entries are found.
static future<> list_single_bucket_shard(
        service::storage_proxy& local_proxy,
        schema_ptr schema,
        int32_t bucket_shard_id,
        const list_objects_query& query,
        size_t target_limit,
        shard_entry_collector& collector) {
    const column_definition* size_col = schema->get_column_definition(to_bytes("size"));
    const column_definition* etag_col = schema->get_column_definition(to_bytes("etag"));
    query::column_id_vector column_ids;
    column_ids.push_back(size_col->id);
    column_ids.push_back(etag_col->id);

    partition_key pk = make_bucket_shard_pk(query.bucket_id, bucket_shard_id);
    dht::decorated_key dk = dht::decorate_key(*schema, pk);

    sstring cur_lower = query.lower_key;
    bool cur_lower_inclusive = query.lower_inclusive;

    // Deduplicates multiple versions of the same object within a bucket shard.
    std::optional<sstring> last_seen_object;
    // distinct S3 objects and CommonPrefixes have been produced by this single bucket shard so far.
    // why needed?
    // collector is shared across all bucket shards on the same CPU core,
    // so collector current size does not tell you how many entries this bucket shard contributed
    size_t local_distinct_count = 0;
    size_t batches = 0;
    uint64_t total_rows = 0;
    const uint64_t batch_row_limit = std::clamp<uint64_t>(target_limit * 2, 64, 4096);

    while (local_distinct_count < target_limit) {
        std::optional<sstring> effective_upper = query.prefix_upper;
        if (auto cutoff = collector.current_cutoff()) {
            // Try to tighten the query upper bound.
            if (!effective_upper || *cutoff < *effective_upper) {
                effective_upper = std::move(cutoff);
            }
        }

        if (effective_upper && cur_lower >= *effective_upper) {
            // No more keys need to be queried.
            if (batches > 0) {
                logger.debug("list_objects bucket[{}/{}] stopped by upper bound: lower='{}' >= upper='{}'",
                        query.bucket, bucket_shard_id, cur_lower, *effective_upper);
            }
            break;
        }
        ++batches;

        // Build the query clustering range.
        std::optional<query::clustering_range::bound> start_bound;
        if (!cur_lower.empty() || !cur_lower_inclusive) {
            start_bound.emplace(make_object_ck(cur_lower), cur_lower_inclusive);
        }
        std::optional<query::clustering_range::bound> end_bound;
        if (effective_upper) {
            end_bound.emplace(make_object_ck(*effective_upper), false);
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
            const list_objects_query& q;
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
                    // Skip objects falling before the last CommonPrefix.
                    return;
                }

                if (!q.delimiter.empty()) {
                    auto dpos = object_name.find(q.delimiter, q.prefix.size());
                    if (dpos != sstring::npos) {
                        // find a valid common prefix entry
                        sstring cp = object_name.substr(0, dpos + q.delimiter.size());
                        col.add(list_entry{
                            .key = cp,
                            .is_common_prefix = true,
                        });
                        ++distinct_cnt;
                        auto next_after_cp = smallest_str_strictly_greater_than(cp);
                        if (!next_after_cp) {
                            // no representable string strictly greater than cp in lexical order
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
            schema, query, target_limit, collector,
            cur_lower, cur_lower_inclusive, last_seen_object,
            local_distinct_count, rows_in_batch, exhausted
        };
        query::result_view::consume(*qr.query_result, partition_slice, visitor);
        total_rows += rows_in_batch;

        if (exhausted) {
            // no representable string range to query further
            break;
        }
        if (rows_in_batch < batch_row_limit && !qr.query_result->is_short_read()) {
            // this batch is not full and query result not short read which indicates no keys anymore
            break;
        }
    }

    if (total_rows > 0) {
        logger.debug("list_objects bucket[{}/{}] finished: batches={}, raw_rows={}, distinct_entries={}",
                query.bucket, bucket_shard_id, batches, total_rows, local_distinct_count);
    }
}

// Named coroutine so all arguments live in the coroutine frame across suspension points.
static future<shard_result_ptr> list_bucket_shards_on_core(
        service::storage_proxy& local_proxy,
        list_objects_query query,
        size_t target_limit,
        std::vector<int32_t> bs_list) {
    schema_ptr local_schema = get_object_metadata_schema(local_proxy);
    shard_entry_collector collector(target_limit);

    logger.debug("list_objects scanning {} bucket shards for bucket[{}], target_limit={}",
            bs_list.size(), query.bucket, target_limit);

    co_await seastar::max_concurrent_for_each(
            bs_list,
            max_concurrent_bucket_shards_per_core,
            [&] (int32_t bs) -> future<> {
        return list_single_bucket_shard(local_proxy, local_schema, bs, query, target_limit, collector);
    });

    auto cutoff = collector.current_cutoff();
    auto sorted = collector.take_sorted();
    logger.debug("list_objects bucket[{}] collected {} entries (cutoff='{}')",
            query.bucket, sorted.size(), cutoff ? std::string_view(*cutoff) : std::string_view("<none>"));

    // return list result to the host shard
    co_return make_foreign(std::make_unique<std::vector<list_entry>>(std::move(sorted)));
}

static std::vector<std::vector<int32_t>> group_bucket_shards_by_cpu(
        service::storage_proxy& proxy,
        const schema_ptr& schema,
        const utils::UUID& bucket_id,
        int32_t shard_count) {
    SCYLLA_ASSERT(shard_count > 0);
    auto erm = proxy.local_db().find_column_family(schema->id()).get_effective_replication_map();
    const auto& sharder = erm->get_sharder(*schema);
    std::vector<std::vector<int32_t>> per_cpu_bucket_shards(smp::count);
    for (int32_t bs = 0; bs < shard_count; ++bs) {
        partition_key pk = make_bucket_shard_pk(bucket_id, bs);
        dht::decorated_key dk = dht::decorate_key(*schema, pk);
        unsigned cpu_shard = sharder.shard_for_reads(dk.token());
        per_cpu_bucket_shards[cpu_shard].push_back(bs);
    }
    return per_cpu_bucket_shards;
}

future<list_objects_result> list_objects(
        service::storage_proxy& proxy,
        const list_objects_query& query) {
    schema_ptr schema = get_object_metadata_schema(proxy);

    // Group the bucket shards by the Seastar CPU shard owning their partition token.
    const int32_t shard_count = query.shard_count;
    auto per_cpu_bucket_shards = group_bucket_shards_by_cpu(proxy, schema, query.bucket_id, shard_count);

    // Look ahead one extra entry to determine `is_truncated`.
    const size_t target_limit = static_cast<size_t>(query.max_keys) + 1;
    std::vector<shard_result_ptr> shard_results(smp::count);
    // some cpu shard may contain no bucket shard
    std::vector<unsigned> effective_shards;
    effective_shards.reserve(smp::count);
    for (unsigned s = 0; s < smp::count; ++s) {
        if (!per_cpu_bucket_shards[s].empty()) {
            effective_shards.push_back(s);
        }
    }

    auto& proxy_sharded = proxy.container();
    logger.debug("list_objects bucket[{}] fanning out {} bucket shards across {} active CPU shards",
            query.bucket, shard_count, effective_shards.size());
    co_await seastar::coroutine::parallel_for_each(effective_shards, [&] (unsigned cpu_shard) -> future<> {
        auto bs_list = std::move(per_cpu_bucket_shards[cpu_shard]);
        shard_results[cpu_shard] = co_await proxy_sharded.invoke_on(
                cpu_shard,
                [query, target_limit, bs_list = std::move(bs_list)] (service::storage_proxy& local_proxy) mutable {
            return list_bucket_shards_on_core(local_proxy, std::move(query), target_limit, std::move(bs_list));
        });
    });

    // K-way merge across shard results using a min-heap.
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

    list_objects_result result;
    result.entries.reserve(query.max_keys);
    // used to common prefix de-duplication
    std::optional<std::string_view> last_valid_common_prefix;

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
        } else if (result.entries.size() >= query.max_keys) {
            result.is_truncated = true;
            break;
        } else {
            if (candidate.is_common_prefix) {
                last_valid_common_prefix = std::string_view(candidate.key);
            }
            result.entries.push_back(candidate);
        }

        if (++cur.index < cur.vec->size()) {
            // heap cursor re-add to heap with increased index and heap rebuild
            min_heap.push_back(cur);
            std::push_heap(min_heap.begin(), min_heap.end(), heap_cmp);
        }
    }

    logger.debug("list_objects bucket[{}] merged: key_count={}, is_truncated={}",
            query.bucket, result.entries.size(), result.is_truncated);
    co_return result;
}

static future<bool> shard_has_any_object(
        service::storage_proxy& local_proxy,
        utils::UUID bucket_id,
        std::vector<int32_t> bs_list) {
    schema_ptr schema = get_object_metadata_schema(local_proxy);
    // so select the small always-present `size` column to reliably detect live object rows without reading `payload`.
    const column_definition* size_col = schema->get_column_definition(to_bytes("size"));
    SCYLLA_ASSERT(size_col != nullptr);
    query::column_id_vector column_ids{size_col->id};
    auto slice_opts = query::partition_slice::option_set::of<query::partition_slice::option::send_clustering_key>();

    bool found = false;
    co_await seastar::max_concurrent_for_each(
            bs_list,
            max_concurrent_bucket_shards_per_core,
            [&] (int32_t bs) -> future<> {
        if (found) {
            // live object row already founded in other bucket shard. no need to query
            co_return;
        }
        partition_key pk = make_bucket_shard_pk(bucket_id, bs);
        dht::decorated_key dk = dht::decorate_key(*schema, pk);
        std::vector<query::clustering_range> ck_bounds{
            query::clustering_range::make_open_ended_both_sides()
        };
        auto partition_slice = query::partition_slice(
            std::move(ck_bounds), {}, column_ids, slice_opts);
        auto command = ::make_lw_shared<query::read_command>(
            schema->id(),
            schema->version(),
            partition_slice,
            local_proxy.get_max_result_size(partition_slice),
            query::tombstone_limit(local_proxy.get_tombstone_limit()),
            query::row_limit(1));

        auto qr = co_await local_proxy.query(
            schema,
            std::move(command),
            dht::partition_range_vector{dht::partition_range(dk)},
            db::consistency_level::LOCAL_QUORUM,
            service::storage_proxy::coordinator_query_options(
                db::no_timeout, empty_service_permit(), service::client_state::for_internal_calls()));

        if (found) {
            // live object row already founded in other bucket shard. no need to parse query result
            co_return;
        }

        struct exists_visitor {
            bool& found;
            void accept_new_partition(const partition_key&, uint64_t) {}
            void accept_new_partition(uint64_t) {}
            void accept_partition_end(const query::result_row_view&) {}
            void accept_new_row(const query::result_row_view&, const query::result_row_view&) { found = true; }
            void accept_new_row(const clustering_key&, const query::result_row_view&, const query::result_row_view&) { found = true; }
        };
        exists_visitor visitor{found};
        query::result_view::consume(*qr.query_result, partition_slice, visitor);
    });
    co_return found;
}

future<bool> is_bucket_empty(
        service::storage_proxy& proxy,
        const utils::UUID& bucket_id,
        int32_t shard_count) {
    schema_ptr schema = get_object_metadata_schema(proxy);
    auto per_cpu_bucket_shards = group_bucket_shards_by_cpu(proxy, schema, bucket_id, shard_count);

    std::vector<unsigned> effective_shards;
    effective_shards.reserve(smp::count);
    for (unsigned s = 0; s < smp::count; ++s) {
        if (!per_cpu_bucket_shards[s].empty()) {
            effective_shards.push_back(s);
        }
    }

    bool any_object = false;
    auto& proxy_sharded = proxy.container();
    co_await seastar::coroutine::parallel_for_each(effective_shards, [&] (unsigned cpu_shard) -> future<> {
        auto bs_list = std::move(per_cpu_bucket_shards[cpu_shard]);
        bool shard_found = co_await proxy_sharded.invoke_on(
                cpu_shard,
                [bucket_id, bs_list = std::move(bs_list)] (service::storage_proxy& local_proxy) mutable {
            return shard_has_any_object(local_proxy, bucket_id, std::move(bs_list));
        });
        if (shard_found) {
            any_object = true;
        }
    });
    logger.debug("is_bucket_empty bucket_id={} empty={}", bucket_id, !any_object);
    co_return !any_object;
}

} // namespace s3::internal
