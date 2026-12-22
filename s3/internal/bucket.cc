#include "s3/internal/bucket.hh"
#include "s3/internal/common.hh"
#include "s3/utils.hh"

#include <algorithm>
#include <chrono>
#include <optional>
#include <utility>
#include <vector>

#include <boost/range/adaptor/transformed.hpp>
#include <seastar/core/coroutine.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/core/sharded.hh>

#include "bytes.hh"
#include "cql3/query_options.hh"
#include "cql3/result_set.hh"
#include "cql3/selection/selection.hh"
#include "db/config.hh"
#include "db/consistency_level_type.hh"
#include "db/timeout_clock.hh"
#include "dht/i_partitioner.hh"
#include "gc_clock.hh"
#include "log.hh"
#include "mutation/mutation.hh"
#include "query-request.hh"
#include "query-result-reader.hh"
#include "replica/database.hh"
#include "schema/schema.hh"
#include "service/client_state.hh"
#include "service/pager/query_pagers.hh"
#include "service/paxos/cas_request.hh"
#include "service/query_state.hh"
#include "service/storage_proxy.hh"
#include "types/types.hh"

namespace s3::internal {

using namespace seastar;

static logging::logger blogger("s3_bucket_internal");

static bucket_info parse_bucket_row(
        const std::vector<managed_bytes_opt>& row,
        const cql3::selection::selection& selection,
        std::optional<sstring> fallback_name = std::nullopt) {
    bucket_info info;
    if (fallback_name) {
        info.name = std::move(*fallback_name);
    }

    const auto& columns = selection.get_columns();
    auto col_it = columns.begin();
    for (const managed_bytes_opt& cell : row) {
        if (cell) {
            const std::string col_name = (*col_it)->name_as_text();
            cell->with_linearized([&] (bytes_view c) {
                if (col_name == "bucket") {
                    info.name = value_cast<sstring>(utf8_type->deserialize(c));
                } else if (col_name == "bucket_id") {
                    info.id = value_cast<utils::UUID>(uuid_type->deserialize(c));
                } else if (col_name == "creation_time") {
                    info.creation_time = value_cast<int64_t>(long_type->deserialize(c));
                } else if (col_name == "owner") {
                    info.owner = value_cast<sstring>(utf8_type->deserialize(c));
                } else if (col_name == "region") {
                    info.region = value_cast<sstring>(utf8_type->deserialize(c));
                } else if (col_name == "shard_count") {
                    int32_t sc = value_cast<int32_t>(int32_type->deserialize(c));
                    if (sc > 0) {
                        info.shard_count = sc;
                    }
                } else if (col_name == "status") {
                    info.status = static_cast<bucket_status>(value_cast<int16_t>(short_type->deserialize(c)));
                }
            });
        }
        ++col_it;
    }
    return info;
}

static query::partition_slice make_bucket_read_slice(
        const schema_ptr& schema,
        shared_ptr<cql3::selection::selection>& selection_out) {
    auto column_ids = boost::copy_range<query::column_id_vector>(
        schema->regular_columns() | boost::adaptors::transformed([] (const column_definition& cdef) {
            return cdef.id;
        }));
    selection_out = cql3::selection::selection::wildcard(schema);
    std::vector<query::clustering_range> ck_bounds{
        query::clustering_range::make_open_ended_both_sides()
    };
    return query::partition_slice(
        std::move(ck_bounds), {}, std::move(column_ids), selection_out->get_query_options());
}

future<std::optional<bucket_info>> get_bucket(
        service::storage_proxy& proxy,
        const sstring& bucket) {
    schema_ptr schema = get_bucket_metadata_schema(proxy);
    partition_key pk = make_bucket_pk(bucket);
    dht::partition_range_vector partition_ranges{
        dht::partition_range(dht::decorate_key(*schema, pk))
    };

    shared_ptr<cql3::selection::selection> selection;
    auto partition_slice = make_bucket_read_slice(schema, selection);

    auto command = ::make_lw_shared<query::read_command>(
        schema->id(),
        schema->version(),
        partition_slice,
        proxy.get_max_result_size(partition_slice),
        query::tombstone_limit(proxy.get_tombstone_limit()),
        query::row_limit(1));

    auto qr = co_await proxy.query(
        schema,
        std::move(command),
        std::move(partition_ranges),
        db::consistency_level::LOCAL_QUORUM,
        service::storage_proxy::coordinator_query_options(
            db::no_timeout, empty_service_permit(), service::client_state::for_internal_calls()));

    cql3::selection::result_set_builder builder(*selection, gc_clock::now());
    query::result_view::consume(
        *qr.query_result,
        partition_slice,
        cql3::selection::result_set_builder::visitor(builder, *schema, *selection));

    auto result_set = builder.build();
    if (result_set->empty()) {
        blogger.debug("bucket[{}] not found", bucket);
        co_return std::nullopt;
    }

    co_return parse_bucket_row(*result_set->rows().begin(), *selection, bucket);
}

future<std::vector<bucket_info>> list_buckets(service::storage_proxy& proxy) {
    schema_ptr schema = get_bucket_metadata_schema(proxy);
    shared_ptr<cql3::selection::selection> selection;
    auto partition_slice = make_bucket_read_slice(schema, selection);
    const auto max_result_size = proxy.get_max_result_size(partition_slice);

    auto read_cmd = ::make_lw_shared<query::read_command>(
        schema->id(),
        schema->version(),
        std::move(partition_slice),
        max_result_size,
        query::tombstone_limit(proxy.get_tombstone_limit()));

    dht::partition_range_vector ranges{dht::partition_range::make_open_ended_both_sides()};
    service::query_state qs(service::client_state::for_internal_calls(), empty_service_permit());
    cql3::query_options options(
        cql3::default_cql_config,
        db::consistency_level::LOCAL_QUORUM,
        std::optional<std::vector<sstring_view>>(),
        std::vector<cql3::raw_value>(),
        true,
        cql3::query_options::specific_options::DEFAULT);

    auto pager = service::pager::query_pagers::pager(
        proxy, schema, selection, qs, options, std::move(read_cmd), std::move(ranges));

    const auto now = gc_clock::now();
    const auto& cfg = proxy.local_db().get_config();
    const auto timeout = db::timeout_clock::now() + std::chrono::milliseconds(cfg.range_request_timeout_in_ms());
    constexpr uint32_t page_size = 1024;

    cql3::selection::result_set_builder rs_builder(*selection, now);
    while (!pager->is_exhausted()) {
        co_await pager->fetch_page(rs_builder, page_size, now, timeout);
    }

    auto rs = rs_builder.build();
    std::vector<bucket_info> buckets;
    buckets.reserve(rs->size());
    for (const auto& row : rs->rows()) {
        bucket_info info = parse_bucket_row(row, *selection);
        if (info.status == bucket_status::active) {
            buckets.push_back(std::move(info));
        }
    }
    std::sort(buckets.begin(), buckets.end(), [] (const bucket_info& a, const bucket_info& b) {
        return a.name < b.name;
    });
    blogger.debug("list_buckets returned {} active buckets", buckets.size());
    co_return buckets;
}


class create_bucket_cas_request final : public service::cas_request {
    schema_ptr _schema;
    shared_ptr<cql3::selection::selection> _selection;
    partition_key _pk;
    bucket_info _target;
    std::optional<bucket_info> _existing;

    void apply_cell(
            deletable_row& row,
            const char* col_name,
            api::timestamp_type ts,
            bytes_view value) const {
        if (const column_definition* cdef = _schema->get_column_definition(to_bytes(col_name))) {
            row.cells().apply(*cdef, atomic_cell::make_live(*cdef->type, ts, value));
        }
    }

public:
    create_bucket_cas_request(
            schema_ptr schema,
            shared_ptr<cql3::selection::selection> selection,
            partition_key pk,
            bucket_info target)
        : _schema(std::move(schema))
        , _selection(std::move(selection))
        , _pk(std::move(pk))
        , _target(std::move(target)) {}

    //  return a mutation that will be used as a value for paxos 'propose' stage, or
    //  it can return an empty option in which case an empty mutation will be used
    //  qr: query result form prepare & read stage of LWT
    std::optional<mutation> apply(
            foreign_ptr<lw_shared_ptr<query::result>> qr,
            const query::partition_slice& slice,
            api::timestamp_type ts) override {
        // apply() may be invoked multiple times under Paxos contention.
        _existing.reset();

        cql3::selection::result_set_builder builder(*_selection, gc_clock::now());
        query::result_view::consume(
            *qr,
            slice,
            cql3::selection::result_set_builder::visitor(builder, *_schema, *_selection));

        auto result_set = builder.build();
        if (!result_set->empty()) {
            // bucket already exists
            _existing = parse_bucket_row(*result_set->rows().begin(), *_selection, _target.name);
            return std::nullopt;
        }

        mutation m(_schema, _pk);
        auto& row = m.partition().clustered_row(*_schema, clustering_key::make_empty());
        row.apply(row_marker(ts));
        apply_cell(row, "bucket_id", ts, uuid_type->decompose(_target.id));
        apply_cell(row, "creation_time", ts, long_type->decompose(_target.creation_time));
        apply_cell(row, "owner", ts, utf8_type->decompose(_target.owner));
        apply_cell(row, "region", ts, utf8_type->decompose(_target.region));
        apply_cell(row, "shard_count", ts, int32_type->decompose(_target.shard_count));
        apply_cell(row, "status", ts, short_type->decompose(static_cast<int16_t>(_target.status)));
        // mutation of bucket will be created
        return m;
    }

    const std::optional<bucket_info>& existing() const noexcept {
        return _existing;
    }
};

static future<create_bucket_result> create_bucket_on_host_shard(
        service::storage_proxy& proxy,
        const sstring& bucket,
        const utils::UUID& bucket_id,
        const sstring& owner,
        const sstring& region,
        int32_t shard_count,
        int64_t creation_time) {
    schema_ptr schema = get_bucket_metadata_schema(proxy);
    partition_key pk = make_bucket_pk(bucket);
    dht::decorated_key dk = dht::decorate_key(*schema, pk);
    dht::partition_range_vector partition_ranges{dht::partition_range(dk)};

    shared_ptr<cql3::selection::selection> selection;
    auto partition_slice = make_bucket_read_slice(schema, selection);
    const auto max_result_size = proxy.get_max_result_size(partition_slice);

    // used in prepare & read stage of LWT
    auto read_cmd = ::make_lw_shared<query::read_command>(
        schema->id(),
        schema->version(),
        std::move(partition_slice),
        max_result_size,
        query::tombstone_limit(proxy.get_tombstone_limit()),
        query::row_limit(1));

    bucket_info target{
        .name = bucket,
        .id = bucket_id,
        .creation_time = creation_time,
        .owner = owner,
        .region = region,
        .shard_count = shard_count,
        .status = bucket_status::active,
    };

    auto cas_req = seastar::make_shared<create_bucket_cas_request>(
        schema, std::move(selection), std::move(pk), target);

    const auto& cfg = proxy.local_db().get_config();
    auto now = service::storage_proxy::clock_type::now();
    auto write_timeout = now + std::chrono::milliseconds(cfg.write_request_timeout_in_ms());
    auto cas_timeout = now + std::chrono::milliseconds(cfg.cas_contention_timeout_in_ms());

    bool applied = co_await proxy.cas(
        schema,
        cas_req,
        std::move(read_cmd),
        std::move(partition_ranges),
        service::storage_proxy::coordinator_query_options(
            write_timeout, empty_service_permit(), service::client_state::for_internal_calls()),
        db::consistency_level::LOCAL_SERIAL,
        db::consistency_level::LOCAL_QUORUM,
        write_timeout,
        cas_timeout);

    if (applied) {
        blogger.debug("created bucket[{}] id={} owner={} region={}", bucket, bucket_id, owner, region);
        co_return create_bucket_result{
            .status = create_bucket_status::created,
            .info = std::move(target),
        };
    }

    if (cas_req->existing()) {
        const auto& existing = *cas_req->existing();
        auto status = (existing.owner == owner)
                ? create_bucket_status::already_owned_by_you
                : create_bucket_status::already_exists;
        blogger.debug("bucket[{}] already exists (existing owner={}, caller owner={})",
                bucket, existing.owner, owner);
        co_return create_bucket_result{
            .status = status,
            .info = existing,
        };
    }

    co_return create_bucket_result{
        .status = create_bucket_status::unknown,
        .info = std::move(target),
    };
}

future<create_bucket_result> create_bucket(
        service::storage_proxy& proxy,
        const sstring& bucket,
        const sstring& owner,
        const sstring& region,
        int32_t shard_count,
        std::optional<smp_service_group> ssg) {
    schema_ptr schema = get_bucket_metadata_schema(proxy);
    partition_key pk = make_bucket_pk(bucket);
    dht::decorated_key dk = dht::decorate_key(*schema, pk);
    const unsigned target_shard = service::storage_proxy::cas_shard(*schema, dk.token());
    const utils::UUID bucket_id = utils::make_random_uuid();
    const int64_t creation_time = object_version_clock::now();

    if (target_shard == this_shard_id()) {
        co_return co_await create_bucket_on_host_shard(
            proxy, bucket, bucket_id, owner, region, shard_count, creation_time);
    }

    auto invoke_fn = [bucket, bucket_id, owner, region, shard_count, creation_time] (service::storage_proxy& local_proxy) {
        return create_bucket_on_host_shard(
            local_proxy, bucket, bucket_id, owner, region, shard_count, creation_time);
    };
    if (ssg) {
        // ssg provide per-pair cross-shard concurrency limiting and isolation
        // when forwarding LWT cas() requests from the HTTP connection's shard to the bucket's owning shard
        co_return co_await proxy.container().invoke_on(target_shard, *ssg, std::move(invoke_fn));
    }
    co_return co_await proxy.container().invoke_on(target_shard, std::move(invoke_fn));
}

} // namespace s3::internal
