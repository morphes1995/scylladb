#include "s3/stor/object.hh"
#include "s3/stor/common.hh"

#include <algorithm>
#include <array>
#include <optional>
#include <utility>

#include <boost/range/adaptor/transformed.hpp>
#include <seastar/core/coroutine.hh>

#include "bytes.hh"
#include "bytes_ostream.hh"
#include "cql3/result_set.hh"
#include "db/consistency_level_type.hh"
#include "dht/i_partitioner.hh"
#include "gc_clock.hh"
#include "idl/mutation.dist.hh"
#include "idl/mutation.dist.impl.hh"
#include "log.hh"
#include "mutation/frozen_mutation.hh"
#include "mutation/mutation.hh"
#include "query-request.hh"
#include "query-result-reader.hh"
#include "schema/schema.hh"
#include "service/client_state.hh"
#include "service/storage_proxy.hh"
#include "types/types.hh"
#include "utils/assert.hh"

namespace s3::stor {

using namespace seastar;

static logging::logger logger("s3_object_internal");

future<bool> query_object(
    service::storage_proxy& proxy,
    const utils::UUID& bucket_id,
    const sstring& object,
    int32_t shard_count,
    const std::vector<sstring>& column_names,
    row_result_handler handle_row) {

    schema_ptr schema = get_object_metadata_schema(proxy);

    // 1. Assemble partition and clustering keys
    partition_key pk = make_object_pk(bucket_id, object, shard_count);
    clustering_key ck = make_object_ck(object);

    dht::partition_range_vector partition_ranges{dht::partition_range(dht::decorate_key(*schema, pk))};
    std::vector<query::clustering_range> ck_bounds{
        query::clustering_range::make_starting_with(query::clustering_range::bound(ck))
    };

    // 2. Build column selection and partition slice
    shared_ptr<cql3::selection::selection> selection;
    query::column_id_vector column_ids;

    if (column_names.empty()) {
        column_ids = boost::copy_range<query::column_id_vector>(
            schema->regular_columns() | boost::adaptors::transformed([] (const column_definition& cdef) { return cdef.id; }));
        selection = cql3::selection::selection::wildcard(schema);
    } else {
        std::vector<const column_definition*> col_defs;
        col_defs.reserve(column_names.size());
        column_ids.reserve(column_names.size());
        for (const auto& name : column_names) {
            const column_definition* cdef = schema->get_column_definition(to_bytes(name));
            col_defs.push_back(cdef);
            column_ids.push_back(cdef->id);
        }
        selection = cql3::selection::selection::for_columns(schema, std::move(col_defs));
    }

    auto partition_slice = query::partition_slice(
        std::move(ck_bounds), {}, std::move(column_ids), selection->get_query_options());

    auto command = ::make_lw_shared<query::read_command>(
        schema->id(),
        schema->version(),
        partition_slice,
        proxy.get_max_result_size(partition_slice),
        query::tombstone_limit(proxy.get_tombstone_limit()),
        query::row_limit(1));

    // 3. Execute query
    auto qr = co_await proxy.query(
        schema,
        std::move(command),
        std::move(partition_ranges),
        db::consistency_level::LOCAL_ONE,
        service::storage_proxy::coordinator_query_options(
            db::no_timeout, empty_service_permit(), service::client_state::for_internal_calls()));

    // 4. Build result set and check existence
    cql3::selection::result_set_builder builder(*selection, gc_clock::now());
    query::result_view::consume(
        *qr.query_result,
        partition_slice,
        cql3::selection::result_set_builder::visitor(builder, *schema, *selection));

    auto result_set = builder.build();
    if (result_set->empty()) {
        logger.debug("object {}/{} not found", bucket_id, object);
        co_return false;
    }

    SCYLLA_ASSERT(result_set->size() == 1);

    // 5. Invoke caller-provided handler for row parsing
    handle_row(*result_set->rows().begin(), *selection);

    co_return true;
}

future<> mutate_object(
    service::storage_proxy& proxy,
    const utils::UUID& bucket_id,
    const sstring& object,
    int32_t shard_count,
    int64_t version,
    row_mutation_handler populate_row) {

    schema_ptr schema = get_object_metadata_schema(proxy);

    partition_key pk = make_object_pk(bucket_id, object, shard_count);
    clustering_key ck = make_object_ck(object, version);

    mutation m(schema, std::move(pk));
    auto& row = m.partition().clustered_row(*schema, std::move(ck));
    api::timestamp_type now = api::new_timestamp();

    populate_row(*schema, row, now);

    co_await proxy.mutate(
        std::vector<mutation>{std::move(m)},
        db::consistency_level::ALL,
        db::no_timeout,
        nullptr,
        empty_service_permit(),
        db::allow_per_partition_rate_limit::yes);
}

static frozen_mutation build_put_object_frozen_mutation(
        const schema& s,
        partition_key pk,
        const clustering_key& ck,
        api::timestamp_type now,
        int32_t size,
        const sstring& etag,
        const fragmented_temporary_buffer& payload) {
    struct put_col {
        column_id id;
        bool is_payload;
        bytes value;
    };

    std::array<put_col, 4> cols;
    size_t col_count = 0;
    auto add_col = [&] (const bytes& name, bool is_payload, bytes value) {
        if (const column_definition* cdef = s.get_column_definition(name)) {
            cols[col_count++] = put_col{cdef->id, is_payload, std::move(value)};
        } else {
            logger.warn("col {} didn't exist in {}", name, s.cf_name());
        }
    };

    add_col(bytes("size"), false, int32_type->decompose(size));
    add_col(bytes("etag"), false, utf8_type->decompose(etag));
    add_col(bytes("payload"), true, bytes{});
    add_col(bytes("inlined"), false, boolean_type->decompose(true));

    // Scylla's serialized row wire format requires columns in strictly ascending column_id order.
    std::sort(cols.begin(), cols.begin() + col_count, [] (const put_col& a, const put_col& b) {
        return a.id < b.id;
    });

    const size_t initial_chunk_size = std::min<size_t>(payload.size_bytes() + 512, bytes_ostream::max_chunk_size());
    bytes_ostream out_bytes(initial_chunk_size);
    ser::writer_of_mutation<bytes_ostream> wom(out_bytes);
    std::move(wom)
        .write_table_id(s.id())
        .write_schema_version(s.version())
        .write_key(pk)
        .partition([&] (auto mp_writer) {
            auto rows_writer = std::move(mp_writer)
                .write_tomb(tombstone{})
                .start_static_row()
                .skip_columns()
                .end_static_row()
                .skip_range_tombstones()
                .start_rows();

            auto cols_writer = rows_writer.add()
                .write_key(ck)
                .start_marker_no_marker()
                .end_no_marker()
                .write_deleted_at(tombstone{})
                .start_cells()
                .start_columns();

            for (size_t i = 0; i < col_count; ++i) {
                auto lc = cols_writer.add()
                    .write_id(cols[i].id)
                    .start_c_variant()
                    .start_variant_live_cell()
                    .write_created_at(now);
                if (cols[i].is_payload) {
                    std::move(lc)
                        .write_fragmented_value(fragmented_temporary_buffer::view(payload))
                        .end_live_cell()
                        .end_variant()
                        .end_column();
                } else {
                    std::move(lc)
                        .write_value(cols[i].value)
                        .end_live_cell()
                        .end_variant()
                        .end_column();
                }
            }

            std::move(cols_writer)
                .end_columns()
                .end_cells()
                .write_shadowable_deleted_at(tombstone{})
                .end_deletable_row();

            std::move(rows_writer).end_rows().end_mutation_partition();
        })
        .end_mutation();

    return frozen_mutation(std::move(out_bytes), std::move(pk));
}

future<> put_object(
    service::storage_proxy& proxy,
    const utils::UUID& bucket_id,
    const sstring& object,
    int32_t shard_count,
    int64_t version,
    int32_t size,
    const sstring& etag,
    fragmented_temporary_buffer payload) {

    schema_ptr schema = get_object_metadata_schema(proxy);

    partition_key pk = make_object_pk(bucket_id, object, shard_count);
    clustering_key ck = make_object_ck(object, version);
    api::timestamp_type now = api::new_timestamp();

    frozen_mutation fm = build_put_object_frozen_mutation(
        *schema, std::move(pk), ck, now, size, etag, payload);
    // Release HTTP receive buffers immediately now that they are serialized into `fm`,
    // rather than pinning them across storage_proxy::mutate() disk/network I/O.
    payload = {};

    std::vector<frozen_mutation_and_schema> muts;
    muts.push_back(frozen_mutation_and_schema{std::move(fm), std::move(schema)});
    co_await proxy.mutate(
        std::move(muts),
        db::consistency_level::ALL,
        db::no_timeout,
        nullptr,
        empty_service_permit(),
        db::allow_per_partition_rate_limit::yes);
}

} // namespace s3::stor
