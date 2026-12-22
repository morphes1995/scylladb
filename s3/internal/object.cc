#include "s3/internal/object.hh"
#include "s3/internal/common.hh"

#include <optional>
#include <utility>

#include <boost/range/adaptor/transformed.hpp>
#include <seastar/core/coroutine.hh>

#include "bytes.hh"
#include "cql3/result_set.hh"
#include "db/consistency_level_type.hh"
#include "dht/i_partitioner.hh"
#include "gc_clock.hh"
#include "log.hh"
#include "mutation/mutation.hh"
#include "query-request.hh"
#include "query-result-reader.hh"
#include "schema/schema.hh"
#include "service/client_state.hh"
#include "service/storage_proxy.hh"
#include "utils/assert.hh"

namespace s3::internal {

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

} // namespace s3::internal
