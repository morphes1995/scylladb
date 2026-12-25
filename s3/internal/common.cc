#include "s3/internal/common.hh"

#include <chrono>
#include <vector>

#include <boost/range/adaptor/transformed.hpp>

#include "bytes.hh"
#include "cql3/selection/selection.hh"
#include "data_dictionary/data_dictionary.hh"
#include "db/config.hh"
#include "db/consistency_level_type.hh"
#include "dht/i_partitioner.hh"
#include "query-request.hh"
#include "replica/database.hh"
#include "s3/internal/schema.hh"
#include "schema/schema.hh"
#include "service/client_state.hh"
#include "service/paxos/cas_request.hh"
#include "service/storage_proxy.hh"
#include "types/types.hh"

namespace s3::internal {

using namespace seastar;

schema_ptr get_object_metadata_schema(const service::storage_proxy& proxy) {
    return proxy.data_dictionary().find_schema(KEYSPACE_NAME, OBJECT_METADATA_TABLE);
}

schema_ptr get_bucket_metadata_schema(const service::storage_proxy& proxy) {
    return proxy.data_dictionary().find_schema(KEYSPACE_NAME, BUCKET_METADATA_TABLE);
}

schema_ptr get_user_metadata_schema(const service::storage_proxy& proxy) {
    return proxy.data_dictionary().find_schema(KEYSPACE_NAME, USER_METADATA_TABLE);
}

partition_key make_bucket_pk(const sstring& bucket) {
    return partition_key::from_exploded(std::vector<bytes>{to_bytes(bucket)});
}

partition_key make_user_pk(const sstring& user_id) {
    return partition_key::from_exploded(std::vector<bytes>{to_bytes(user_id)});
}

partition_key make_bucket_shard_pk(const utils::UUID& bucket_id, int32_t shard_id) {
    std::vector<bytes> raw_pk;
    raw_pk.push_back(uuid_type->decompose(bucket_id));
    raw_pk.push_back(int32_type->decompose(shard_id));
    return partition_key::from_exploded(raw_pk);
}

static int32_t bucket_shard(const seastar::sstring& key, int max_shards) {
    uint32_t hash = 0;
    const char *str = key.c_str();
    int length = key.size();
    while (length--) {
        unsigned char c = *str++;
        hash = (hash + (c << 4) + (c >> 4)) * 11;
    }
    hash = hash ^ ((hash & 0xFF) << 24);

    return hash % max_shards;
}

partition_key make_object_pk(const utils::UUID& bucket_id, const sstring& object, int32_t shard_count) {
    return make_bucket_shard_pk(bucket_id, bucket_shard(object, shard_count));
}

clustering_key make_object_ck(const sstring& object, std::optional<int64_t> version) {
    std::vector<bytes> raw_ck;
    raw_ck.push_back(to_bytes(object));
    if (version) {
        raw_ck.push_back(long_type->decompose(*version));
    }
    return clustering_key::from_exploded(raw_ck);
}

query::partition_slice make_full_partition_read_slice(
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

lw_shared_ptr<query::read_command> make_single_partition_cas_read_cmd(
        service::storage_proxy& proxy,
        const schema_ptr& schema,
        shared_ptr<cql3::selection::selection>& selection_out) {
    auto partition_slice = make_full_partition_read_slice(schema, selection_out);
    const auto max_result_size = proxy.get_max_result_size(partition_slice);
    return ::make_lw_shared<query::read_command>(
        schema->id(),
        schema->version(),
        std::move(partition_slice),
        max_result_size,
        query::tombstone_limit(proxy.get_tombstone_limit()),
        query::row_limit(1));
}

future<bool> execute_single_partition_cas(
        service::storage_proxy& proxy,
        const schema_ptr& schema,
        const partition_key& pk,
        lw_shared_ptr<query::read_command> read_cmd,
        shared_ptr<service::cas_request> cas_req) {
    dht::decorated_key dk = dht::decorate_key(*schema, pk);
    dht::partition_range_vector partition_ranges{dht::partition_range(dk)};

    const auto& cfg = proxy.local_db().get_config();
    auto now = service::storage_proxy::clock_type::now();
    auto write_timeout = now + std::chrono::milliseconds(cfg.write_request_timeout_in_ms());
    auto cas_timeout = now + std::chrono::milliseconds(cfg.cas_contention_timeout_in_ms());

    return proxy.cas(
        schema,
        std::move(cas_req),
        std::move(read_cmd),
        std::move(partition_ranges),
        service::storage_proxy::coordinator_query_options(
            write_timeout, empty_service_permit(), service::client_state::for_internal_calls()),
        db::consistency_level::LOCAL_SERIAL,
        db::consistency_level::LOCAL_QUORUM,
        write_timeout,
        cas_timeout);
}

unsigned get_cas_shard(const schema_ptr& schema, const partition_key& pk) {
    dht::decorated_key dk = dht::decorate_key(*schema, pk);
    return service::storage_proxy::cas_shard(*schema, dk.token());
}

} // namespace s3::internal
