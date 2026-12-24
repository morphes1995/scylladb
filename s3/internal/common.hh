#pragma once

#include <cstdint>
#include <optional>

#include <seastar/core/future.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/core/sharded.hh>
#include <seastar/core/smp.hh>
#include <seastar/core/sstring.hh>

#include "keys.hh"
#include "schema/schema_fwd.hh"
#include "service/storage_proxy.hh"
#include "utils/UUID.hh"

namespace cql3::selection {
class selection;
}

namespace query {
class partition_slice;
class read_command;
}

namespace service {
class cas_request;
}

namespace s3::internal {

schema_ptr get_object_metadata_schema(const service::storage_proxy& proxy);
schema_ptr get_bucket_metadata_schema(const service::storage_proxy& proxy);
schema_ptr get_user_metadata_schema(const service::storage_proxy& proxy);

partition_key make_bucket_pk(const seastar::sstring& bucket);
partition_key make_user_pk(const seastar::sstring& user_id);
partition_key make_bucket_shard_pk(const utils::UUID& bucket_id, int32_t shard_id);
partition_key make_object_pk(const utils::UUID& bucket_id, const seastar::sstring& object, int32_t shard_count);
clustering_key make_object_ck(const seastar::sstring& object, std::optional<int64_t> version = std::nullopt);

query::partition_slice make_full_partition_read_slice(
        const schema_ptr& schema,
        seastar::shared_ptr<cql3::selection::selection>& selection_out);

seastar::lw_shared_ptr<query::read_command> make_single_partition_cas_read_cmd(
        service::storage_proxy& proxy,
        const schema_ptr& schema,
        seastar::shared_ptr<cql3::selection::selection>& selection_out);

seastar::future<bool> execute_single_partition_cas(
        service::storage_proxy& proxy,
        const schema_ptr& schema,
        const partition_key& pk,
        seastar::lw_shared_ptr<query::read_command> read_cmd,
        seastar::shared_ptr<service::cas_request> cas_req);

unsigned get_cas_shard(const schema_ptr& schema, const partition_key& pk);

template <typename Fn>
auto invoke_on_cas_shard(
        service::storage_proxy& proxy,
        const schema_ptr& schema,
        const partition_key& pk,
        std::optional<seastar::smp_service_group> ssg,
        Fn&& fn) {
    const unsigned target_shard = get_cas_shard(schema, pk);
    if (target_shard == seastar::this_shard_id()) {
        return fn(proxy);
    }
    if (ssg) {
        // ssg provide per-pair cross-shard concurrency limiting and isolation
        // when forwarding LWT cas() requests from the HTTP connection's shard to the bucket's owning shard
        return proxy.container().invoke_on(target_shard, *ssg, std::forward<Fn>(fn));
    }
    return proxy.container().invoke_on(target_shard, std::forward<Fn>(fn));
}

} // namespace s3::internal
