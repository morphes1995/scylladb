#pragma once

#include <cstdint>
#include <optional>

#include <seastar/core/sstring.hh>

#include "keys.hh"
#include "schema/schema_fwd.hh"

namespace service {
class storage_proxy;
}

namespace s3::internal {

schema_ptr get_object_metadata_schema(const service::storage_proxy& proxy);

partition_key make_bucket_shard_pk(const seastar::sstring& bucket, int32_t shard_id);
partition_key make_object_pk(const seastar::sstring& bucket, const seastar::sstring& object);
clustering_key make_object_ck(const seastar::sstring& object, std::optional<int64_t> version = std::nullopt);

} // namespace s3::internal
