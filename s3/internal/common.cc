#include "s3/internal/common.hh"

#include <vector>

#include "bytes.hh"
#include "data_dictionary/data_dictionary.hh"
#include "s3/internal/schema.hh"
#include "s3/utils.hh"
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

partition_key make_bucket_pk(const sstring& bucket) {
    return partition_key::from_exploded(std::vector<bytes>{to_bytes(bucket)});
}

partition_key make_bucket_shard_pk(const utils::UUID& bucket_id, int32_t shard_id) {
    std::vector<bytes> raw_pk;
    raw_pk.push_back(uuid_type->decompose(bucket_id));
    raw_pk.push_back(int32_type->decompose(shard_id));
    return partition_key::from_exploded(raw_pk);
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

} // namespace s3::internal
