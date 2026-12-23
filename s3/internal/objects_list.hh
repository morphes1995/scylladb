#pragma once

#include <cstdint>
#include <optional>
#include <vector>

#include <seastar/core/future.hh>
#include <seastar/core/sstring.hh>

#include "s3/internal/bucket.hh"

namespace service {
class storage_proxy;
}

namespace s3::internal {

struct list_entry {
    seastar::sstring key;
    int64_t last_modified = 0;
    int32_t size = 0;
    seastar::sstring etag;
    bool is_common_prefix = false;

    bool operator<(const list_entry& other) const noexcept {
        // An object name and a CommonPrefix can never share the same `key`,
        // so comparing `key` alone defines a strict weak ordering and deduplicates equal CommonPrefixes in std::set.
        return key < other.key;
    }
};

struct list_objects_query {
    seastar::sstring bucket;
    utils::UUID bucket_id;
    int32_t shard_count;
    seastar::sstring prefix;
    seastar::sstring delimiter;
    seastar::sstring lower_key;
    bool lower_inclusive = true;
    std::optional<seastar::sstring> prefix_upper;
    uint32_t max_keys = 1000;
};

struct list_objects_result {
    std::vector<list_entry> entries;
    bool is_truncated = false;
};

// Lists objects (and rolled-up CommonPrefixes when `delimiter` is set) across all
// 1024 bucket shards using a multishard fan-out and host-side K-way merge.
// Throws `data_dictionary::no_such_column_family` if the object metadata schema is missing.
seastar::future<list_objects_result> list_objects(
        service::storage_proxy& proxy,
        const list_objects_query& query);

// Checks whether a bucket has no live object rows across all bucket shards at LOCAL_QUORUM.
// Short-circuits per CPU shard as soon as any live object row is found.
seastar::future<bool> is_bucket_empty(
        service::storage_proxy& proxy,
        const utils::UUID& bucket_id,
        int32_t shard_count);

} // namespace s3::internal
