#pragma once

#include <cstdint>
#include <optional>
#include <vector>

#include <seastar/core/future.hh>
#include <seastar/core/smp.hh>
#include <seastar/core/sstring.hh>

#include "s3/utils.hh"
#include "utils/UUID.hh"

namespace service {
class storage_proxy;
}

namespace s3::internal {

enum class bucket_status : int16_t {
    active = 0,
    deleting = 1,
};

inline constexpr int32_t default_bucket_shards = 1024;
struct bucket_info {
    seastar::sstring name;
    utils::UUID id;
    int64_t creation_time = 0;
    seastar::sstring owner;
    seastar::sstring region;
    int32_t shard_count = default_bucket_shards;
    bucket_status status = bucket_status::active;
};

enum class create_bucket_status {
    created,
    already_owned_by_you,
    already_exists,
    unknown,
};

struct create_bucket_result {
    create_bucket_status status;
    bucket_info info;
};

// Queries bucket metadata from s3.bucket_metadata at LOCAL_QUORUM.
// Returns std::nullopt if the bucket row does not exist.
seastar::future<std::optional<bucket_info>> get_bucket(
    service::storage_proxy& proxy,
    const seastar::sstring& bucket);

// Lists all active buckets from s3.bucket_metadata sorted lexicographically by name.
seastar::future<std::vector<bucket_info>> list_buckets(service::storage_proxy& proxy);

// Atomically creates a bucket using LWT (storage_proxy::cas) if it does not already exist.
// Automatically forwards to the owning shard required by storage_proxy::cas().
seastar::future<create_bucket_result> create_bucket(
    service::storage_proxy& proxy,
    const seastar::sstring& bucket,
    const seastar::sstring& owner,
    const seastar::sstring& region,
    int32_t shard_count,
    std::optional<seastar::smp_service_group> ssg = std::nullopt);

} // namespace s3::internal
