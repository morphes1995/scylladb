#pragma once

#include <cstdint>
#include <optional>
#include <vector>

#include <seastar/core/future.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/core/smp.hh>
#include <seastar/core/sstring.hh>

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

using bucket_info_ptr = seastar::lw_shared_ptr<const bucket_info>;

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

// Lists all buckets (including deleting buckets) from s3.bucket_metadata sorted lexicographically by name.
seastar::future<std::vector<bucket_info>> list_buckets(service::storage_proxy& proxy);

// Returns true if `owner` owns at least one bucket row (active or deleting) in s3.bucket_metadata.
// Stops paging as soon as a match is found. todo secondary index to speed up
seastar::future<bool> has_buckets_for_owner(
    service::storage_proxy& proxy,
    const seastar::sstring& owner);

// Atomically creates a bucket using LWT (storage_proxy::cas) if it does not already exist.
// Automatically forwards to the owning shard required by storage_proxy::cas().
seastar::future<create_bucket_result> create_bucket(
    service::storage_proxy& proxy,
    const seastar::sstring& bucket,
    const seastar::sstring& owner,
    const seastar::sstring& region,
    int32_t shard_count,
    std::optional<seastar::smp_service_group> ssg = std::nullopt);

enum class mark_bucket_deleting_status {
    ok,
    not_found,
    access_denied,
};

struct mark_bucket_deleting_result {
    mark_bucket_deleting_status status;
    std::optional<bucket_info> old_bucket_info;
};

// Atomically transitions a bucket from `active` to `deleting` using LWT if it exists,
// is currently `active`, and is owned by `owner`.
seastar::future<mark_bucket_deleting_result> mark_bucket_deleting(
    service::storage_proxy& proxy,
    const seastar::sstring& bucket,
    const seastar::sstring& owner,
    std::optional<seastar::smp_service_group> ssg = std::nullopt);

// Atomically finalizes a bucket currently in `deleting` state using LWT,
// guarded by `bucket_id` and `status == deleting`.
// When `is_delete` is true, deletes the bucket row from s3.bucket_metadata;
// when `is_delete` is false, restores status back to `active`.
seastar::future<bool> finalize_delete_bucket(
    service::storage_proxy& proxy,
    const seastar::sstring& bucket,
    const utils::UUID& bucket_id,
    bool is_delete,
    std::optional<seastar::smp_service_group> ssg = std::nullopt);

} // namespace s3::internal
