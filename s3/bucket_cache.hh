#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <optional>

#include <seastar/core/future.hh>
#include <seastar/core/sharded.hh>
#include <seastar/core/sstring.hh>

#include "s3/internal/bucket.hh"
#include "utils/loading_cache.hh"
#include "utils/observable.hh"
#include "utils/serialized_action.hh"

namespace db {
class config;
}

namespace service {
class storage_proxy;
}

namespace s3 {

// Per-shard cache for s3.bucket_metadata lookups using utils::loading_cache.
// Uses background periodic refresh (`loading_cache_reload_enabled::yes`) for hot buckets
// and explicit invalidation on bucket creation/update/deletion.
// Missing buckets are never negatively cached beyond a single concurrent miss flight.
class bucket_cache : public seastar::peering_sharded_service<bucket_cache> {
public:
    using cache_type = utils::loading_cache<
            seastar::sstring,
            std::optional<internal::bucket_info>,
            1,
            utils::loading_cache_reload_enabled::yes>;

private:
    service::storage_proxy& _proxy;
    cache_type _cache;

    std::function<void(uint32_t)> _cfg_cb;
    serialized_action _config_action;
    utils::observer<uint32_t> _expiry_observer;
    utils::observer<uint32_t> _refresh_observer;
    utils::observer<uint32_t> _max_entries_observer;

    void update_config_from_db();

public:
    explicit bucket_cache(service::storage_proxy& proxy);

    static utils::loading_cache_config make_config(const db::config& cfg) noexcept;

    // Looks up bucket metadata from the shard-local cache (loading at LOCAL_QUORUM on miss).
    // Returns std::nullopt when the bucket does not exist, without retaining negative cache entries.
    seastar::future<std::optional<internal::bucket_info>> get(const seastar::sstring& bucket);

    // Invalidates `bucket` on the current shard immediately (including aborting any in-flight load's cache fill).
    void invalidate(const seastar::sstring& bucket);

    // Invalidates `bucket` across all CPU shards on this node.
    // todo: broadcast invalidation RPC to peer nodes via messaging_service for multi-node clusters.
    seastar::future<> invalidate_all_shards(const seastar::sstring& bucket);

    bool update_config(utils::loading_cache_config cfg);
    // Drops all cached entries on the shard and invalidates any in-flight loads
    void reset() noexcept;
    size_t size() const { return _cache.size(); }

    seastar::future<> stop();
};

} // namespace s3
