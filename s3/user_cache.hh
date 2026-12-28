/*
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <optional>
#include <vector>

#include <seastar/core/future.hh>
#include <seastar/core/lowres_clock.hh>
#include <seastar/core/sharded.hh>
#include <seastar/core/sstring.hh>

#include "gms/inet_address.hh"
#include "s3/internal/user.hh"
#include "utils/loading_cache.hh"
#include "utils/observable.hh"
#include "utils/serialized_action.hh"

namespace db {
class config;
}

namespace gms {
class gossiper;
}

namespace netw {
class messaging_service;
}

namespace service {
class storage_proxy;
}

namespace s3 {

class op_tracker;

// Per-shard cache for s3.user_metadata lookups using utils::loading_cache.
// Uses background periodic refresh (`loading_cache_reload_enabled::yes`) for hot users
// and explicit invalidation on user creation/update/deletion.
// Missing users are never negatively cached beyond a single concurrent miss flight.
class user_cache : public seastar::peering_sharded_service<user_cache> {
public:
    static constexpr std::chrono::milliseconds default_drain_timeout = std::chrono::seconds(30);

    using cache_type = utils::loading_cache<
            seastar::sstring,
            internal::user_info_ptr,
            1,
            utils::loading_cache_reload_enabled::yes>;

private:
    service::storage_proxy& _proxy;
    op_tracker& _op_tracker;
    gms::gossiper& _gossiper;
    netw::messaging_service& _ms;
    bool _caching_enabled = true;
    cache_type _cache;

    std::function<void(uint32_t)> _cfg_cb;
    serialized_action _config_action;
    utils::observer<uint32_t> _expiry_observer;
    utils::observer<uint32_t> _refresh_observer;
    utils::observer<uint32_t> _max_entries_observer;

    void update_config_from_db();
    seastar::future<internal::user_info_ptr> load_uncached(seastar::sstring user_id);
    seastar::future<internal::user_info_ptr> load_and_cache(seastar::sstring user_id);
    std::vector<gms::inet_address> live_peers() const;
    seastar::future<> send_peer_invalidate(
            gms::inet_address ep,
            seastar::sstring user_id,
            uint64_t drain_timeout_ms,
            seastar::lowres_clock::duration rpc_timeout);

public:
    user_cache(
            service::storage_proxy& proxy,
            op_tracker& op_tracker,
            gms::gossiper& gossiper,
            netw::messaging_service& ms);

    static utils::loading_cache_config make_config(const db::config& cfg) noexcept;

    // Synchronous fast-path lookup for a cached user entry (no copy, no coroutine allocation).
    // Returns nullptr on cache miss or when caching is disabled.
    internal::user_info_ptr try_get_cached(const seastar::sstring& user_id) noexcept;

    // Looks up user metadata (synchronously on hit; loading at LOCAL_QUORUM on miss).
    // Bypasses utils::loading_cache when caching is disabled (expiry == 0).
    // Returns nullptr when the user does not exist, without retaining negative cache entries.
    seastar::future<internal::user_info_ptr> get(const seastar::sstring& user_id);

    // Invalidates `user_id` on the current shard immediately (including aborting any in-flight load's cache fill).
    void invalidate(const seastar::sstring& user_id);

    // Invalidates `user_id` across all CPU shards on this node.
    // When `drain_deadline` is provided, also drains in-flight user writes on each shard until `drain_deadline`.
    seastar::future<> invalidate_all_shards(
            const seastar::sstring& user_id,
            std::optional<seastar::lowres_clock::time_point> drain_deadline = std::nullopt);

    // Invalidates `user_id` across all shards on this node and all live peers.
    // When `drain_timeout` is std::nullopt, performs best-effort cache invalidation (logs peer failures).
    // When `drain_timeout` is provided, atomically invalidates and drains in-flight user writes across
    // all nodes and propagates any local or peer failure/timeout so callers fail safe.
    seastar::future<> invalidate_cluster(
            const seastar::sstring& user_id,
            std::optional<std::chrono::milliseconds> drain_timeout = std::nullopt);

    bool update_config(utils::loading_cache_config cfg);
    // Drops all cached entries on the shard and invalidates any in-flight loads.
    void reset() noexcept;
    size_t size() const { return _cache.size(); }

    seastar::future<> stop();
};

} // namespace s3
