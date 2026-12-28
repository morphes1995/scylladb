/*
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

#pragma once

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <optional>
#include <utility>
#include <vector>

#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/core/loop.hh>
#include <seastar/core/lowres_clock.hh>
#include <seastar/core/sharded.hh>
#include <seastar/core/smp.hh>
#include <seastar/core/sstring.hh>
#include <seastar/core/when_all.hh>

#include "db/config.hh"
#include "gms/gossiper.hh"
#include "gms/inet_address.hh"
#include "log.hh"
#include "message/messaging_service.hh"
#include "replica/database.hh"
#include "s3/op_tracker.hh"
#include "service/storage_proxy.hh"
#include "utils/loading_cache.hh"
#include "utils/observable.hh"
#include "utils/serialized_action.hh"

namespace s3 {

// Per-shard CRTP metadata cache built on utils::loading_cache.
// Uses background periodic refresh (`loading_cache_reload_enabled::yes`) for hot entries
// and explicit invalidation on creation/update/deletion.
// Missing entries are never negatively cached beyond a single concurrent miss flight.

// Derived concrete cache class (user or bucket)
// Traits bundles the static hooks that change per cache type
template <typename Derived, typename Traits>
class metadata_cache : public seastar::peering_sharded_service<Derived> {
public:
    static constexpr std::chrono::milliseconds default_drain_timeout = std::chrono::seconds(30);

    using value_ptr = typename Traits::value_ptr;
    using cache_type = utils::loading_cache<
            seastar::sstring,
            value_ptr,
            1,
            utils::loading_cache_reload_enabled::yes>;

private:
    static constexpr auto cluster_invalidate_rpc_timeout = std::chrono::seconds(5);
    static constexpr auto cluster_drain_rpc_timeout = std::chrono::seconds(5);

    service::storage_proxy& _proxy;
    op_tracker& _op_tracker;
    gms::gossiper& _gossiper;
    netw::messaging_service& _ms;
    bool _caching_enabled = true;
    cache_type _cache;

    std::function<void(uint32_t)> _cfg_cb;
    serialized_action _config_action;
    std::array<utils::observer<uint32_t>, 3> _cfg_observers;

    void update_config_from_db() {
        auto cfg = make_config(_proxy.local_db().get_config());
        if (!update_config(std::move(cfg))) {
            Traits::logger().error("Failed to apply s3 {} cache config update; keeping previous settings",
                    Traits::name);
        }
    }

    seastar::future<value_ptr> load_uncached(seastar::sstring key) {
        co_return co_await Traits::load(_proxy, key);
    }

    seastar::future<value_ptr> load_and_cache(seastar::sstring key) {
        auto res = co_await _cache.get(key);
        if (!res) {
            // Avoid negative caching so newly created entries become visible immediately.
            _cache.remove(key);
        }
        co_return res;
    }

    std::vector<gms::inet_address> live_peers() const {
        const auto self = _gossiper.get_broadcast_address();
        auto members = _gossiper.get_live_members();
        std::vector<gms::inet_address> peers;
        peers.reserve(members.size());
        for (const auto& ep : members) {
            if (ep != self) {
                peers.push_back(ep);
            }
        }
        return peers;
    }

    seastar::future<> send_peer_invalidate(
            gms::inet_address ep,
            seastar::sstring key,
            uint64_t drain_timeout_ms,
            seastar::lowres_clock::duration rpc_timeout) {
        try {
            co_await Traits::send_peer_invalidate(
                    _ms,
                    netw::msg_addr{ep, 0} /* server side shard 0 receives the msg */,
                    key, drain_timeout_ms, rpc_timeout);
        } catch (...) {
            if (drain_timeout_ms > 0) {
                Traits::logger().error("failed to invalidate and drain {}[{}] on peer {}: {}",
                        Traits::name, key, ep, std::current_exception());
                throw;
            }
            Traits::logger().warn("failed to invalidate {}[{}] cache on peer {}: {}",
                    Traits::name, key, ep, std::current_exception());
        }
    }

public:
    metadata_cache(
            service::storage_proxy& proxy,
            op_tracker& op_tracker,
            gms::gossiper& gossiper,
            netw::messaging_service& ms)
        : _proxy(proxy)
        , _op_tracker(op_tracker)
        , _gossiper(gossiper)
        , _ms(ms)
        , _caching_enabled(make_config(proxy.local_db().get_config()).expiry != seastar::lowres_clock::duration(0))
        , _cache(make_config(proxy.local_db().get_config()), Traits::logger()
         // cache load function that reads metadata from db
        , [this] (const seastar::sstring& key) -> seastar::future<value_ptr> {
            Traits::logger().debug("loading {}[{}] metadata into cache", Traits::name, key);
            co_return co_await Traits::load(_proxy, key);
        })
        // when max entries, expiry/refresh time change observed, call _config_action to hot update cache config
        , _cfg_cb([this] (uint32_t) { (void)_config_action.trigger_later(); })
        , _config_action([this] {
            update_config_from_db();
            return seastar::make_ready_future<>();
        })
        , _cfg_observers(Traits::observe_config(proxy.local_db().get_config(), _cfg_cb))
        {}

    static utils::loading_cache_config make_config(const db::config& cfg) noexcept {
        return Traits::make_config(cfg);
    }

    // Synchronous fast-path lookup for a cached entry (no copy, no coroutine allocation).
    // Returns nullptr on cache miss or when caching is disabled.
    value_ptr try_get_cached(const seastar::sstring& key) noexcept {
        if (!_caching_enabled) {
            return nullptr;
        }
        if (auto vp = _cache.find(key)) {
            return *vp;
        }
        return nullptr;
    }

    // Looks up metadata (synchronously on hit; loading at LOCAL_QUORUM on miss).
    // Bypasses utils::loading_cache when caching is disabled (expiry == 0).
    // Returns nullptr when the entry does not exist, without retaining negative cache entries.
    seastar::future<value_ptr> get(const seastar::sstring& key) {
        if (!_caching_enabled) {
            return load_uncached(key);
        }
        if (auto cached = try_get_cached(key)) {
            return seastar::make_ready_future<value_ptr>(std::move(cached));
        }
        return load_and_cache(key);
    }

    // Invalidates `key` on the current shard immediately (including aborting any in-flight load's cache fill).
    void invalidate(const seastar::sstring& key) {
        _cache.remove(key);
        Traits::logger().debug("invalidating {}[{}] from cache on shard {}, cache size {}",
                Traits::name, key, seastar::this_shard_id(), _cache.size());
    }

    // Invalidates `key` across all CPU shards on this node.
    // When `drain_deadline` is provided, also drains in-flight ops on each shard until `drain_deadline`.
    seastar::future<> invalidate_all_shards(
            const seastar::sstring& key,
            std::optional<seastar::lowres_clock::time_point> drain_deadline = std::nullopt) {
        return this->container().invoke_on_all([key, drain_deadline] (Derived& local) -> seastar::future<> {
            // Evict synchronously before yielding into drain so no subsequent miss can reload pre-deleting state
            // while drain is not yet armed on this shard.
            local.invalidate(key);
            if (drain_deadline) {
                return Traits::drain(static_cast<metadata_cache&>(local)._op_tracker, key, *drain_deadline);
            }
            return seastar::make_ready_future<>();
        });
    }

    // Invalidates `key` across all shards on this node and all live peers.
    // When `drain_timeout` is std::nullopt, performs best-effort cache invalidation (logs peer failures).
    // When `drain_timeout` is provided, atomically invalidates and drains in-flight ops across
    // all nodes and propagates any local or peer failure/timeout so callers fail safe.
    seastar::future<> invalidate_cluster(
            const seastar::sstring& key,
            std::optional<std::chrono::milliseconds> drain_timeout = std::nullopt) {
        uint64_t timeout_ms = 0;
        seastar::lowres_clock::duration rpc_timeout = cluster_invalidate_rpc_timeout;
        std::optional<seastar::lowres_clock::time_point> deadline;

        if (drain_timeout) {
            auto effective = *drain_timeout;
            if (effective <= std::chrono::milliseconds::zero()) {
                Traits::logger().warn("non-positive drain_timeout ({}ms) for {}[{}]; using default {}ms",
                        effective.count(), Traits::name, key, default_drain_timeout.count());
                effective = default_drain_timeout;
            }
            timeout_ms = static_cast<uint64_t>(effective.count());
            rpc_timeout = std::chrono::duration_cast<seastar::lowres_clock::duration>(
                    effective + cluster_drain_rpc_timeout);
            deadline = seastar::lowres_clock::now() + std::chrono::duration_cast<seastar::lowres_clock::duration>(effective);
        }

        auto peers = live_peers();
        auto local_f = invalidate_all_shards(key, deadline);
        if (peers.empty()) {
            co_await std::move(local_f);
            co_return;
        }

        auto remote_f = seastar::parallel_for_each(peers, [this, key, timeout_ms, rpc_timeout] (gms::inet_address ep) {
            return send_peer_invalidate(ep, key, timeout_ms, rpc_timeout);
        });
        co_await seastar::when_all_succeed(std::move(local_f), std::move(remote_f));
    }

    bool update_config(utils::loading_cache_config cfg) {
        const bool enabled = cfg.expiry != seastar::lowres_clock::duration(0);
        if (!_cache.update_config(std::move(cfg))) {
            return false;
        }
        _caching_enabled = enabled;
        return true;
    }

    // Drops all cached entries on the shard and invalidates any in-flight loads.
    void reset() noexcept {
        _cache.reset();
    }

    size_t size() const { return _cache.size(); }

    seastar::future<> stop() {
        for (auto& observer : _cfg_observers) {
            observer.disconnect();
        }
        return _config_action.join().then([this] {
            return _cache.stop();
        });
    }
};

} // namespace s3
