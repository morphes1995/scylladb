#include "s3/bucket_cache.hh"

#include <chrono>
#include <utility>

#include <seastar/core/coroutine.hh>
#include <seastar/core/loop.hh>
#include <seastar/core/smp.hh>
#include <seastar/core/when_all.hh>

#include "db/config.hh"
#include "gms/gossiper.hh"
#include "log.hh"
#include "message/messaging_service.hh"
#include "replica/database.hh"
#include "s3/op_tracker.hh"
#include "service/storage_proxy.hh"

namespace s3 {

using namespace seastar;

static logging::logger cache_logger("s3_bucket_cache");

static constexpr auto cluster_invalidate_rpc_timeout = std::chrono::seconds(5);
static constexpr auto cluster_drain_rpc_timeout = std::chrono::seconds(5);

utils::loading_cache_config bucket_cache::make_config(const db::config& cfg) noexcept {
    return utils::loading_cache_config{
        .max_size = cfg.s3_bucket_cache_max_entries(),
        .expiry = std::chrono::milliseconds(cfg.s3_bucket_cache_expiry_in_ms()),
        .refresh = std::chrono::milliseconds(cfg.s3_bucket_cache_refresh_in_ms()),
    };
}

bucket_cache::bucket_cache(
        service::storage_proxy& proxy,
        op_tracker& op_tracker,
        gms::gossiper& gossiper,
        netw::messaging_service& ms)
    : _proxy(proxy)
    , _op_tracker(op_tracker)
    , _gossiper(gossiper)
    , _ms(ms)
    , _caching_enabled(proxy.local_db().get_config().s3_bucket_cache_expiry_in_ms() != 0)
    , _cache(make_config(proxy.local_db().get_config()), cache_logger
     // cache load function that read bucket meta from db
    , [this] (const sstring& bucket) -> future<internal::bucket_info_ptr> {
        cache_logger.debug("loading bucket[{}] metadata into cache", bucket);
        auto info = co_await internal::get_bucket(_proxy, bucket);
        if (!info) {
            co_return nullptr;
        }
        co_return make_lw_shared<const internal::bucket_info>(std::move(*info));
    })
    // when max entries, expiry/refresh time change observed, call _config_action to hot update cache config
    , _cfg_cb([this] (uint32_t) { (void)_config_action.trigger_later(); })
    , _config_action([this] {
        update_config_from_db();
        return make_ready_future<>();
    })
    , _expiry_observer(proxy.local_db().get_config().s3_bucket_cache_expiry_in_ms.observe(_cfg_cb))
    , _refresh_observer(proxy.local_db().get_config().s3_bucket_cache_refresh_in_ms.observe(_cfg_cb))
    , _max_entries_observer(proxy.local_db().get_config().s3_bucket_cache_max_entries.observe(_cfg_cb))
    {}

void bucket_cache::update_config_from_db() {
    auto cfg = make_config(_proxy.local_db().get_config());
    if (!update_config(std::move(cfg))) {
        cache_logger.error("Failed to apply s3 bucket cache config update; keeping previous settings");
    }
}

internal::bucket_info_ptr bucket_cache::try_get_cached(const sstring& bucket) noexcept {
    if (!_caching_enabled) {
        return nullptr;
    }
    if (auto vp = _cache.find(bucket)) {
        return *vp;
    }
    return nullptr;
}

future<internal::bucket_info_ptr> bucket_cache::load_and_cache(sstring bucket) {
    auto res = co_await _cache.get(bucket);
    if (!res) {
        // Avoid negative caching so newly created buckets become visible immediately.
        _cache.remove(bucket);
    }
    co_return res;
}

future<internal::bucket_info_ptr> bucket_cache::get(const sstring& bucket) {
    if (auto cached = try_get_cached(bucket)) {
        return make_ready_future<internal::bucket_info_ptr>(std::move(cached));
    }
    return load_and_cache(bucket);
}

void bucket_cache::invalidate(const sstring& bucket) {
    _cache.remove(bucket);
    cache_logger.debug("invalidating bucket[{}] from cache on shard {}, cache size {}",
                       bucket, this_shard_id(), _cache.size());
}

future<> bucket_cache::invalidate_all_shards(
        const sstring& bucket,
        std::optional<lowres_clock::time_point> drain_deadline) {
    return container().invoke_on_all([bucket, drain_deadline] (bucket_cache& local) -> future<> {
        // Evict synchronously before yielding into drain so no subsequent miss can reload pre-deleting state
        // while drain_bucket is not yet armed on this shard.
        local.invalidate(bucket);
        if (drain_deadline) {
            return local._op_tracker.drain_bucket(bucket, *drain_deadline);
        }
        return make_ready_future<>();
    });
}

std::vector<gms::inet_address> bucket_cache::live_peers() const {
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

future<> bucket_cache::send_peer_invalidate(
        gms::inet_address ep,
        sstring bucket,
        uint64_t drain_timeout_ms,
        lowres_clock::duration rpc_timeout) {
    try {
        co_await _ms.send_s3_bucket_cache_invalidate(
                netw::msg_addr{ep, 0} /* server side shard 0 receive the msg */,
                bucket, drain_timeout_ms, rpc_timeout);
    } catch (...) {
        if (drain_timeout_ms > 0) {
            cache_logger.error("failed to invalidate and drain bucket[{}] on peer {}: {}",
                    bucket, ep, std::current_exception());
            throw;
        }
        cache_logger.warn("failed to invalidate bucket[{}] cache on peer {}: {}",
                bucket, ep, std::current_exception());
    }
}

future<> bucket_cache::invalidate_cluster(
        const sstring& bucket,
        std::optional<std::chrono::milliseconds> drain_timeout) {
    uint64_t timeout_ms = 0;
    lowres_clock::duration rpc_timeout = cluster_invalidate_rpc_timeout;
    std::optional<lowres_clock::time_point> deadline;

    if (drain_timeout) {
        auto effective = *drain_timeout;
        if (effective <= std::chrono::milliseconds::zero()) {
            cache_logger.warn("non-positive drain_timeout ({}ms) for bucket[{}]; using default {}ms",
                    effective.count(), bucket, default_drain_timeout.count());
            effective = default_drain_timeout;
        }
        timeout_ms = static_cast<uint64_t>(effective.count());
        rpc_timeout = std::chrono::duration_cast<lowres_clock::duration>(
                effective + cluster_drain_rpc_timeout);
        deadline = lowres_clock::now() + std::chrono::duration_cast<lowres_clock::duration>(effective);
    }

    auto peers = live_peers();
    auto local_f = invalidate_all_shards(bucket, deadline);
    if (peers.empty()) {
        co_await std::move(local_f);
        co_return;
    }

    auto remote_f = seastar::parallel_for_each(peers, [this, bucket, timeout_ms, rpc_timeout] (gms::inet_address ep) {
        return send_peer_invalidate(ep, bucket, timeout_ms, rpc_timeout);
    });
    co_await when_all_succeed(std::move(local_f), std::move(remote_f));
}

bool bucket_cache::update_config(utils::loading_cache_config cfg) {
    const bool enabled = cfg.expiry != lowres_clock::duration(0);
    if (!_cache.update_config(std::move(cfg))) {
        return false;
    }
    _caching_enabled = enabled;
    return true;
}

void bucket_cache::reset() noexcept {
    _cache.reset();
}

future<> bucket_cache::stop() {
    _expiry_observer.disconnect();
    _refresh_observer.disconnect();
    _max_entries_observer.disconnect();
    return _config_action.join().then([this] {
        return _cache.stop();
    });
}

} // namespace s3
