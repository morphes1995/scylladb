#include "s3/bucket_cache.hh"

#include <chrono>
#include <utility>

#include <seastar/core/coroutine.hh>
#include <seastar/core/smp.hh>

#include "db/config.hh"
#include "log.hh"
#include "replica/database.hh"
#include "service/storage_proxy.hh"

namespace s3 {

using namespace seastar;

static logging::logger cache_logger("s3_bucket_cache");

utils::loading_cache_config bucket_cache::make_config(const db::config& cfg) noexcept {
    return utils::loading_cache_config{
        .max_size = cfg.s3_bucket_cache_max_entries(),
        .expiry = std::chrono::milliseconds(cfg.s3_bucket_cache_expiry_in_ms()),
        .refresh = std::chrono::milliseconds(cfg.s3_bucket_cache_refresh_in_ms()),
    };
}

bucket_cache::bucket_cache(service::storage_proxy& proxy)
    : _proxy(proxy)
    , _cache(make_config(proxy.local_db().get_config()), cache_logger
     // cache load function that read bucket meta from db
    , [this] (const sstring& bucket) {
        cache_logger.debug("loading bucket[{}] metadata into cache", bucket);
        return internal::get_bucket(_proxy, bucket);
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

future<std::optional<internal::bucket_info>> bucket_cache::get(const sstring& bucket) {
    auto res = co_await _cache.get(bucket);
    if (!res) {
        // Avoid negative caching so newly created buckets become visible immediately.
        _cache.remove(bucket);
    }
    co_return res;
}

void bucket_cache::invalidate(const sstring& bucket) {
    _cache.remove(bucket);
    cache_logger.debug("invalidating bucket[{}] from cache on shard {}, cache size {}",
                       bucket, this_shard_id(), _cache.size());
}

future<> bucket_cache::invalidate_all_shards(const sstring& bucket) {
    return container().invoke_on_all([bucket] (bucket_cache& local) {
        local.invalidate(bucket);
    });
}

bool bucket_cache::update_config(utils::loading_cache_config cfg) {
    return _cache.update_config(std::move(cfg));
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
