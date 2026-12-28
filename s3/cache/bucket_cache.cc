#include "s3/cache/bucket_cache.hh"

#include <chrono>
#include <utility>

#include <seastar/core/coroutine.hh>

#include "db/config.hh"
#include "log.hh"
#include "message/messaging_service.hh"
#include "s3/op_tracker.hh"

namespace s3 {

using namespace seastar;

logging::logger& bucket_cache_traits::logger() {
    static logging::logger cache_logger("s3_bucket_cache");
    return cache_logger;
}

utils::loading_cache_config bucket_cache_traits::make_config(const db::config& cfg) noexcept {
    return utils::loading_cache_config{
        .max_size = cfg.s3_bucket_cache_max_entries(),
        .expiry = std::chrono::milliseconds(cfg.s3_bucket_cache_expiry_in_ms()),
        .refresh = std::chrono::milliseconds(cfg.s3_bucket_cache_refresh_in_ms()),
    };
}

std::array<utils::observer<uint32_t>, 3> bucket_cache_traits::observe_config(
        const db::config& cfg,
        std::function<void(uint32_t)>& cb) {
    return {
        cfg.s3_bucket_cache_expiry_in_ms.observe(cb),
        cfg.s3_bucket_cache_refresh_in_ms.observe(cb),
        cfg.s3_bucket_cache_max_entries.observe(cb),
    };
}

future<bucket_cache_traits::value_ptr> bucket_cache_traits::load(
        service::storage_proxy& proxy,
        const sstring& bucket) {
    auto info = co_await internal::get_bucket(proxy, bucket);
    if (!info) {
        co_return nullptr;
    }
    co_return make_lw_shared<const internal::bucket_info>(std::move(*info));
}

future<> bucket_cache_traits::drain(
        op_tracker& tracker,
        const sstring& bucket,
        lowres_clock::time_point deadline) {
    return tracker.drain_bucket(bucket, deadline);
}

future<> bucket_cache_traits::send_peer_invalidate(
        netw::messaging_service& ms,
        netw::msg_addr addr,
        const sstring& bucket,
        uint64_t drain_timeout_ms,
        lowres_clock::duration rpc_timeout) {
    return ms.send_s3_bucket_cache_invalidate(addr, bucket, drain_timeout_ms, rpc_timeout);
}

} // namespace s3
