#pragma once

#include <array>
#include <cstdint>
#include <functional>

#include <seastar/core/future.hh>
#include <seastar/core/lowres_clock.hh>
#include <seastar/core/sstring.hh>

#include "s3/internal/bucket.hh"
#include "s3/cache/metadata_cache.hh"

namespace s3 {

struct bucket_cache_traits {
    using value_ptr = internal::bucket_info_ptr;
    static constexpr const char* name = "bucket";

    static logging::logger& logger();
    static utils::loading_cache_config make_config(const db::config& cfg) noexcept;
    static std::array<utils::observer<uint32_t>, 3> observe_config(
            const db::config& cfg,
            std::function<void(uint32_t)>& cb);
    static seastar::future<value_ptr> load(
            service::storage_proxy& proxy,
            const seastar::sstring& bucket);
    static seastar::future<> drain(
            op_tracker& tracker,
            const seastar::sstring& bucket,
            seastar::lowres_clock::time_point deadline);
    static seastar::future<> send_peer_invalidate(
            netw::messaging_service& ms,
            netw::msg_addr addr,
            const seastar::sstring& bucket,
            uint64_t drain_timeout_ms,
            seastar::lowres_clock::duration rpc_timeout);
};

// Per-shard cache for s3.bucket_metadata lookups using utils::loading_cache.
// Uses background periodic refresh (`loading_cache_reload_enabled::yes`) for hot buckets
// and explicit invalidation on bucket creation/update/deletion.
// Missing buckets are never negatively cached beyond a single concurrent miss flight.
class bucket_cache : public metadata_cache<bucket_cache, bucket_cache_traits> {
public:
    using metadata_cache<bucket_cache, bucket_cache_traits>::metadata_cache;
};

} // namespace s3
