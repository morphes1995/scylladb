/*
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

#pragma once

#include <array>
#include <cstdint>
#include <functional>

#include <seastar/core/future.hh>
#include <seastar/core/lowres_clock.hh>
#include <seastar/core/sstring.hh>

#include "s3/internal/user.hh"
#include "s3/cache/metadata_cache.hh"

namespace s3 {

struct user_cache_traits {
    using value_ptr = internal::user_info_ptr;
    static constexpr const char* name = "user";

    static logging::logger& logger();
    static utils::loading_cache_config make_config(const db::config& cfg) noexcept;
    static std::array<utils::observer<uint32_t>, 3> observe_config(
            const db::config& cfg,
            std::function<void(uint32_t)>& cb);
    static seastar::future<value_ptr> load(
            service::storage_proxy& proxy,
            const seastar::sstring& user_id);
    static seastar::future<> drain(
            op_tracker& tracker,
            const seastar::sstring& user_id,
            seastar::lowres_clock::time_point deadline);
    static seastar::future<> send_peer_invalidate(
            netw::messaging_service& ms,
            netw::msg_addr addr,
            const seastar::sstring& user_id,
            uint64_t drain_timeout_ms,
            seastar::lowres_clock::duration rpc_timeout);
};

// Per-shard cache for s3.user_metadata lookups using utils::loading_cache.
// Uses background periodic refresh (`loading_cache_reload_enabled::yes`) for hot users
// and explicit invalidation on user creation/update/deletion.
// Missing users are never negatively cached beyond a single concurrent miss flight.
class user_cache : public metadata_cache<user_cache, user_cache_traits> {
public:
    using metadata_cache<user_cache, user_cache_traits>::metadata_cache;
};

} // namespace s3
