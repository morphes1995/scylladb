/*
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

#pragma once

#include <cstdint>
#include <optional>
#include <string_view>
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

enum class user_role : int16_t {
    regular = 0,
    admin = 1,
};

enum class user_status : int16_t {
    active = 0,
    suspended = 1,
    deleting = 2,
};

inline constexpr int32_t default_user_max_buckets = 100;

struct user_info {
    seastar::sstring user_id;
    utils::UUID id;
    seastar::sstring display_name;
    seastar::sstring secret_key;
    seastar::sstring email;
    user_role role = user_role::regular;
    user_status status = user_status::active;
    int32_t max_buckets = default_user_max_buckets;
    int64_t creation_time = 0;
    int64_t update_time = 0;
};

using user_info_ptr = seastar::lw_shared_ptr<const user_info>;

struct create_user_params {
    seastar::sstring user_id;
    seastar::sstring secret_key;
    seastar::sstring display_name;
    seastar::sstring email;
    user_role role = user_role::regular;
    int32_t max_buckets = default_user_max_buckets;
};

enum class create_user_status {
    created,
    already_exists,
    unknown,
};

struct create_user_result {
    create_user_status status = create_user_status::unknown;
    user_info info;
};

const char* user_role_to_string(user_role role) noexcept;
std::optional<user_role> parse_user_role(std::string_view role) noexcept;
const char* user_status_to_string(user_status status) noexcept;

// Queries user metadata from s3.user_metadata at LOCAL_QUORUM.
// Returns std::nullopt if the user row does not exist.
seastar::future<std::optional<user_info>> get_user(
        service::storage_proxy& proxy,
        const seastar::sstring& user_id);

// Lists all user IDs from s3.user_metadata sorted lexicographically.
seastar::future<std::vector<seastar::sstring>> list_users(service::storage_proxy& proxy);

// Atomically creates a user using LWT (storage_proxy::cas) if it does not already exist.
// Automatically forwards to the owning shard required by storage_proxy::cas().
seastar::future<create_user_result> create_user(
        service::storage_proxy& proxy,
        const create_user_params& params,
        std::optional<seastar::smp_service_group> ssg = std::nullopt);

enum class mark_user_deleting_status {
    ok,
    not_found,
    already_deleting,
};

struct mark_user_deleting_result {
    mark_user_deleting_status status = mark_user_deleting_status::not_found;
    std::optional<user_info> old_user_info;
};

// Atomically transitions a user from `active` or `suspended` to `deleting` using LWT.
// Automatically forwards to the owning shard required by storage_proxy::cas().
seastar::future<mark_user_deleting_result> mark_user_deleting(
        service::storage_proxy& proxy,
        const seastar::sstring& user_id,
        std::optional<seastar::smp_service_group> ssg = std::nullopt);

// Atomically finalizes a user currently in `deleting` state using LWT,
// guarded by `user_uuid` and `status == deleting`.
// When `is_delete` is true, deletes the user row from s3.user_metadata;
// when `is_delete` is false, restores status back to `restore_status`.
seastar::future<bool> finalize_delete_user(
        service::storage_proxy& proxy,
        const seastar::sstring& user_id,
        const utils::UUID& user_uuid,
        bool is_delete,
        user_status restore_status,
        std::optional<seastar::smp_service_group> ssg = std::nullopt);

} // namespace s3::internal
