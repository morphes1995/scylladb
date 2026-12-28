/*
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

#include "s3/api_admin.hh"

#include <exception>
#include <stdexcept>
#include <utility>

#include <fmt/format.h>
#include <seastar/core/coroutine.hh>

#include "log.hh"
#include "s3/internal/bucket.hh"
#include "s3/cache/user_cache.hh"
#include "s3/util/crypto.hh"
#include "s3/util/string.hh"

namespace s3 {

using namespace seastar;

static logging::logger alogger("s3_api_admin");

op_guard api_admin::enter_op(op_kind kind) {
    op_guard guard;
    if (_op_tracker.try_enter(kind, guard) != op_enter_status::ok) {
        throw admin_error(admin_error_code::service_unavailable,
                "S3 server is shutting down.");
    }
    return guard;
}

future<internal::create_user_result> api_admin::create_user(internal::create_user_params params) {
    auto guard = enter_op(op_kind::write);

    if (!validate_user_id(params.user_id)) {
        throw admin_error(admin_error_code::bad_request,
                fmt::format("Invalid user_id '{}': must be 3-64 characters of [A-Za-z0-9._-], not 'default', and not starting with '_'.",
                        params.user_id));
    }

    if (params.secret_key.empty()) {
        params.secret_key = generate_secret_key();
    } else if (!validate_secret_key(params.secret_key)) {
        throw admin_error(admin_error_code::bad_request,
                "Invalid secret_key: must be 8-128 printable non-whitespace ASCII characters.");
    }

    if (params.display_name.empty()) {
        params.display_name = params.user_id;
    }

    if (params.role != internal::user_role::regular
        && params.role != internal::user_role::admin) {
        throw admin_error(admin_error_code::bad_request, "Invalid role.");
    }

    if (params.max_buckets < -1) {
        throw admin_error(admin_error_code::bad_request,
                fmt::format("Invalid max_buckets {}: must be >= -1 (-1 means unlimited).", params.max_buckets));
    }

    auto res = co_await internal::create_user(_proxy, params, _ssg);
    switch (res.status) {
        case internal::create_user_status::created:
            co_await _user_cache.invalidate_cluster(res.info.user_id);
            alogger.info("Created S3 user '{}' (id={}, role={})",
                    res.info.user_id, res.info.id, internal::user_role_to_string(res.info.role));
            co_return res;
        case internal::create_user_status::already_exists:
            throw admin_error(admin_error_code::conflict,
                    fmt::format("S3 user '{}' already exists.", params.user_id));
        case internal::create_user_status::unknown:
            throw std::runtime_error(
                    fmt::format("Unexpected create_user status for S3 user '{}'.", params.user_id));
    }
    throw std::runtime_error("Unreachable create_user status.");
}

future<std::optional<internal::user_info>> api_admin::get_user(sstring user_id) {
    auto guard = enter_op(op_kind::read);

    if (!validate_user_id(user_id)) {
        throw admin_error(admin_error_code::bad_request,
                fmt::format("Invalid user_id '{}'.", user_id));
    }

    auto info = co_await internal::get_user(_proxy, user_id);
    co_return info;
}

future<std::vector<sstring>> api_admin::list_users() {
    auto guard = enter_op(op_kind::read);

    auto user_ids = co_await internal::list_users(_proxy);
    co_return user_ids;
}

future<> api_admin::delete_user(sstring user_id) {
    auto guard = enter_op(op_kind::write);

    if (!validate_user_id(user_id)) {
        throw admin_error(admin_error_code::bad_request,
                fmt::format("Invalid user_id '{}'.", user_id));
    }

    // Phase 0: Fast-fail bucket ownership precheck before flipping status to `deleting`,
    // avoiding Paxos LWT disruption when the user still owns buckets.
    if (co_await internal::has_buckets_for_owner(_proxy, user_id)) {
        throw admin_error(admin_error_code::conflict,
                fmt::format("S3 user '{}' owns one or more buckets and cannot be deleted.", user_id));
    }

    // Phase 1: Atomically mark user status active/suspended -> deleting via LWT.
    auto mark_res = co_await internal::mark_user_deleting(_proxy, user_id, _ssg);
    switch (mark_res.status) {
        case internal::mark_user_deleting_status::ok:
            break;
        case internal::mark_user_deleting_status::not_found:
            throw admin_error(admin_error_code::not_found,
                    fmt::format("S3 user '{}' does not exist.", user_id));
        case internal::mark_user_deleting_status::already_deleting:
            throw admin_error(admin_error_code::conflict,
                    fmt::format("S3 user '{}' is already being deleted.", user_id));
    }
    const auto& old_user_info = *mark_res.old_user_info;

    // Phase 2 & 3: Invalidate cached user state, drain in-flight writes across all nodes,
    // then re-verify the user owns zero buckets.
    bool has_buckets = true;
    std::exception_ptr check_err;
    try {
        co_await _user_cache.invalidate_cluster(user_id, user_cache::default_drain_timeout);
        has_buckets = co_await internal::has_buckets_for_owner(_proxy, user_id);
    } catch (...) {
        check_err = std::current_exception();
        alogger.error("error while draining and checking buckets owned by user '{}' (id={}): {}",
                user_id, old_user_info.id, check_err);
    }

    // Phase 4: Delete user (only if drain + check succeeded and user owns zero buckets),
    // or restore status back to its previous value (active or suspended).
    const bool is_delete = !check_err && !has_buckets;
    bool applied = false;
    try {
        applied = co_await internal::finalize_delete_user(
                _proxy, user_id, old_user_info.id, is_delete, old_user_info.status, _ssg);
    } catch (...) {
        if (check_err) {
            alogger.error("error while rolling back user '{}' (id={}) after failed drain/bucket check: {}",
                    user_id, old_user_info.id, std::current_exception());
            std::rethrow_exception(check_err);
        }
        throw;
    }
    // Re-invalidate the user cache entry across all cluster nodes,
    // because the user is either deleted or status changed.
    try {
        co_await _user_cache.invalidate_cluster(user_id);
    } catch (...) {
        if (check_err) {
            alogger.error("error while re-invalidating user '{}' (id={}) cache after rollback: {}",
                    user_id, old_user_info.id, std::current_exception());
            std::rethrow_exception(check_err);
        }
        throw;
    }

    if (check_err) {
        std::rethrow_exception(check_err);
    }
    if (has_buckets) {
        throw admin_error(admin_error_code::conflict,
                fmt::format("S3 user '{}' owns one or more buckets and cannot be deleted.", user_id));
    }
    if (!applied) {
        throw admin_error(admin_error_code::conflict,
                fmt::format("A conflicting conditional operation is currently in progress against S3 user '{}'.", user_id));
    }
    alogger.info("Deleted S3 user '{}' (id={})", user_id, old_user_info.id);
}

} // namespace s3
