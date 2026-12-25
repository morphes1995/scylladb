/*
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

#include "s3/api_admin.hh"

#include <stdexcept>
#include <utility>

#include <fmt/format.h>
#include <seastar/core/coroutine.hh>

#include "log.hh"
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

} // namespace s3
