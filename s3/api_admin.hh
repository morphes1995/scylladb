/*
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

#pragma once

#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

#include <seastar/core/future.hh>
#include <seastar/core/smp.hh>
#include <seastar/core/sstring.hh>

#include "s3/internal/user.hh"
#include "s3/op_tracker.hh"

namespace service {
class storage_proxy;
}

namespace s3 {

class user_cache;

enum class admin_error_code {
    bad_request,
    not_found,
    conflict,
    service_unavailable,
};

class admin_error : public std::runtime_error {
    admin_error_code _code;
public:
    admin_error(admin_error_code code, std::string msg)
        : std::runtime_error(std::move(msg))
        , _code(code) {}

    admin_error_code code() const noexcept { return _code; }
};

class api_admin {
    service::storage_proxy& _proxy;
    op_tracker& _op_tracker;
    user_cache& _user_cache;
    std::optional<seastar::smp_service_group> _ssg;

    op_guard enter_op(op_kind kind);

public:
    api_admin(
            service::storage_proxy& proxy,
            op_tracker& op_tracker,
            user_cache& user_cache,
            std::optional<seastar::smp_service_group> ssg = std::nullopt)
        : _proxy(proxy)
        , _op_tracker(op_tracker)
        , _user_cache(user_cache)
        , _ssg(ssg) {}

    // s3 admin api routed by scylla rest api server which differ from common s3 api
    seastar::future<internal::create_user_result> create_user(internal::create_user_params params);
    seastar::future<std::optional<internal::user_info>> get_user(seastar::sstring user_id);
    seastar::future<std::vector<seastar::sstring>> list_users();
    seastar::future<> delete_user(seastar::sstring user_id);
};

} // namespace s3
