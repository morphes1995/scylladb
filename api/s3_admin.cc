/*
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

#include <limits>
#include <string>
#include <string_view>

#include <fmt/format.h>
#include <seastar/core/coroutine.hh>
#include <seastar/http/exception.hh>
#include <seastar/util/short_streams.hh>

#include "api/api-doc/s3_admin.json.hh"
#include "api/s3_admin.hh"
#include "s3/api_admin.hh"
#include "s3/controller.hh"
#include "s3/internal/user.hh"
#include "s3/server.hh"
#include "s3/util/string.hh"
#include "s3/util/time.hh"
#include "utils/rjson.hh"

namespace api {

namespace s3a = httpd::s3_admin_json;
using namespace json;
using namespace seastar::httpd;

namespace {

struct raw_json_reply : public json::jsonable {
    std::string body;
    explicit raw_json_reply(std::string b) : body(std::move(b)) {}
    std::string to_json() const override { return body; }
};

[[noreturn]] void rethrow_as_http_exception(const s3::admin_error& e) {
    using code = s3::admin_error_code;
    switch (e.code()) {
        case code::bad_request:
            throw httpd::bad_param_exception(e.what());
        case code::not_found:
            throw httpd::not_found_exception(e.what());
        case code::conflict:
            throw httpd::base_exception(e.what(), http::reply::status_type::conflict);
        case code::service_unavailable:
            throw httpd::base_exception(e.what(), http::reply::status_type::service_unavailable);
    }
    throw httpd::server_error_exception(e.what());
}

future<sstring> read_request_body(http::request& req) {
    if (!req.content.empty()) {
        co_return req.content;
    }
    if (req.content_stream) {
        co_return co_await util::read_entire_stream_contiguous(*req.content_stream);
    }
    co_return sstring{};
}

s3::internal::create_user_params parse_create_user_body(sstring uid, std::string_view body) {
    s3::internal::create_user_params params;
    params.user_id = std::move(uid);

    constexpr size_t max_body_size = 1024 * 1024;
    if (body.size() > max_body_size) {
        throw httpd::bad_param_exception(
                fmt::format("Request body is too large, max length is {} bytes.", max_body_size));
    }
    if (s3::trim_ascii_whitespace(body).empty()) {
        return params;
    }

    rjson::value root;
    try {
        root = rjson::parse(body);
    } catch (const rjson::error& e) {
        throw httpd::bad_param_exception(fmt::format("Invalid JSON body: {}", e.what()));
    }
    if (!root.IsObject()) {
        throw httpd::bad_param_exception("Request body must be a JSON object.");
    }

    for (auto it = root.MemberBegin(); it != root.MemberEnd(); ++it) {
        const std::string_view key = rjson::to_string_view(it->name);
        const rjson::value& val = it->value;

        if (key == "secret_key") {
            if (!val.IsString()) {
                throw httpd::bad_param_exception("'secret_key' must be a string.");
            }
            params.secret_key = sstring(rjson::to_string_view(val));
        } else if (key == "display_name") {
            if (!val.IsString()) {
                throw httpd::bad_param_exception("'display_name' must be a string.");
            }
            params.display_name = sstring(rjson::to_string_view(val));
        } else if (key == "email") {
            if (!val.IsString()) {
                throw httpd::bad_param_exception("'email' must be a string.");
            }
            params.email = sstring(rjson::to_string_view(val));
        } else if (key == "role") {
            if (!val.IsString()) {
                throw httpd::bad_param_exception("'role' must be a string ('regular' or 'admin').");
            }
            auto role = s3::internal::parse_user_role(rjson::to_string_view(val));
            if (!role) {
                throw httpd::bad_param_exception(
                        fmt::format("Invalid role '{}': expected 'regular' or 'admin'.", rjson::to_string_view(val)));
            }
            params.role = *role;
        } else if (key == "max_buckets") {
            if (!val.IsInt64()) {
                throw httpd::bad_param_exception("'max_buckets' must be an integer.");
            }
            const int64_t v = val.GetInt64();
            if (v < std::numeric_limits<int32_t>::min() || v > std::numeric_limits<int32_t>::max()) {
                throw httpd::bad_param_exception("'max_buckets' is out of int32 range.");
            }
            params.max_buckets = static_cast<int32_t>(v);
        } else {
            throw httpd::bad_param_exception(fmt::format("Unknown field '{}' in request body.", key));
        }
    }

    return params;
}

rjson::value user_info_to_rjson(const s3::internal::user_info& info, bool include_secret) {
    rjson::value obj = rjson::empty_object();
    rjson::add(obj, "user_id", rjson::from_string(info.user_id));
    rjson::add(obj, "user_uuid", rjson::from_string(fmt::to_string(info.id)));
    rjson::add(obj, "display_name", rjson::from_string(info.display_name));
    if (include_secret) {
        rjson::add(obj, "secret_key", rjson::from_string(info.secret_key));
    }
    rjson::add(obj, "email", rjson::from_string(info.email));
    rjson::add(obj, "role", rjson::from_string(s3::internal::user_role_to_string(info.role)));
    rjson::add(obj, "status", rjson::from_string(s3::internal::user_status_to_string(info.status)));
    rjson::add(obj, "max_buckets", info.max_buckets);
    rjson::add(obj, "creation_time", rjson::from_string(s3::format_time_iso8601(info.creation_time)));
    rjson::add(obj, "update_time", rjson::from_string(s3::format_time_iso8601(info.update_time)));
    return obj;
}

s3::server& get_running_server(s3::controller& ctl) {
    auto& srv = ctl.get_server();
    if (!srv.local_is_initialized()) {
        throw httpd::base_exception(
                "S3 server is not running (check s3_http_port configuration).",
                http::reply::status_type::service_unavailable);
    }
    return srv.local();
}

} // namespace

void set_s3_admin(http_context& ctx, routes& r, s3::controller& ctl) {
    s3a::create_user.set(r, [&ctl] (std::unique_ptr<http::request> req) -> future<json::json_return_type> {
        sstring uid = req->get_path_param("uid");
        if (uid.empty()) {
            throw httpd::bad_param_exception("Missing or invalid path parameter 'uid'.");
        }
        sstring body = co_await read_request_body(*req);
        auto params = parse_create_user_body(std::move(uid), body);

        s3::internal::create_user_result res;
        try {
            res = co_await get_running_server(ctl).admin().create_user(std::move(params));
        } catch (const s3::admin_error& e) {
            rethrow_as_http_exception(e);
        }

        co_return raw_json_reply(rjson::print(user_info_to_rjson(res.info, /*include_secret=*/true)));
    });

    s3a::get_user.set(r, [&ctl] (std::unique_ptr<http::request> req) -> future<json::json_return_type> {
        sstring uid = req->get_path_param("uid");
        if (uid.empty()) {
            throw httpd::bad_param_exception("Missing or invalid path parameter 'uid'.");
        }

        std::optional<s3::internal::user_info> info;
        try {
            info = co_await get_running_server(ctl).admin().get_user(std::move(uid));
        } catch (const s3::admin_error& e) {
            rethrow_as_http_exception(e);
        }

        if (!info) {
            throw httpd::not_found_exception("The specified S3 user does not exist.");
        }

        co_return raw_json_reply(rjson::print(user_info_to_rjson(*info, /*include_secret=*/false)));
    });

    s3a::list_users.set(r, [&ctl] (std::unique_ptr<http::request> req) -> future<json::json_return_type> {
        std::vector<sstring> user_ids;
        try {
            user_ids = co_await get_running_server(ctl).admin().list_users();
        } catch (const s3::admin_error& e) {
            rethrow_as_http_exception(e);
        }

        rjson::value arr = rjson::empty_array();
        for (const auto& uid : user_ids) {
            rjson::push_back(arr, rjson::from_string(uid));
        }

        co_return raw_json_reply(rjson::print(arr));
    });

    s3a::delete_user.set(r, [&ctl] (std::unique_ptr<http::request> req) -> future<json::json_return_type> {
        sstring uid = req->get_path_param("uid");
        if (uid.empty()) {
            throw httpd::bad_param_exception("Missing or invalid path parameter 'uid'.");
        }

        try {
            co_await get_running_server(ctl).admin().delete_user(uid);
        } catch (const s3::admin_error& e) {
            rethrow_as_http_exception(e);
        }

        rjson::value obj = rjson::empty_object();
        rjson::add(obj, "user_id", rjson::from_string(uid));
        rjson::add(obj, "deleted", true);
        co_return raw_json_reply(rjson::print(obj));
    });
}

void unset_s3_admin(http_context& ctx, routes& r) {
    s3a::create_user.unset(r);
    s3a::get_user.unset(r);
    s3a::list_users.unset(r);
    s3a::delete_user.unset(r);
}

} // namespace api
