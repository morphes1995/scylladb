/*
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

#include <algorithm>
#include <cstdint>
#include <iostream>
#include <map>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <boost/range/adaptor/map.hpp>
#include <boost/range/adaptor/transformed.hpp>
#include <fmt/format.h>
#include <seastar/core/coroutine.hh>
#include <seastar/http/client.hh>
#include <seastar/http/request.hh>
#include <seastar/http/url.hh>
#include <seastar/util/short_streams.hh>

#include "log.hh"
#include "tools/entry_point.hh"
#include "tools/utils.hh"
#include "utils/http.hh"
#include "utils/rjson.hh"

namespace bpo = boost::program_options;
using namespace tools::utils;

namespace {

const auto app_name = "s3";

logging::logger slog(format("scylla-{}", app_name));

struct api_request_failed : public std::runtime_error {
    http::reply::status_type status;

    api_request_failed(http::reply::status_type s, std::string message)
        : std::runtime_error(std::move(message))
        , status(s) {}
};

class s3_admin_rest_client {
    sstring _host;
    uint16_t _port;
    sstring _host_name;
    http::experimental::client _api_client;

    rjson::value do_request(sstring method, sstring path, sstring json_body = {}) {
        auto req = http::request::make(method, _host_name, path);
        auto url = req.get_url();
        if (!json_body.empty()) {
            req.write_body("json", std::move(json_body));
        }

        slog.trace("Making {} request to {}", method, url);

        http::reply::status_type status = http::reply::status_type::ok;
        sstring res;

        _api_client.make_request(std::move(req), seastar::coroutine::lambda([&] (const http::reply& r, input_stream<char> body) -> future<> {
            status = r._status;
            res = co_await util::read_entire_stream_contiguous(body);
        })).get();

        if (status != http::reply::status_type::ok && status != http::reply::status_type::created) {
            sstring message;
            try {
                message = sstring(rjson::to_string_view(rjson::parse(res)["message"]));
            } catch (...) {
                message = res;
            }
            throw api_request_failed(status,
                    fmt::format("error executing {} request to {}: remote replied with status code {}:\n{}",
                            method, url, status, message));
        }

        if (res.empty()) {
            return rjson::null_value();
        }
        return rjson::parse(res);
    }

public:
    s3_admin_rest_client(sstring host, uint16_t port)
        : _host(std::move(host))
        , _port(port)
        , _host_name(format("{}:{}", _host, _port))
        , _api_client(std::make_unique<utils::http::dns_connection_factory>(_host, _port, false, slog), 1) {}

    ~s3_admin_rest_client() {
        _api_client.close().get();
    }

    rjson::value post(sstring path, sstring json_body = {}) {
        return do_request("POST", std::move(path), std::move(json_body));
    }

    rjson::value get(sstring path) {
        return do_request("GET", std::move(path));
    }

    rjson::value del(sstring path) {
        return do_request("DELETE", std::move(path));
    }
};

sstring get_required_uid(const bpo::variables_map& vm) {
    if (!vm.count("uid")) {
        throw std::invalid_argument("user id (--uid or positional <uid>) must be specified");
    }
    sstring uid = vm["uid"].as<sstring>();
    if (uid.empty()) {
        throw std::invalid_argument("user id must not be empty");
    }
    return uid;
}

void user_create_operation(s3_admin_rest_client& client, const bpo::variables_map& vm) {
    const sstring uid = get_required_uid(vm);

    rjson::value body = rjson::empty_object();
    if (vm.count("secret-key")) {
        rjson::add(body, "secret_key", rjson::from_string(vm["secret-key"].as<sstring>()));
    }
    if (vm.count("display-name")) {
        rjson::add(body, "display_name", rjson::from_string(vm["display-name"].as<sstring>()));
    }
    if (vm.count("email")) {
        rjson::add(body, "email", rjson::from_string(vm["email"].as<sstring>()));
    }
    if (vm.count("admin")) {
        rjson::add(body, "role", rjson::from_string("admin"));
    }
    if (vm.count("max-buckets")) {
        rjson::add(body, "max_buckets", vm["max-buckets"].as<int32_t>());
    }

    const sstring path = format("/s3_admin/users/{}", http::internal::url_encode(uid));
    const auto res = client.post(path, sstring(rjson::print(body)));
    fmt::print("{}\n", rjson::print(res));
}

void user_info_operation(s3_admin_rest_client& client, const bpo::variables_map& vm) {
    const sstring uid = get_required_uid(vm);

    const sstring path = format("/s3_admin/users/{}", http::internal::url_encode(uid));
    const auto res = client.get(path);
    fmt::print("{}\n", rjson::print(res));
}

void user_list_operation(s3_admin_rest_client& client, const bpo::variables_map&) {
    const auto res = client.get("/s3_admin/users");
    fmt::print("{}\n", rjson::print(res));
}

void user_delete_operation(s3_admin_rest_client& client, const bpo::variables_map& vm) {
    const sstring uid = get_required_uid(vm);

    const sstring path = format("/s3_admin/users/{}", http::internal::url_encode(uid));
    const auto res = client.del(path);
    fmt::print("{}\n", rjson::print(res));
}

// Note: avoid '-h' here because tool_app_template already reserves '--help,-h'.
const std::vector<operation_option> global_options{
    typed_option<sstring>("host", "localhost", "the hostname or ip address of the ScyllaDB node"),
    typed_option<uint16_t>("port,p", 10000, "the port of the REST API of the ScyllaDB node"),
    typed_option<uint16_t>("rest-api-port", "the port of the REST API of the ScyllaDB node; takes precedence over --port |-p"),
};

using operation_func = void(*)(s3_admin_rest_client&, const bpo::variables_map&);

struct operation_with_suboperation_funcs {
    std::optional<operation_func> func;
    std::map<std::string, operation_with_suboperation_funcs> suboperation_funcs;
};

const std::map<operation, operation_with_suboperation_funcs>& get_operations_with_func() {
    static const std::map<operation, operation_with_suboperation_funcs> operations_with_func{
        {
            {
                "user",
                "Manage S3 users",
                "Create, inspect, and delete S3 users stored in s3.user_metadata.",
                {},
                {},
                {// subcommands
                    {
                        "create",
                        "Create a new S3 user",
                        "Creates a new S3 user (with an auto-generated secret key unless --secret-key is provided) and outputs the result as JSON.",
                        {
                            typed_option<sstring>("secret-key", "Explicit secret key (8-128 printable non-whitespace ASCII chars; auto-generated if omitted)"),
                            typed_option<sstring>("display-name", "Human-readable display name (defaults to uid)"),
                            typed_option<sstring>("email", "User email address"),
                            typed_option<>("admin", "Grant admin role to this user"),
                            typed_option<int32_t>("max-buckets", "Maximum buckets this user may own (default 100; -1 for unlimited)"),
                            typed_option<>("json", "Output result as JSON (always enabled for create)"),
                        },
                        {
                            typed_option<sstring>("uid", "Unique user ID (S3 AccessKeyId)", 1),
                        },
                    },
                    {
                        "info",
                        "Show S3 user metadata",
                        "Fetches metadata for an S3 user (secret_key is redacted) and outputs the result as JSON.",
                        {
                            typed_option<>("json", "Output result as JSON (always enabled)"),
                        },
                        {
                            typed_option<sstring>("uid", "Unique user ID (S3 AccessKeyId)", 1),
                        },
                    },
                    {
                        "list",
                        "List all S3 users",
                        "Lists all S3 user IDs sorted lexicographically and outputs the result as JSON.",
                        {
                            typed_option<>("json", "Output result as JSON (always enabled)"),
                        },
                        {},
                    },
                    {
                        "delete",
                        "Delete an S3 user",
                        "Deletes an S3 user who owns zero buckets and outputs the result as JSON.",
                        {
                            typed_option<>("json", "Output result as JSON (always enabled)"),
                        },
                        {
                            typed_option<sstring>("uid", "Unique user ID (S3 AccessKeyId)", 1),
                        },
                    },
                }, // end of subcommands
            },
            {
                std::nullopt,
                {
                    {"create", {user_create_operation, {}}},
                    {"info", {user_info_operation, {}}},
                    {"list", {user_list_operation, {}}},
                    {"delete", {user_delete_operation, {}}},
                },
            },
        },
    };
    return operations_with_func;
}

operation_func get_operation_function(const operation& op) {
    const auto& operations_with_func = get_operations_with_func();
    auto name = op.fullname();

    auto it = std::find_if(operations_with_func.begin(), operations_with_func.end(),
            [&op_name = name.back()] (const auto& el) {
                return el.first.name() == op_name;
            });
    if (it == operations_with_func.end()) {
        throw std::invalid_argument(fmt::format("unknown operation '{}'", name.back()));
    }
    const operation_with_suboperation_funcs* action = &it->second;
    name.pop_back();

    for (auto nit = name.rbegin(); nit != name.rend(); ++nit) {
        action = &action->suboperation_funcs.at(*nit);
    }
    return action->func.value();
}

} // anonymous namespace

namespace tools {

int scylla_s3_main(int argc, char** argv) {
    const auto operations = boost::copy_range<std::vector<operation>>(get_operations_with_func() | boost::adaptors::map_keys);

    constexpr auto description_template =
R"(scylla-{} - a command-line tool to administer S3 resources

# Operations

scylla s3 user create <uid> [OPTIONS]
scylla s3 user info <uid> [--json]
scylla s3 user list [--json]
scylla s3 user delete <uid> [--json])";

    tool_app_template::config app_cfg{
        .name = app_name,
        .description = seastar::format(description_template, app_name),
        .logger_name = slog.name(),
        .lsa_segment_pool_backend_size_mb = 1,
        .operations = std::move(operations),
        .global_options = &global_options,
    };
    tool_app_template app(std::move(app_cfg));

    return app.run_async(argc, argv, [] (const operation& op, const bpo::variables_map& app_config) {
        try {
            const uint16_t port = app_config.count("rest-api-port")
                    ? app_config["rest-api-port"].as<uint16_t>()
                    : app_config["port"].as<uint16_t>();
            s3_admin_rest_client client(app_config["host"].as<sstring>(), port);
            get_operation_function(op)(client, app_config);
        } catch (const std::invalid_argument& e) {
            fmt::print(std::cerr, "error processing arguments: {}\n", e.what());
            return 1;
        } catch (const api_request_failed& e) {
            fmt::print(std::cerr, "{}\n", e.what());
            return 4;
        } catch (...) {
            fmt::print(std::cerr, "error running operation: {}\n", std::current_exception());
            return 2;
        }
        return 0;
    });
}

} // namespace tools
