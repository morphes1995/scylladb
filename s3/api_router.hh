#pragma once

#include <chrono>
#include <optional>
#include <seastar/core/smp.hh>
#include <seastar/http/httpd.hh>
#include <string_view>
#include "log.hh"
#include "s3/cache/bucket_cache.hh"
#include "s3/internal/bucket.hh"
#include "s3/internal/user.hh"
#include "s3/op_tracker.hh"
#include "s3/cache/user_cache.hh"
#include "s3_op_handle_result.hh"
#include "seastar/core/sstring.hh"
#include "service/qos/service_level_controller.hh"
#include "service/storage_proxy.hh"
#include "s3/util/http.hh"

using namespace httpd;
using request = http::request;
using reply = http::reply;

namespace s3{

struct s3_auth_context {
    sstring user_id;
    internal::user_info_ptr user;
    sstring payload_sha256;
    bool authenticated = false;
};

struct s3_req_state{
    std::unique_ptr<request> req;
    sstring method;
    http_op op = OP_UNKNOWN;
    sstring bucket;
    sstring object;

    // Populated by pre_handle() and consumed by do_handle() / post_handle().
    s3_auth_context auth;
    internal::bucket_info_ptr bucket_info;
    s3::op_guard op_guard;
    std::chrono::steady_clock::time_point start_time = std::chrono::steady_clock::now();
};

class s3_api_router : public handler_base {
    service::storage_proxy& _proxy;
    [[maybe_unused]]qos::service_level_controller& _sl_controller;
    op_tracker& _op_tracker;
    bucket_cache& _bucket_cache;
    user_cache& _user_cache;
    std::optional<seastar::smp_service_group> _ssg;

private:
    s3_req_state init_req_state(std::unique_ptr<request> req);
    future<s3_op_handle_result> do_handle_api_request(std::unique_ptr<request> req);

public:
    s3_api_router(service::storage_proxy& proxy,
                   qos::service_level_controller& sl_controller,
                   op_tracker& op_tracker,
                   bucket_cache& cache,
                   user_cache& user_cache,
                   std::optional<seastar::smp_service_group> ssg = std::nullopt)
    :_proxy(proxy)
    , _sl_controller(sl_controller)
    , _op_tracker(op_tracker)
    , _bucket_cache(cache)
    , _user_cache(user_cache)
    , _ssg(ssg)
    {}

    future<std::unique_ptr<reply>> handle(const sstring& path,
            std::unique_ptr<request> req, std::unique_ptr<reply> rep) override;
};
}

