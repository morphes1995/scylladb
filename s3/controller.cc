/*
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

#include <chrono>
#include <optional>
#include <seastar/core/lowres_clock.hh>
#include <seastar/core/timed_out_error.hh>
#include <seastar/net/dns.hh>
#include "controller.hh"
#include "db/config.hh"
#include "gms/gossiper.hh"
#include "message/messaging_service.hh"
#include "s3/cache/bucket_cache.hh"
#include "s3/op_tracker.hh"
#include "s3/cache/user_cache.hh"
#include "s3/internal/schema.hh"
#include "service/migration_manager.hh"
#include "service/qos/service_level_controller.hh"
#include "service/storage_proxy.hh"
#include "server.hh"

using namespace seastar;

namespace s3 {

static logging::logger logger("s3_controller");

controller::controller(
        sharded<service::storage_proxy>& proxy,
        sharded<service::migration_manager>& mm,
        sharded<gms::gossiper>& gossiper,
        sharded<netw::messaging_service>& ms,
        sharded<qos::service_level_controller>& sl_controller,
        const db::config& config,
        seastar::scheduling_group sg)
    : protocol_server(sg)
    , _proxy(proxy)
    , _mm(mm)
    , _gossiper(gossiper)
    , _ms(ms)
    , _sl_controller(sl_controller)
    , _config(config)
{
}

controller::~controller() = default;

sstring controller::name() const {
    return "s3_controller";
}

sstring controller::protocol() const {
    return "s3";
}

sstring controller::protocol_version() const {
    return "aws-s3";
}

std::vector<socket_address> controller::listen_addresses() const {
    return _listen_addresses;
}

future<> controller::start_server() {
    seastar::thread_attributes attr;
    attr.sched_group = _sched_group;
    return seastar::async(std::move(attr), [this] {
        _listen_addresses.clear();

        // Create keyspace/tables used by S3 API if not exists. must execute on shard 0
        s3::internal::maybe_create_keyspace(_proxy, _proxy.local().data_dictionary(), _mm, _config, _gossiper).get();

        // Create an smp_service_group to be used for limiting the
        // concurrency when forwarding s3 request between shards - if necessary for LWT.
        smp_service_group_config c;
        c.max_nonlocal_requests = 5000;
        _ssg = create_smp_service_group(c).get();

        net::inet_address addr = utils::resolve(_config.s3_address, std::nullopt).get();

        _op_tracker.start().get();
        _bucket_cache.start(std::ref(_proxy), std::ref(_op_tracker), std::ref(_gossiper), std::ref(_ms)).get();
        _user_cache.start(std::ref(_proxy), std::ref(_op_tracker), std::ref(_gossiper), std::ref(_ms)).get();
        _ms_handlers_registered = true;
        _ms.invoke_on_all([this] (netw::messaging_service& ms) {
            auto& bcache = _bucket_cache.local();
            ms.register_s3_bucket_cache_invalidate([&bcache] (const rpc::client_info&, sstring bucket, uint64_t drain_timeout_ms) -> future<> {
                // rpc server side handle func
                std::optional<lowres_clock::time_point> deadline;
                if (drain_timeout_ms > 0) {
                    deadline = lowres_clock::now() + std::chrono::milliseconds(drain_timeout_ms);
                }
                return bcache.invalidate_all_shards(bucket, deadline);
            });
            auto& ucache = _user_cache.local();
            ms.register_s3_user_cache_invalidate([&ucache] (const rpc::client_info&, sstring user_id, uint64_t drain_timeout_ms) -> future<> {
                // rpc server side handle func
                std::optional<lowres_clock::time_point> deadline;
                if (drain_timeout_ms > 0) {
                    deadline = lowres_clock::now() + std::chrono::milliseconds(drain_timeout_ms);
                }
                return ucache.invalidate_all_shards(user_id, deadline);
            });
        }).get();
        _server.start(std::ref(_proxy), std::ref(_sl_controller), std::ref(_op_tracker), std::ref(_bucket_cache), std::ref(_user_cache), *_ssg).get();

        // Note: from this point on, if start_server() throws for any reason,
        // it must first call stop_server() to stop the executor and server
        // services we just started - or Scylla will cause an assertion
        // failure when the controller object is destroyed in the exception
        // unwinding.
        std::optional<uint16_t> s3_http_port;
        if (_config.s3_http_port()) {
            s3_http_port = _config.s3_http_port();
            _listen_addresses.push_back({addr, *s3_http_port});
        }

        _server.invoke_on_all(
                [addr, s3_http_port] (server& server) mutable {
            return server.init(addr, s3_http_port);
        }).handle_exception([this, addr, s3_http_port] (std::exception_ptr ep) {
            logger.error("Failed to set up s3 HTTP server on {} port {}, {}",
                    addr, s3_http_port, ep);
            return stop_server().then([ep = std::move(ep)] { return make_exception_future<>(ep); });
        }).then([addr, s3_http_port] {
            logger.info("s3 http server listening on {}, HTTP port {}",
                    addr, s3_http_port );
        }).get();
    });
}

future<> controller::stop_server() {
    return seastar::async([this] {
        if (!_ssg) {
            return;
        }
        static constexpr auto shutdown_drain_timeout = std::chrono::seconds(30);
        logger.info("Stopping s3 server: denying new requests and draining in-flight operations");
        try {
            const auto deadline = lowres_clock::now() + shutdown_drain_timeout;
            _op_tracker.invoke_on_all([deadline] (op_tracker& tracker) {
                return tracker.shutdown_and_drain(deadline);
            }).get();
        } catch (const timed_out_error&) {
            logger.warn("Timed out waiting for in-flight S3 operations to drain; forcing HTTP connections to close");
        }
        _server.stop().get();
        if (_ms_handlers_registered) {
            _ms.invoke_on_all([] (netw::messaging_service& ms) {
                return ms.unregister_s3_bucket_cache_invalidate().then([&ms] {
                    return ms.unregister_s3_user_cache_invalidate();
                });
            }).get();
            _ms_handlers_registered = false;
        }
        _user_cache.stop().get();
        _bucket_cache.stop().get();
        _op_tracker.stop().get();
        _listen_addresses.clear();
        destroy_smp_service_group(_ssg.value()).get();
        _ssg.reset();
    });
}

future<> controller::request_stop_server() {
    return with_scheduling_group(_sched_group, [this] {
        return stop_server();
    });
}

}
