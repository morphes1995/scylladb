/*
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

#pragma once

#include <seastar/core/sharded.hh>
#include <seastar/core/smp.hh>
#include "protocol_server.hh"

namespace service {
class migration_manager;
class storage_proxy;
}

namespace db {
class config;
}

namespace gms {
class gossiper;
}

namespace netw {
class messaging_service;
}

namespace qos {
class service_level_controller;
}

namespace s3 {

using namespace seastar;

class bucket_cache;
class op_tracker;
class server;
class user_cache;

class controller : public protocol_server {
    sharded<service::storage_proxy>& _proxy;
    sharded<service::migration_manager>& _mm;
    sharded<gms::gossiper>& _gossiper;
    sharded<netw::messaging_service>& _ms;
    sharded<qos::service_level_controller>& _sl_controller;
    const db::config& _config;
    std::vector<socket_address> _listen_addresses;
    sharded<op_tracker> _op_tracker;
    sharded<bucket_cache> _bucket_cache;
    sharded<user_cache> _user_cache;
    sharded<server> _server;
    std::optional<smp_service_group> _ssg;
    bool _ms_handlers_registered = false;

public:
    controller(
        sharded<service::storage_proxy>& proxy,
        sharded<service::migration_manager>& mm,
        sharded<gms::gossiper>& gossiper,
        sharded<netw::messaging_service>& ms,
        sharded<qos::service_level_controller>& sl_controller,
        const db::config& config,
        seastar::scheduling_group sg);
    ~controller() override;

    virtual sstring name() const override;
    virtual sstring protocol() const override;
    virtual sstring protocol_version() const override;
    virtual std::vector<socket_address> listen_addresses() const override;
    virtual future<> start_server() override;
    virtual future<> stop_server() override;
    virtual future<> request_stop_server() override;

    sharded<server>& get_server() noexcept { return _server; }
};

}
