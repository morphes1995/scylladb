/*
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

#include "s3/internal/user.hh"
#include "s3/internal/common.hh"
#include "s3/util/time.hh"

#include <algorithm>
#include <chrono>
#include <utility>
#include <vector>

#include <seastar/core/coroutine.hh>

#include "bytes.hh"
#include "cql3/query_options.hh"
#include "cql3/result_set.hh"
#include "cql3/selection/selection.hh"
#include "db/config.hh"
#include "db/consistency_level_type.hh"
#include "db/timeout_clock.hh"
#include "dht/i_partitioner.hh"
#include "gc_clock.hh"
#include "log.hh"
#include "mutation/mutation.hh"
#include "query-request.hh"
#include "query-result-reader.hh"
#include "replica/database.hh"
#include "schema/schema.hh"
#include "service/client_state.hh"
#include "service/pager/query_pagers.hh"
#include "service/paxos/cas_request.hh"
#include "service/query_state.hh"
#include "service/storage_proxy.hh"
#include "types/types.hh"
#include "utils/assert.hh"

namespace s3::internal {

using namespace seastar;

static logging::logger ulogger("s3_user_internal");

const char* user_role_to_string(user_role role) noexcept {
    switch (role) {
        case user_role::regular:
            return "regular";
        case user_role::admin:
            return "admin";
    }
    return "unknown";
}

std::optional<user_role> parse_user_role(std::string_view role) noexcept {
    if (role == "regular" || role == "user") {
        return user_role::regular;
    }
    if (role == "admin") {
        return user_role::admin;
    }
    return std::nullopt;
}

const char* user_status_to_string(user_status status) noexcept {
    switch (status) {
        case user_status::active:
            return "active";
        case user_status::suspended:
            return "suspended";
        case user_status::deleting:
            return "deleting";
    }
    return "unknown";
}

static user_info parse_user_row(
        const std::vector<managed_bytes_opt>& row,
        const cql3::selection::selection& selection) {
    user_info info;

    const auto& columns = selection.get_columns();
    auto col_it = columns.begin();
    for (const managed_bytes_opt& cell : row) {
        if (cell) {
            const std::string col_name = (*col_it)->name_as_text();
            cell->with_linearized([&] (bytes_view c) {
                if (col_name == "user_id") {
                    info.user_id = value_cast<sstring>(utf8_type->deserialize(c));
                } else if (col_name == "user_uuid") {
                    info.id = value_cast<utils::UUID>(uuid_type->deserialize(c));
                } else if (col_name == "display_name") {
                    info.display_name = value_cast<sstring>(utf8_type->deserialize(c));
                } else if (col_name == "secret_key") {
                    info.secret_key = value_cast<sstring>(utf8_type->deserialize(c));
                } else if (col_name == "email") {
                    info.email = value_cast<sstring>(utf8_type->deserialize(c));
                } else if (col_name == "role") {
                    info.role = static_cast<user_role>(value_cast<int16_t>(short_type->deserialize(c)));
                } else if (col_name == "status") {
                    info.status = static_cast<user_status>(value_cast<int16_t>(short_type->deserialize(c)));
                } else if (col_name == "max_buckets") {
                    info.max_buckets = value_cast<int32_t>(int32_type->deserialize(c));
                } else if (col_name == "creation_time") {
                    info.creation_time = value_cast<int64_t>(long_type->deserialize(c));
                } else if (col_name == "update_time") {
                    info.update_time = value_cast<int64_t>(long_type->deserialize(c));
                }
            });
        }
        ++col_it;
    }
    return info;
}

future<std::optional<user_info>> get_user(
        service::storage_proxy& proxy,
        const sstring& user_id) {
    schema_ptr schema = get_user_metadata_schema(proxy);
    partition_key pk = make_user_pk(user_id);
    dht::partition_range_vector partition_ranges{
        dht::partition_range(dht::decorate_key(*schema, pk))
    };

    shared_ptr<cql3::selection::selection> selection;
    auto partition_slice = make_full_partition_read_slice(schema, selection);

    auto command = ::make_lw_shared<query::read_command>(
        schema->id(),
        schema->version(),
        partition_slice,
        proxy.get_max_result_size(partition_slice),
        query::tombstone_limit(proxy.get_tombstone_limit()),
        query::row_limit(1));

    auto qr = co_await proxy.query(
        schema,
        std::move(command),
        std::move(partition_ranges),
        db::consistency_level::LOCAL_QUORUM,
        service::storage_proxy::coordinator_query_options(
            db::no_timeout, empty_service_permit(), service::client_state::for_internal_calls()));

    cql3::selection::result_set_builder builder(*selection, gc_clock::now());
    query::result_view::consume(
        *qr.query_result,
        partition_slice,
        cql3::selection::result_set_builder::visitor(builder, *schema, *selection));

    auto result_set = builder.build();
    if (result_set->empty()) {
        ulogger.debug("user[{}] not found", user_id);
        co_return std::nullopt;
    }

    co_return parse_user_row(*result_set->rows().begin(), *selection);
}

future<std::vector<sstring>> list_users(service::storage_proxy& proxy) {
    schema_ptr schema = get_user_metadata_schema(proxy);
    const column_definition* user_id_col = schema->get_column_definition(to_bytes("user_id"));
    SCYLLA_ASSERT(user_id_col);
    auto selection = cql3::selection::selection::for_columns(schema, {user_id_col});
    // selection::get_query_options() sets send_partition_key for user_id, so no regular columns are needed.
    query::partition_slice partition_slice(
        {query::clustering_range::make_open_ended_both_sides()},
        {},
        {},
        selection->get_query_options());
    const auto max_result_size = proxy.get_max_result_size(partition_slice);

    auto read_cmd = ::make_lw_shared<query::read_command>(
        schema->id(),
        schema->version(),
        std::move(partition_slice),
        max_result_size,
        query::tombstone_limit(proxy.get_tombstone_limit()));

    dht::partition_range_vector ranges{dht::partition_range::make_open_ended_both_sides()};
    service::query_state qs(service::client_state::for_internal_calls(), empty_service_permit());
    cql3::query_options options(
        cql3::default_cql_config,
        db::consistency_level::LOCAL_QUORUM,
        std::optional<std::vector<sstring_view>>(),
        std::vector<cql3::raw_value>(),
        true,
        cql3::query_options::specific_options::DEFAULT);

    auto pager = service::pager::query_pagers::pager(
        proxy, schema, selection, qs, options, std::move(read_cmd), std::move(ranges));

    const auto now = gc_clock::now();
    const auto& cfg = proxy.local_db().get_config();
    const auto timeout = db::timeout_clock::now() + std::chrono::milliseconds(cfg.range_request_timeout_in_ms());
    constexpr uint32_t page_size = 1024;

    cql3::selection::result_set_builder rs_builder(*selection, now);
    while (!pager->is_exhausted()) {
        co_await pager->fetch_page(rs_builder, page_size, now, timeout);
    }

    auto rs = rs_builder.build();
    std::vector<sstring> user_ids;
    user_ids.reserve(rs->size());
    for (const auto& row : rs->rows()) {
        if (!row.empty() && row[0]) {
            row[0]->with_linearized([&user_ids] (bytes_view c) {
                user_ids.push_back(value_cast<sstring>(utf8_type->deserialize(c)));
            });
        }
    }
    std::sort(user_ids.begin(), user_ids.end());
    ulogger.debug("list_users returned {} users", user_ids.size());
    co_return user_ids;
}

class create_user_cas_request final : public service::cas_request {
    schema_ptr _schema;
    shared_ptr<cql3::selection::selection> _selection;
    partition_key _pk;
    user_info _target;
    std::optional<user_info> _existing;

    void apply_cell(
            deletable_row& row,
            const char* col_name,
            api::timestamp_type ts,
            bytes_view value) const {
        if (const column_definition* cdef = _schema->get_column_definition(to_bytes(col_name))) {
            row.cells().apply(*cdef, atomic_cell::make_live(*cdef->type, ts, value));
        }
    }

public:
    create_user_cas_request(
            schema_ptr schema,
            shared_ptr<cql3::selection::selection> selection,
            partition_key pk,
            user_info target)
        : _schema(std::move(schema))
        , _selection(std::move(selection))
        , _pk(std::move(pk))
        , _target(std::move(target)) {}

    std::optional<mutation> apply(
            foreign_ptr<lw_shared_ptr<query::result>> qr,
            const query::partition_slice& slice,
            api::timestamp_type ts) override {
        // apply() may be invoked multiple times under Paxos contention.
        _existing.reset();

        cql3::selection::result_set_builder builder(*_selection, gc_clock::now());
        query::result_view::consume(
            *qr,
            slice,
            cql3::selection::result_set_builder::visitor(builder, *_schema, *_selection));

        auto result_set = builder.build();
        if (!result_set->empty()) {
            // user already existed
            _existing = parse_user_row(*result_set->rows().begin(), *_selection);
            return std::nullopt;
        }

        mutation m(_schema, _pk);
        auto& row = m.partition().clustered_row(*_schema, clustering_key::make_empty());
        row.apply(row_marker(ts));
        apply_cell(row, "user_uuid", ts, uuid_type->decompose(_target.id));
        apply_cell(row, "display_name", ts, utf8_type->decompose(_target.display_name));
        apply_cell(row, "secret_key", ts, utf8_type->decompose(_target.secret_key));
        apply_cell(row, "email", ts, utf8_type->decompose(_target.email));
        apply_cell(row, "role", ts, short_type->decompose(static_cast<int16_t>(_target.role)));
        apply_cell(row, "status", ts, short_type->decompose(static_cast<int16_t>(_target.status)));
        apply_cell(row, "max_buckets", ts, int32_type->decompose(_target.max_buckets));
        apply_cell(row, "creation_time", ts, long_type->decompose(_target.creation_time));
        apply_cell(row, "update_time", ts, long_type->decompose(_target.update_time));
        return m;
    }

    const std::optional<user_info>& existing() const noexcept {
        return _existing;
    }
};

static future<create_user_result> create_user_on_host_shard(
        service::storage_proxy& proxy,
        user_info target) {
    schema_ptr schema = get_user_metadata_schema(proxy);
    partition_key pk = make_user_pk(target.user_id);
    shared_ptr<cql3::selection::selection> selection;
    auto read_cmd = make_single_partition_cas_read_cmd(proxy, schema, selection);

    auto cas_req = seastar::make_shared<create_user_cas_request>(
        schema, std::move(selection), pk, target);

    const bool applied = co_await execute_single_partition_cas(
        proxy, schema, pk, std::move(read_cmd), cas_req);

    if (applied) {
        ulogger.debug("created user[{}] id={} role={}",
                target.user_id, target.id, user_role_to_string(target.role));
        co_return create_user_result{
            .status = create_user_status::created,
            .info = std::move(target),
        };
    }

    if (cas_req->existing()) {
        ulogger.debug("user[{}] already exists", target.user_id);
        co_return create_user_result{
            .status = create_user_status::already_exists,
            .info = *cas_req->existing(),
        };
    }

    co_return create_user_result{
        .status = create_user_status::unknown,
        .info = std::move(target),
    };
}

future<create_user_result> create_user(
        service::storage_proxy& proxy,
        const create_user_params& params,
        std::optional<smp_service_group> ssg) {
    const int64_t now = object_version_clock::now();
    user_info target{
        .user_id = params.user_id,
        .id = utils::make_random_uuid(),
        .display_name = params.display_name,
        .secret_key = params.secret_key,
        .email = params.email,
        .role = params.role,
        .status = user_status::active,
        .max_buckets = params.max_buckets,
        .creation_time = now,
        .update_time = now,
    };

    schema_ptr schema = get_user_metadata_schema(proxy);
    partition_key pk = make_user_pk(params.user_id);
    return invoke_on_cas_shard(
        proxy, schema, pk, ssg,
        [target = std::move(target)] (service::storage_proxy& local_proxy) mutable {
            return create_user_on_host_shard(local_proxy, std::move(target));
        });
}

} // namespace s3::internal
