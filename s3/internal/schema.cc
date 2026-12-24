/*
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

#include "s3/internal/schema.hh"

#include <map>
#include <vector>

#include <fmt/format.h>
#include <seastar/core/coroutine.hh>

#include "cql3/statements/ks_prop_defs.hh"
#include "data_dictionary/keyspace_metadata.hh"
#include "db/config.hh"
#include "db/system_keyspace.hh"
#include "gms/gossiper.hh"
#include "log.hh"
#include "schema/schema.hh"
#include "schema/schema_builder.hh"
#include "service/migration_manager.hh"
#include "service/storage_proxy.hh"
#include "types/types.hh"
#include "utils/assert.hh"

using namespace seastar;

namespace s3::internal {

static logging::logger ks_logger("s3_schema");

schema_ptr object_metadata_schema() {
    static thread_local auto schema = [] {
        auto id = generate_legacy_id(KEYSPACE_NAME, OBJECT_METADATA_TABLE);
        schema_builder builder(KEYSPACE_NAME, OBJECT_METADATA_TABLE, std::make_optional(id));
        builder.with_column("bucket_id", uuid_type, column_kind::partition_key);
        builder.with_column("shard", int32_type, column_kind::partition_key);
        builder.with_column("object", utf8_type, column_kind::clustering_key);
        builder.with_column("time", reversed_type_impl::get_instance(long_type), column_kind::clustering_key);
        builder.with_column("size", int32_type);
        builder.with_column("etag", utf8_type);
        builder.with_column("payload", bytes_type);
        builder.with_column("inlined", boolean_type);
        builder.with_column("blob_id", long_type);
        builder.with_column("offset", long_type);
        builder.set_comment(OBJECT_META_TABLE_COMMENT);
        builder.with_version(db::system_keyspace::generate_schema_version(id));
        return builder.build();
    }();
    return schema;
}

schema_ptr bucket_metadata_schema() {
    static thread_local auto schema = [] {
        auto id = generate_legacy_id(KEYSPACE_NAME, BUCKET_METADATA_TABLE);
        schema_builder builder(KEYSPACE_NAME, BUCKET_METADATA_TABLE, std::make_optional(id));
        builder.with_column("bucket", utf8_type, column_kind::partition_key);
        builder.with_column("bucket_id", uuid_type);
        builder.with_column("creation_time", long_type);
        builder.with_column("owner", utf8_type);
        builder.with_column("region", utf8_type);
        builder.with_column("shard_count", int32_type);
        builder.with_column("status", short_type);
        builder.set_comment(BUCKET_META_TABLE_COMMENT);
        builder.with_version(db::system_keyspace::generate_schema_version(id));
        return builder.build();
    }();
    return schema;
}

schema_ptr user_metadata_schema() {
    static thread_local auto schema = [] {
        auto id = generate_legacy_id(KEYSPACE_NAME, USER_METADATA_TABLE);
        schema_builder builder(KEYSPACE_NAME, USER_METADATA_TABLE, std::make_optional(id));
        builder.with_column("user_id", utf8_type, column_kind::partition_key); /* used as access key */
        builder.with_column("user_uuid", uuid_type);
        builder.with_column("display_name", utf8_type);
        builder.with_column("secret_key", utf8_type);
        builder.with_column("email", utf8_type);
        builder.with_column("role", short_type);
        builder.with_column("status", short_type);
        builder.with_column("max_buckets", int32_type);
        builder.with_column("creation_time", long_type);
        builder.with_column("update_time", long_type);
        builder.set_comment(USER_META_TABLE_COMMENT);
        builder.with_version(db::system_keyspace::generate_schema_version(id));
        return builder.build();
    }();
    return schema;
}

static bool has_all_s3_schemas(data_dictionary::database db) {
    return db.has_keyspace(KEYSPACE_NAME)
            && db.has_schema(KEYSPACE_NAME, OBJECT_METADATA_TABLE)
            && db.has_schema(KEYSPACE_NAME, BUCKET_METADATA_TABLE)
            && db.has_schema(KEYSPACE_NAME, USER_METADATA_TABLE);
}

static future<> create_keyspace_if_not_exists_impl(
        seastar::sharded<service::storage_proxy>& proxy,
        data_dictionary::database db,
        seastar::sharded<service::migration_manager>& mm,
        const db::config& config,
        int default_replication_factor) {
    SCYLLA_ASSERT(this_shard_id() == 0);
    auto keyspace_replication_strategy_options = config.s3_keyspace_replication_strategy_options();
    if (!keyspace_replication_strategy_options.contains("class")) {
        keyspace_replication_strategy_options["class"] = "SimpleStrategy";
        keyspace_replication_strategy_options["replication_factor"] = fmt::format("{}", default_replication_factor);
        if (default_replication_factor < 3) {
            ks_logger.warn("Creating keyspace for s3 with unsafe replication factor {}.", default_replication_factor);
        }
    }

    auto& mml = mm.local();

    while (true) {
        if (has_all_s3_schemas(db)) {
            ks_logger.info("S3 schema is already created");
            co_return;
        }

        auto group0_guard = co_await mml.start_group0_operation();
        auto ts = group0_guard.write_timestamp();

        // Re-check after the Group 0 read barrier in case a peer node already committed the schema in race.
        if (has_all_s3_schemas(db)) {
            ks_logger.info("S3 schema is already created");
            co_return;
        }

        lw_shared_ptr<data_dictionary::keyspace_metadata> ksm;
        std::vector<mutation> mutations;
        if (!db.has_keyspace(KEYSPACE_NAME)) {
            auto tm = proxy.local().get_token_metadata_ptr();
            cql3::statements::ks_prop_defs attrs;
            attrs.add_property(cql3::statements::ks_prop_defs::KW_DURABLE_WRITES, "true");
            std::map<sstring, sstring> replication_properties;
            for (auto&& option : keyspace_replication_strategy_options) {
                replication_properties.emplace(option.first, option.second);
            }
            attrs.add_property(cql3::statements::ks_prop_defs::KW_REPLICATION, replication_properties);
            // LWT (storage_proxy::cas) for s3.bucket_metadata requires tablets disabled.
            attrs.add_property(cql3::statements::ks_prop_defs::KW_TABLETS, std::map<sstring, sstring>{{"enabled", "false"}});
            attrs.validate();

            ksm = attrs.as_ks_metadata(KEYSPACE_NAME, *tm, proxy.local().features());
            ks_logger.info("Create keyspace {} for s3.", KEYSPACE_NAME);
            mutations = service::prepare_new_keyspace_announcement(db.real_database(), ksm, ts);
        } else {
            ksm = db.find_keyspace(KEYSPACE_NAME).metadata();
        }
        if (!db.has_schema(KEYSPACE_NAME, OBJECT_METADATA_TABLE)) {
            ks_logger.info("Create table {}.{} for s3.", KEYSPACE_NAME, OBJECT_METADATA_TABLE);
            co_await service::prepare_new_column_family_announcement(
                    mutations, proxy.local(), *ksm, object_metadata_schema(), ts);
        }
        if (!db.has_schema(KEYSPACE_NAME, BUCKET_METADATA_TABLE)) {
            ks_logger.info("Create table {}.{} for s3.", KEYSPACE_NAME, BUCKET_METADATA_TABLE);
            co_await service::prepare_new_column_family_announcement(
                    mutations, proxy.local(), *ksm, bucket_metadata_schema(), ts);
        }
        if (!db.has_schema(KEYSPACE_NAME, USER_METADATA_TABLE)) {
            ks_logger.info("Create table {}.{} for s3.", KEYSPACE_NAME, USER_METADATA_TABLE);
            co_await service::prepare_new_column_family_announcement(
                    mutations, proxy.local(), *ksm, user_metadata_schema(), ts);
        }

        if (mutations.empty()) {
            co_return;
        }

        try {
            co_return co_await mml.announce(
                    std::move(mutations),
                    std::move(group0_guard),
                    "s3 schema: create default keyspace and metadata tables for s3");
        } catch (service::group0_concurrent_modification&) {
            // Another Group 0 operation was committed by the Raft leader ahead of us
            // after we acquired group0_guard. During local apply(), our prev_state_id
            // did not match the latest state ID in system.group0_history, so the state
            // machine skipped our mutations (our new_group0_state_id was not recorded),
            // causing add_entry() to throw group0_concurrent_modification.
            // Loop back to re-check if a peer already created the s3 schema (and exit),
            // or acquire a fresh guard with the new state ID and retry if an unrelated
            // Group 0 change won the race.
            ks_logger.warn("Concurrent operation detected while creating s3 schema, retrying.");
        }
    }
}

future<> maybe_create_keyspace(
        seastar::sharded<service::storage_proxy>& proxy,
        data_dictionary::database db,
        seastar::sharded<service::migration_manager>& mm,
        const db::config& config,
        seastar::sharded<gms::gossiper>& gossiper) {
    auto live_endpoint_count = gossiper.local().get_up_endpoint_count();
    int default_replication_factor = 3;
    if (live_endpoint_count < default_replication_factor) {
        default_replication_factor = 1;
    }
    return create_keyspace_if_not_exists_impl(proxy, db, mm, config, default_replication_factor);
}

} // namespace s3::internal
