/*
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

#pragma once

#include <seastar/core/future.hh>
#include <seastar/core/sharded.hh>

#include "data_dictionary/data_dictionary.hh"
#include "schema/schema_fwd.hh"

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

namespace s3::internal {

inline constexpr auto KEYSPACE_NAME = "s3";
inline constexpr auto OBJECT_METADATA_TABLE = "object_metadata";
inline constexpr auto OBJECT_META_TABLE_COMMENT = "s3_object_meta_table";
inline constexpr auto BUCKET_METADATA_TABLE = "bucket_metadata";
inline constexpr auto BUCKET_META_TABLE_COMMENT = "s3_bucket_meta_table";
inline constexpr auto USER_METADATA_TABLE = "user_metadata";
inline constexpr auto USER_META_TABLE_COMMENT = "s3_user_meta_table";

schema_ptr object_metadata_schema();
schema_ptr bucket_metadata_schema();
schema_ptr user_metadata_schema();
seastar::future<> maybe_create_keyspace(
        seastar::sharded<service::storage_proxy>& proxy,
        data_dictionary::database db,
        seastar::sharded<service::migration_manager>& mm,
        const db::config& cfg,
        seastar::sharded<gms::gossiper>& g);

} // namespace s3::internal
