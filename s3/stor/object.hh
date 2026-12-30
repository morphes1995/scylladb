#pragma once

#include <cstdint>
#include <vector>

#include <seastar/core/future.hh>
#include <seastar/core/sstring.hh>
#include <seastar/util/noncopyable_function.hh>

#include "cql3/selection/selection.hh"
#include "mutation/mutation_partition.hh"
#include "timestamp.hh"
#include "utils/UUID.hh"
#include "utils/fragmented_temporary_buffer.hh"
#include "utils/managed_bytes.hh"

class schema;

namespace service {
class storage_proxy;
}

namespace s3::stor {

// Callback invoked with the matching row and column selection.
using row_result_handler = seastar::noncopyable_function<void(
    const std::vector<managed_bytes_opt>& row,
    const cql3::selection::selection& selection)>;

// Callback invoked to populate cells of the newly created clustering row.
using row_mutation_handler = seastar::noncopyable_function<void(
    const schema& s,
    deletable_row& row,
    api::timestamp_type now)>;

// Queries the latest version row of an object. Returns false if the object does not exist.
seastar::future<bool> query_object(
    service::storage_proxy& proxy,
    const utils::UUID& bucket_id,
    const seastar::sstring& object,
    int32_t shard_count,
    const std::vector<seastar::sstring>& column_names, // Empty = wildcard (all columns)
    row_result_handler handle_row);

// Writes a new object metadata row at the specified version timestamp.
seastar::future<> mutate_object(
    service::storage_proxy& proxy,
    const utils::UUID& bucket_id,
    const seastar::sstring& object,
    int32_t shard_count,
    int64_t version,
    row_mutation_handler populate_row);

// Writes a new object metadata row directly as a frozen_mutation without building
// an intermediate unfrozen mutation, releasing `payload` right after serialization.
seastar::future<> put_object(
    service::storage_proxy& proxy,
    const utils::UUID& bucket_id,
    const seastar::sstring& object,
    int32_t shard_count,
    int64_t version,
    int32_t size,
    const seastar::sstring& etag,
    fragmented_temporary_buffer payload);

} // namespace s3::stor
