#pragma once

#include <optional>
#include <span>
#include <utility>

#include "bytes_ostream.hh"
#include "gc_clock.hh"
#include "idl/mutation.dist.hh"
#include "idl/mutation.dist.impl.hh"
#include "mutation/frozen_mutation.hh"
#include "payload_info.hh"
#include "serializer.hh"
#include "timestamp.hh"

namespace db {

// Zero-copy IDL helpers for inspecting serialized cells inside a frozen_mutation
// and rebuilding a metadata-only frozen_mutation without unfreezing to `mutation`.

// Non-owning fragmented view pointing directly into `frozen_mutation::representation()` chunks.
using serialized_bytes_view = ::ser::buffer_view<bytes_ostream::fragment_iterator>;

// Zero-copy value view and liveness metadata decoded from a serialized atomic cell.
struct serialized_live_cell_data {
    serialized_bytes_view value{bytes_view{}};
    api::timestamp_type ts = api::missing_timestamp;
    // Present only when the cell was serialized with a CQL TTL (`ser::expiring_cell_view`).
    std::optional<std::pair<gc_clock::duration, gc_clock::time_point>> ttl_expiry;
};

// Metadata for a clustering row whose inlined payload was extracted to blobstore.
struct extracted_row_info {
    size_t row_index; // 0-based index of the row within `mpv.rows()`
    payload_pos pos;  // Destination (blob_id, offset) in blobstore
    api::timestamp_type ts;
    std::optional<std::pair<gc_clock::duration, gc_clock::time_point>> ttl_expiry;
};

// Inspects a serialized column frame. Returns its zero-copy value view and timestamp/TTL if it is a live or expiring atomic cell;
// returns std::nullopt for dead, counter, or collection cells.
std::optional<serialized_live_cell_data> try_read_live_atomic_cell(::ser::column_view cv);

// Rebuilds a `frozen_mutation` directly from serialized IDL views after payload extraction.
// Unextracted rows and columns are copied verbatim from their serialized stream slices;
// extracted rows (`extracted_rows`, ordered by `row_index`) have `payload` omitted and
// `{inlined = false, blob_id, offset}` written in ascending `column_id` order.
frozen_mutation rebuild_extracted_frozen_mutation(
    partition_key_view key,
    const ::ser::mutation_view& mv,
    const ::ser::mutation_partition_view& mpv,
    const object_meta_columns& cols,
    std::span<const extracted_row_info> extracted_rows);

} // namespace db
