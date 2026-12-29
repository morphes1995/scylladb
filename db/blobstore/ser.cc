#include "ser.hh"

#include <algorithm>
#include <array>
#include <stdexcept>
#include <boost/variant/get.hpp>

namespace db {

namespace {

// IDL tagged-union type for atomic cells in `idl/mutation.idl.hh` (`column::c` arm 0).
// `unknown_variant_type` is appended by the IDL compiler for rolling-upgrade forward compatibility.
using atomic_cell_variant = boost::variant<
    ::ser::live_cell_view,
    ::ser::expiring_cell_view,
    ::ser::dead_cell_view,
    ::ser::counter_cell_view,
    ::ser::unknown_variant_type>;

// IDL tagged-union type for CQL row liveness markers (`deletable_row::marker`).
// Tracks row existence from CQL `INSERT` / `INSERT USING TTL` independently of regular column cells.
using row_marker_variant = boost::variant<
    ::ser::live_marker_view,
    ::ser::expiring_marker_view,
    ::ser::dead_marker_view,
    ::ser::no_marker_view,
    ::ser::unknown_variant_type>;

// Re-emits a serialized `deletable_row::marker` view into the output row writer,
// preserving the original CQL row liveness marker semantics.
template <typename Output>
::ser::after_deletable_row__marker<Output> write_row_marker_view(
        ::ser::after_deletable_row__key<Output>&& mw,
        const row_marker_variant& rmv) {
    if (auto* lmv = boost::get<::ser::live_marker_view>(&rmv)) {
        return std::move(mw).start_marker_live_marker()
            .write_created_at(lmv->created_at())
            .end_live_marker();
    }
    if (auto* emv = boost::get<::ser::expiring_marker_view>(&rmv)) {
        return std::move(mw).start_marker_expiring_marker()
            .start_lm()
                .write_created_at(emv->lm().created_at())
            .end_lm()
            .write_ttl(emv->ttl())
            .write_expiry(emv->expiry())
            .end_expiring_marker();
    }
    if (auto* dmv = boost::get<::ser::dead_marker_view>(&rmv)) {
        return std::move(mw).start_marker_dead_marker()
            .write_tomb(tombstone(dmv->tomb()))
            .end_dead_marker();
    }
    if (boost::get<::ser::no_marker_view>(&rmv)) {
        return std::move(mw).start_marker_no_marker()
            .end_no_marker();
    }
    throw std::runtime_error("Trying to deserialize unknown row marker type");
}

// Serializes a replacement metadata column (`inlined`, `blob_id`, or `offset`) directly
// as an IDL `column` frame, inheriting the extracted payload cell's timestamp and optional TTL.
template <typename ColumnsWriter>
void write_replacement_atomic_column(
        ColumnsWriter& cols_writer,
        column_id id,
        api::timestamp_type ts,
        const std::optional<std::pair<gc_clock::duration, gc_clock::time_point>>& ttl_expiry,
        bytes_view value) {
    auto cw = cols_writer.add().write_id(id).start_c_variant();
    if (ttl_expiry) {
        std::move(cw).start_variant_expiring_cell()
            .write_ttl(ttl_expiry->first)
            .write_expiry(ttl_expiry->second)
            .start_c()
                .write_created_at(ts)
                .write_value(value)
            .end_c()
            .end_expiring_cell()
            .end_variant()
            .end_column();
    } else {
        std::move(cw).start_variant_live_cell()
            .write_created_at(ts)
            .write_value(value)
            .end_live_cell()
            .end_variant()
            .end_column();
    }
}

} // anonymous namespace

std::optional<serialized_live_cell_data> try_read_live_atomic_cell(::ser::column_view cv) {
    // Outer variant distinguishes atomic cells (`atomic_cell_variant`) from `collection_cell_view`.
    auto cell = cv.c();
    auto* acv = boost::get<atomic_cell_variant>(&cell);
    if (!acv) {
        return std::nullopt;
    }
    // `value().view()` returns a zero-copy `buffer_view` into the underlying `bytes_ostream` chunks.
    if (auto* lcv = boost::get<::ser::live_cell_view>(acv)) {
        return serialized_live_cell_data{
            .value = lcv->value().view(),
            .ts = lcv->created_at(),
            .ttl_expiry = std::nullopt,
        };
    }
    if (auto* ecv = boost::get<::ser::expiring_cell_view>(acv)) {
        auto inner = ecv->c();
        return serialized_live_cell_data{
            .value = inner.value().view(),
            .ts = inner.created_at(),
            .ttl_expiry = std::pair{ecv->ttl(), ecv->expiry()},
        };
    }
    // Dead cells (`dead_cell_view`) and counters (`counter_cell_view`) carry no live payload.
    return std::nullopt;
}

frozen_mutation rebuild_extracted_frozen_mutation(
        partition_key_view key,
        const ::ser::mutation_view& mv,
        const ::ser::mutation_partition_view& mpv,
        const object_meta_columns& cols,
        std::span<const extracted_row_info> extracted_rows) {
    partition_key pk(key);
    // Default initial chunk is 512B, enough to hold the stripped metadata-only mutation in a single chunk.
    bytes_ostream out_bytes;
    ::ser::writer_of_mutation<bytes_ostream> wom(out_bytes);
    std::move(wom)
        .write_table_id(mv.table_id())
        .write_schema_version(mv.schema_version())
        .write_key(pk)
        .partition([&] (auto mp_writer) {
            // Copy partition tombstone and static row columns verbatim from their serialized views.
            auto srow_cols = std::move(mp_writer)
                .write_tomb(tombstone(mpv.tomb()))
                .start_static_row()
                .start_columns();
            for (auto cv : mpv.static_row().columns()) {
                srow_cols.add(cv);
            }

            // Copy range tombstones verbatim.
            auto rts_writer = std::move(srow_cols)
                .end_columns()
                .end_static_row()
                .start_range_tombstones();
            for (auto rt : mpv.range_tombstones()) {
                rts_writer.add(rt);
            }

            auto rows_writer = std::move(rts_writer)
                .end_range_tombstones()
                .start_rows();

            size_t ext_idx = 0;
            size_t cur_row_idx = 0;
            for (auto cr : mpv.rows()) {
                const size_t idx = cur_row_idx++;
                // Rows without an extracted payload are copied raw in a single stream slice copy.
                if (ext_idx >= extracted_rows.size() || extracted_rows[ext_idx].row_index != idx) {
                    rows_writer.add(cr);
                    continue;
                }

                const auto& extracted_row = extracted_rows[ext_idx++];
                struct replacement_col {
                    column_id id;
                    bytes value;
                };
                // Prepare replacement blob pointer columns (`inlined = false`, `blob_id`, `offset`)
                // and sort by `column_id` because Scylla's `row` wire format requires ascending column IDs.
                std::array<replacement_col, 3> replacements{{
                    {cols.inlined->id, cols.inlined->type->decompose(false)},
                    {cols.blob_id->id, cols.blob_id->type->decompose(int64_t(extracted_row.pos.blob_id))},
                    {cols.offset->id,  cols.offset->type->decompose(int64_t(extracted_row.pos.offset))},
                }};
                std::ranges::sort(replacements, {}, &replacement_col::id);

                auto marker_writer = rows_writer.add().write_key(cr.key());
                auto cols_writer = write_row_marker_view(std::move(marker_writer), cr.marker())
                    .write_deleted_at(tombstone(cr.deleted_at()))
                    .start_cells()
                    .start_columns();

                // Merge sorted `replacements` with existing row columns (also sorted by `column_id`),
                // dropping `payload` and any stale `inlined`/`blob_id`/`offset` cells while copying
                // all other columns (`size`, `etag`, collections, etc.) without deserializing them.
                size_t replaced_col_idx = 0;
                for (auto cv : cr.cells().columns()) {
                    column_id cid = cv.id();
                    // To keep the strictly ascending column_id order, before writing the current input column cid,
                    // write every pending replacement column whose id < cid
                    while (replaced_col_idx < replacements.size() && replacements[replaced_col_idx].id < cid) {
                        write_replacement_atomic_column(cols_writer,
                                                        replacements[replaced_col_idx].id,
                                                        extracted_row.ts,
                                                        extracted_row.ttl_expiry,
                                                        replacements[replaced_col_idx].value);
                        ++replaced_col_idx;
                    }

                    if (cid == cols.payload->id || cid == cols.inlined->id || cid == cols.blob_id->id || cid == cols.offset->id) {
                        // Drop payload and stale payload position pointer cells
                        continue;
                    }
                    // Copy all other columns (etag, size, user metadata, etc.) directly
                    // as raw serialized bytes without deserializing them
                    cols_writer.add(cv);
                }
                // Flush any remaining replacement columns whose column_id is greater than all input columns
                while (replaced_col_idx < replacements.size()) {
                    write_replacement_atomic_column(cols_writer,
                                                    replacements[replaced_col_idx].id,
                                                    extracted_row.ts,
                                                    extracted_row.ttl_expiry,
                                                    replacements[replaced_col_idx].value);
                    ++replaced_col_idx;
                }

                std::move(cols_writer)
                    .end_columns()
                    .end_cells()
                    .write_shadowable_deleted_at(tombstone(cr.shadowable_deleted_at()))
                    .end_deletable_row();
            }

            std::move(rows_writer).end_rows().end_mutation_partition();
        })
        .end_mutation();

    return frozen_mutation(std::move(out_bytes), std::move(pk));
}

} // namespace db
