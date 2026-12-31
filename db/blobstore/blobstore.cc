#include "blobstore.hh"
#include <seastar/core/coroutine.hh>
#include <seastar/core/fstream.hh>
#include <seastar/core/future-util.hh>
#include <seastar/core/on_internal_error.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/sleep.hh>

#include <boost/regex.hpp>
#include <boost/range/adaptor/map.hpp>
#include <boost/range/adaptor/reversed.hpp>

#include "blob_file_impl.hh"
#include "ser.hh"
#include "utils/disk-error-handler.hh"
#include "utils/runtime.hh"
#include "checked-file-impl.hh"
#include "log.hh"
#include "errors.hh"

using namespace seastar;
using namespace std::chrono_literals;
static logging::logger bslogger("blobstore");

const std::string db::blob_descriptor::SEPARATOR("-");
const std::string db::blob_descriptor::FILENAME_PREFIX("Blob" + SEPARATOR);
const std::string db::blob_descriptor::SUFFIX(".data");
const std::string db::blob_descriptor::SYNC_SUFFIX(".sync.data");

//Ex: Blob-12345.log
static const boost::regex filename_match(db::blob_descriptor::FILENAME_PREFIX + "(\\d+)" + db::blob_descriptor::SUFFIX);
static const boost::regex sync_write_filename_match(db::blob_descriptor::FILENAME_PREFIX + "(\\d+)" + db::blob_descriptor::SYNC_SUFFIX);
db::blob_descriptor::blob_descriptor(const std::string& filename){
    boost::smatch m;
    auto cbegin = filename.cbegin();

    if(boost::regex_match(cbegin, filename.cend(), m, filename_match)){
        blob_id_type id = std::stoull(m[1].str());
        _id = id;
        _sync_write = false;
    }else if (boost::regex_match(cbegin, filename.cend(), m, sync_write_filename_match)){
        blob_id_type id = std::stoull(m[1].str());
        _id = id;
        _sync_write = true;
    }else{
        throw std::domain_error("Cannot parse the name of blob file: " + filename);
    }
}

sstring db::blob_descriptor::filename() const {
    return FILENAME_PREFIX
           + std::to_string(_id)
           + ( _sync_write ? SYNC_SUFFIX : SUFFIX );
}

db::blobstore_config db::blobstore_config::from_db_config(const db::config& cfg,  seastar::scheduling_group sg){
    db::blobstore_config c;
    c.blobstore_dir_location = cfg.blobstore_directory();
    c.blob_size_in_mb = cfg.blob_size_mb();
    c.blob_writer_buffer_size = cfg.blob_writer_buffer_size();
    c.blob_writer_buffer_write_behind = cfg.blob_writer_buffer_write_behind();
    c.max_reserve_blobs = cfg.max_reserve_blobs();
    c.blob_reserve_sched_group = std::move(sg);

    c.debug_omit_payload_dma_write = cfg.debug_omit_payload_dma_write();
    c.debug_omit_payload_flush = cfg.debug_omit_payload_flush();
    c.max_active_blob_flushes = cfg.max_active_blob_flushes();
    return c;
}

db::blobstore::blobstore(blobstore_config &&cfg):
    _cfg(std::move(cfg))
    ,_blob_create_semaphore(1)
    ,_buffered_writer(this)
    ,_reserved_sync_write_blobs(cfg.max_reserve_blobs)
    ,_sync_write_blobs_reserver(make_ready_future<>())
    ,_active_blob_flush_semaphore(_cfg.max_active_blob_flushes)
{
    _dma_buffer_pool.reserve(max_pooled_dma_buffers);
}

db::blobstore::~blobstore() {
    if (_initialized && !is_shutdown()) {
        on_internal_error_noexcept(bslogger, "blobstore destroyed without calling shutdown()");
    }
}

future<> db::blobstore::init(){
    _initialized = true;
    std::exception_ptr init_ex;
    try {
        auto descs = co_await list_blobs(_cfg.blobstore_dir_location);
        blob_id_type base_id = 0;
        for(auto& desc : descs) {
            // only open blobs belong to this shard
            // prerequisite: keep the shard number unchanged when scylla restart !,
            // todo : blob data resharding when cpu count change ?
            if((desc.id() >> max_base_bits) != this_shard_id()){
                continue;
            }
            auto open_flags = open_flags::rw;
            if(desc.sync_write()){
                open_flags = open_flags | open_flags::dsync;
            }

            auto path = _cfg.blobstore_dir_location + "/" + desc.filename();
            auto stat = co_await file_stat(path, follow_symlink::no);
            auto f = co_await open_file_dma(path, open_flags);
            auto align = f.disk_write_dma_alignment();
            blob_ptr blob_p= make_shared<blob>(this, std::move(f), desc, align, stat.size);
            if(desc.sync_write()){
                _sync_write_blobs[desc.id()] = blob_p;
            }else{
                _blobs[desc.id()] = blob_p;
            }
            bslogger.debug("open blob: {}, size {}, allocated_size {}, alignment {}", desc.filename(), stat.size, stat.allocated_size, align);

            base_id = std::max(base_id, desc.id() & base_mask);
        }

        co_await init_blobs_status(_sync_write_blobs, true);
        co_await init_blobs_status(_blobs, false);

        // base blob_id : [shard_id | ts_base_id]
        blob_id = ( blob_id_type(this_shard_id()) << max_base_bits ) | base_id;

        // start background task in lower priority to reserve sync write blobs in low priority
        _sync_write_blobs_reserver = with_scheduling_group(_cfg.blob_reserve_sched_group,
                                                           [this] { return reserve_sync_write_blobs(); });

        bslogger.info("blobs init finished. there are "
                      " {} sync-write-blobs,"
                      " {} non-sync-write-blobs,"
                      " {} reserved sync-write-blobs,"
                      " blob_id {}, ts_base_id {} ",
                      _sync_write_blobs.size(), _blobs.size(), _reserved_sync_write_blobs.size(),
                      blob_id, base_id);

        // init blob_buffered_writer
        co_await _buffered_writer.init();
    } catch (...) {
        init_ex = std::current_exception();
    }

    if (init_ex) {
        co_await shutdown();
        std::rethrow_exception(std::move(init_ex));
    }
}

future<> db::blobstore::flush() {
    auto gh = _gate.try_hold();
    if (!gh) {
        // blobstore is shuting down, since do_shutdown() is flushing and closing all blobs anyway,
        // we just return as a harmless no-op
        co_return;
    }

    std::vector<blob_ptr> blobs_to_flush;
    // Blobs are created in monotonic ID order. Scan backwards from the tail and stop
    // at the first blob that is already sealed and has no in-flight/unflushed writes
    // (a sync blob may be marked _sealed in is_still_writing() while its last append/flush is still running).
    for (auto it = _sync_write_blobs.rbegin(); it != _sync_write_blobs.rend(); ++it) {
        auto& b = it->second;
        if (b->sealed() && !b->needs_flush()) {
            break;
        }
        blobs_to_flush.push_back(b);
    }

    // Non-sync blobs are rotated serially by blob_buffered_writer::finish() after flushing,
    // so only the tail blob can ever be unsealed or have unflushed data.
    if (!_blobs.empty()) {
        auto& last = _blobs.rbegin()->second;
        if (!last->sealed() || last->needs_flush()) {
            blobs_to_flush.push_back(last);
        }
    }

    for (auto& b : blobs_to_flush) {
        co_await b->flush();
    }
}

future<> db::blobstore::shutdown() {
    if (!_shutdown_promise) {
        _shutdown_promise.emplace();
        bslogger.info("Shutting down blobstore");
        std::exception_ptr ex;
        try {
            co_await do_shutdown();
        } catch (...) {
            ex = std::current_exception();
            bslogger.error("Error during blobstore shutdown: {}", ex);
        }
        if (ex) {
            _shutdown_promise->set_exception(ex);
        } else {
            _shutdown_promise->set_value();
        }
        bslogger.info("Shutting down blobstore complete");
    }
    co_await _shutdown_promise->get_shared_future();
}

future<> db::blobstore::do_shutdown() {
    // Close the gate first: rejects new external calls with gate_closed_exception
    // while allowing already in-flight operations to finish cleanly.
    auto gate_close_fut = _gate.close();

    // Pop queued reserved blobs before calling queue::abort(), because queue::abort()
    // destroys queued elements without closing their underlying seastar::file handles.
    std::vector<blob_ptr> reserved_to_close;
    reserved_to_close.reserve(_reserved_sync_write_blobs.size());
    while (!_reserved_sync_write_blobs.empty()) {
        reserved_to_close.push_back(_reserved_sync_write_blobs.pop());
    }
    // Wake up any fiber blocked on an empty/full reserve queue.
    _reserved_sync_write_blobs.abort(std::make_exception_ptr(seastar::gate_closed_exception{}));
    if (_sync_write_blob_allocating) {
        // Wait for any sync write blob allocation future to settle.
        co_await _sync_write_blob_allocating->get_future().handle_exception([](auto) {});
    }

    // Wait for all active gate holders to exit.
    co_await std::move(gate_close_fut);

    try {
        // Wait for background sync blob reserver fiber to quit.
        co_await std::move(_sync_write_blobs_reserver);
    } catch (...) {
        bslogger.warn("Background sync blob reserver exited with error during shutdown: {}", std::current_exception());
    }

    // Flush and close buffered writer before closing underlying non-sync blob files.
    co_await _buffered_writer.close();

    // close all reserved blob files, sync write blob files, non-sync write blob files gracefully
    for (auto& b : reserved_to_close) {
        co_await b->close();
    }
    auto sync_blobs = std::exchange(_sync_write_blobs, {});
    for (auto& [id, b] : sync_blobs) {
        co_await b->close();
    }
    auto non_sync_blobs = std::exchange(_blobs, {});
    for (auto& [id, b] : non_sync_blobs) {
        co_await b->close();
    }

    _dma_buffer_pool.clear();
}


future<>
db::blobstore::init_blobs_status(std::map<blob_id_type, blob_ptr>& blobs, bool synced){
    if(blobs.empty()){
        co_return;
    }

    std::map<blob_id_type, blob_ptr>::iterator may_half_full_blob_it;
    if(!synced){
        // 1.1 for non-sync-write blob, only the last one may be half-full
        may_half_full_blob_it = std::prev(blobs.end());
    }else{
        // 1.2 for sync-write blob, because of reserved blobs, we need find which one is half full
        auto may_half_full_blob_id = co_await find_may_half_full_blob(blobs);
        may_half_full_blob_it = blobs.find(may_half_full_blob_id);
        // move all blobs next may_half_full_blob from _sync_write_blobs to _reserved_sync_write_blobs
        for (auto it = std::next(may_half_full_blob_it); it != blobs.end(); ++it) {
            if (_reserved_sync_write_blobs.full() || !_reserved_sync_write_blobs.push(std::move(it->second))) {
                auto extra_blob = std::move(it->second);
                auto path = _cfg.blobstore_dir_location + "/" + extra_blob->name();
                bslogger.info("Removing extra unused reserved sync blob {} , because exceeding max_reserve_blobs ({})",
                              extra_blob->name(), _cfg.max_reserve_blobs);
                co_await extra_blob->close();
                co_await remove_file(path).handle_exception([path](std::exception_ptr ep) {
                    bslogger.warn("Failed to remove extra reserved blob {}: {}", path, ep);
                });
            }
        }
        blobs.erase(std::next(may_half_full_blob_it), blobs.end());
    }

    // 2 probe the may_half_full_blob real file pos
    auto& may_half_full_blob = may_half_full_blob_it->second;
    auto file_pos = co_await may_half_full_blob->probe_actual_file_position(synced);
    SCYLLA_ASSERT( file_pos % may_half_full_blob->get_alignment() == 0);

    if (!synced && file_pos < may_half_full_blob->get_max_size()) {
        // Punch out any uncommitted flush data beyond the last flush_marker so
        // stale bytes cannot confuse subsequent startup probes and blocks are reclaimed.
        auto f = may_half_full_blob->get_backed_file();
        co_await f.truncate(file_pos);
        co_await f.truncate(may_half_full_blob->get_max_size());
        co_await f.flush();
    }

    may_half_full_blob->set_file_pos(file_pos);
    may_half_full_blob->mark_flushed();
    if(may_half_full_blob->get_max_size() <= file_pos){
        may_half_full_blob->set_sealed();
    }

    // 3 set all blob before may_half_full_blob sealed
    for (auto it = blobs.begin(); it != may_half_full_blob_it; ++it) {
        it->second->set_file_pos(it->second->get_max_size());
        it->second->mark_flushed();
        it->second->set_sealed();
    }

    bslogger.debug("----------------------{} blobs info ----------------------", synced ? "sync write" : "");
    for (auto it = blobs.begin(); it != blobs.end(); ++it) {
        bslogger.debug("blob {} max_size {}, file pos {}, sealed {}",
                      it->second->name(), it->second->get_max_size(), it->second->get_file_pos(), it->second->sealed());
    }

    co_return;
}

future<db::blob_id_type>
db::blobstore::find_may_half_full_blob(const std::map<blob_id_type, blob_ptr>& blobs){
    for (auto it = std::prev(blobs.end()); it != blobs.begin(); --it) {
        auto res = co_await it->second->has_valid_header();
        if(res){
            co_return it->first;
        }
        bslogger.debug("{} not has valid header", it->second->name());
    }

    co_return blobs.begin()->first;
}


template <typename Append>
future<std::optional<bool>> db::blobstore::extract_and_append_payload(const schema& schema, row& row,
        size_t threshold, Append append) {
    object_meta_columns cols(schema);

    if (!read_cell_value<bool>(row, cols.inlined, *boolean_type)) {
        bslogger.debug("before add_payload to blobstore, payload is not inlined, skip");
        co_return false;
    }

    atomic_cell_view payload_cv = row.cell_at(cols.payload->id).as_atomic_cell(*cols.payload);
    bslogger.debug("before append_payload, cf: {} payload size: {}, threshold {}",
                   schema.cf_name(), payload_cv.value_size(), threshold);

    if (payload_cv.value_size() < threshold || payload_cv.value_size() == 0) {
        bslogger.debug("payload is too small ({} <= {}), skip add to blobstore.",
                       payload_cv.value_size(), threshold);
        co_return false;
    }

    // Flush payload to blobstore and get storage coordinates
    auto pos = co_await append(payload_cv.value(), payload_cv.value_size());
    bslogger.debug("payload flushed to blob {}, offset {}", pos.blob_id, pos.offset);

    api::timestamp_type ts = payload_cv.timestamp();
    // Replace inlined payload with blob pointer metadata
    remove_columns(row, {cols.payload->id, cols.inlined->id});
    set_live_cell(row, cols.inlined, ts, cols.inlined->type->decompose(false));
    set_live_cell(row, cols.blob_id, ts, cols.blob_id->type->decompose(int64_t(pos.blob_id)));
    set_live_cell(row, cols.offset,  ts, cols.offset->type->decompose(int64_t(pos.offset)));

    co_return true;
}

future<>
db::blobstore::read_payload(const schema& schema, row& row) {
    auto gh = _gate.hold();
    object_meta_columns cols(schema);

    if (read_cell_value<bool>(row, cols.inlined, *boolean_type)) {
        co_return;
    }

    int64_t blob_id = read_cell_value<int64_t>(row, cols.blob_id, *long_type);
    int64_t offset  = read_cell_value<int64_t>(row, cols.offset,  *long_type);
    int32_t size    = read_cell_value<int32_t>(row, cols.size,    *int32_type);

    auto ts = row.cell_at(cols.inlined->id).as_atomic_cell(*cols.inlined).timestamp();
    auto payload_buf = co_await read_payload(blob_id, offset, size);

    // Replace external blob reference with inlined payload data
    remove_columns(row, {cols.payload->id, cols.inlined->id});
    set_live_cell(row, cols.inlined, ts, cols.inlined->type->decompose(true));
    set_live_cell(row, cols.payload, ts, fragmented_temporary_buffer::view(payload_buf));
}

future<std::optional<frozen_mutation>>
db::blobstore::extract_payload_before_commitlog(const schema& schema, const frozen_mutation& fm, size_t threshold) {
    auto gh = _gate.hold();
    auto in = ser::as_input_stream(fm.representation());
    // only creates a cursor over the serialized frozen_mutation bytes
    // does not do the partition content deserialization
    auto mv = ser::deserialize(in, boost::type<ser::mutation_view>());
    check_schema_version(mv.schema_version(), schema);
    // cursor pointing solely to the <partition> section inside fm
    auto mpv = mv.partition();

    object_meta_columns cols(schema);
    std::vector<extracted_row_info> extracted_rows;

    size_t row_idx = 0;
    for (auto cr : mpv.rows()) {
        const size_t cur_idx = row_idx++;

        bool is_inlined = false;
        std::optional<serialized_live_cell_data> payload_cell;
        for (auto cv : cr.cells().columns()) {
            column_id cid = cv.id();
            if (cid == cols.inlined->id) {
                if (auto cell = try_read_live_atomic_cell(cv)) {
                    is_inlined = cell->value.with_linearized([] (bytes_view bv) {
                        return !bv.empty() && value_cast<bool>(boolean_type->deserialize(bv));
                    });
                }
            } else if (cid == cols.payload->id) {
                payload_cell = try_read_live_atomic_cell(cv);
            }
        }

        if (!is_inlined) {
            bslogger.debug("before add_payload to blobstore, payload is not inlined, skip");
            continue;
        }
        if (!payload_cell) {
            bslogger.warn("before add_payload to blobstore, inlined but not found payload, skip");
            continue;
        }

        const size_t payload_size = payload_cell->value.size_bytes();
        bslogger.debug("before append_payload, cf: {} actual payload size: {}, threshold {}",
                       schema.cf_name(), payload_size, threshold);

        auto b = co_await writing_sync_write_blob(payload_size);
        auto pos = co_await b->append(payload_cell->value, payload_size);
        bslogger.debug("payload appended to blob {}, offset {}", pos.blob_id, pos.offset);

        extracted_rows.push_back(extracted_row_info{
            .row_index = cur_idx,
            .pos = pos,
            .ts = payload_cell->ts,
            .ttl_expiry = payload_cell->ttl_expiry,
        });
    }

    if (extracted_rows.empty()) {
        // fm unchanged
        co_return std::nullopt;
    }

    // if payload extracted, rebuild the frozen mutation to return
    co_return rebuild_extracted_frozen_mutation(fm.key(), mv, mpv, cols, extracted_rows);
}

future<std::optional<bool>>
db::blobstore::add_payload_on_flush(const schema& schema, row& row,
        size_t threshold, lw_shared_ptr<payload_flush_state>& state) {
    auto gh = _gate.hold();
    co_return co_await extract_and_append_payload(schema, row, threshold, [this, &state](managed_bytes_view payload, size_t size) {
        return make_ready_future<payload_pos>(_buffered_writer.append_record(payload, size, state));
    });
}

future<> db::blobstore::begin_flush() {
    return _active_blob_flush_semaphore.wait();
}
void db::blobstore::end_flush() noexcept {
    _active_blob_flush_semaphore.signal();
}

void db::blobstore::finish(lw_shared_ptr<db::payload_flush_state> state){
    auto gh = _gate.hold();
    _buffered_writer.finish(state);
}

future<fragmented_temporary_buffer>
db::blobstore::read_payload(blob_id_type blob_id, blob_offset_type offset, int64_t size){
    bslogger.debug("mutation_querier, read payload from blob {}, offset {} , size {}", blob_id, offset, size);
    auto blob_it = _blobs.find(blob_id);
    auto sync_blob_it = _sync_write_blobs.find(blob_id);
    SCYLLA_ASSERT( blob_it != _blobs.end() ||  sync_blob_it != _sync_write_blobs.end());
    auto it = blob_it != _blobs.end() ? blob_it : sync_blob_it;

    auto payload = co_await it->second->read(offset, size_t(size));
    co_return payload;
}

future<db::blobstore::blob_ptr> db::blobstore::writing_blob(size_t size) {
    if (_blobs.empty() || !_blobs.rbegin()->second->is_still_writing(size)) {
        auto units = co_await get_units(_blob_create_semaphore, 1);
        // double check
        if (_blobs.empty() || !_blobs.rbegin()->second->is_still_writing(size)) {
            co_return co_await new_blob(false);
        }
    }
    co_return _blobs.rbegin()->second;
}

future<db::blobstore::blob_ptr> db::blobstore::writing_sync_write_blob(size_t size) {
    for (;;) {
        if (!_sync_write_blobs.empty() && _sync_write_blobs.rbegin()->second->is_still_writing(size)) {
            co_return _sync_write_blobs.rbegin()->second;
        }

        if (!_sync_write_blob_allocating) {
            auto f = new_blob(true);
            // must check that we are not already done.
            try {
                if (f.available()) {
                    // f resolved immediately
                    f.get(); // maybe force exception
                    continue;
                }
            } catch (const seastar::gate_closed_exception&) {
                throw;
            } catch (...) {
                bslogger.error("Failed to create new sync write blob : {}", std::current_exception());
                continue;
            }

            // consumer waiting on get_future() until
            // f resolved and _sync_write_blob_allocating set to nullopt
            _sync_write_blob_allocating.emplace(f.discard_result().finally([this] {
                _sync_write_blob_allocating = std::nullopt;
            }));
        }
        co_await _sync_write_blob_allocating->get_future();
    }
}

future<db::blobstore::blob_ptr> db::blobstore::new_blob(bool sync_write){
    if(!sync_write){
        blob_descriptor d(next_blob_id(), sync_write);
        size_t max_size = _cfg.blob_size_in_mb << 20;
        // open file without o_dsync, no need preallocate and zero-filled
        auto f = co_await open_file_dma(_cfg.blobstore_dir_location + "/" + d.filename(), open_flags::rw | open_flags::create);
        co_await f.truncate(max_size);
        auto size =co_await f.size();
        size_t align = f.disk_write_dma_alignment();
        blob_ptr blob_p= make_shared<blob>(this, std::move(f), d, align, max_size);
        _blobs[d.id()] = blob_p;
        bslogger.info("blob file {} opening without o_dsync created. alignment {}, max size {}, f.size {}",
                      d.filename(), align, max_size, size);
        co_return blob_p;
    }

    // obtain reserved writable sync write blob
    auto blob = co_await _reserved_sync_write_blobs.pop_eventually();
    bslogger.info("blob {} pushed to _sync_write_blobs", blob->name());
    _sync_write_blobs[blob->blob_id()] = blob;
    co_return blob;
}

future<> db::blobstore::reserve_sync_write_blobs() {
    while (!is_shutdown()) {
        try {
            co_await _reserved_sync_write_blobs.not_full();
        } catch (...) {
            break;
        }
        if (is_shutdown()) {
            break;
        }
        blob_ptr unused_blob;
        try {
            // todo when _reserved_sync_write_blobs reach low water mark , increase io priority , data among all shards may be not even
            // todo handle disk full error
            auto blob = co_await new_sync_write_blob();
            if (is_shutdown()) {
                unused_blob = std::move(blob);
            } else {
                auto blob_name = blob->name();
                if (!_reserved_sync_write_blobs.push(std::move(blob))) {
                    bslogger.error("blob reserve is full! Closing extra reserved blob {}", blob_name);
                    unused_blob = std::move(blob);
                } else {
                    bslogger.info("reserved blob {} created and pushed to _reserved_sync_write_blobs , curr count {}",
                                  blob_name, _reserved_sync_write_blobs.size());
                    continue;
                }
            }
        } catch (...) {
            bslogger.error("Exception in blob reservation: {}", std::current_exception());
        }

        if (unused_blob) {
            co_await unused_blob->close();
        }
    }
}

future<db::blobstore::blob_ptr> db::blobstore::new_sync_write_blob(){
    blob_descriptor d(next_blob_id(), true);
    size_t max_size = _cfg.blob_size_in_mb << 20;
    sstring final_path = _cfg.blobstore_dir_location + "/" + d.filename();
    sstring tmp_path = _cfg.blobstore_dir_location + "/." + d.filename() + ".tmp";

    file tmp_f;
    bool tmp_created = false;
    std::exception_ptr prealloc_ex;
    try {
        // Pre-allocate and zero-fill under a hidden temporary filename so a crash
        // or ENOSPC never leaves a half-created sync blob visible on startup.
        tmp_f = co_await open_file_dma(tmp_path, open_flags::rw | open_flags::create | open_flags::truncate);
        tmp_created = true;
        co_await tmp_f.allocate(0, max_size);
        size_t align = tmp_f.disk_write_dma_alignment();
        size_t buf_size = align_up<size_t>(16 * 1024, size_t(align));
        size_t rem = max_size;

        auto buf = temporary_buffer<char>::aligned(align, buf_size);
        std::fill(buf.get_write(), buf.get_write() + buf.size(), 0);
        while (rem != 0) {
            static constexpr size_t max_write = 128 * 1024;
            auto n = std::min(max_write / buf_size, 1 + rem / buf_size);

            std::vector<iovec> v;
            v.reserve(n);
            size_t m = 0;
            while (m < rem && m < max_write) {
                auto s = std::min(rem - m, buf_size);
                v.emplace_back(iovec{ buf.get_write(), s});
                m += s;
            }
            auto s = co_await tmp_f.dma_write(max_size - rem, std::move(v));
            if (!s) [[unlikely]] {
                on_internal_error(bslogger, format("dma_write returned 0: max_size={} rem={} iovec.n={}", max_size, rem, n));
            }
            rem -= s;
            co_await coroutine::maybe_yield();
        }

        // sync metadata (size/written)
        co_await tmp_f.flush();
        co_await tmp_f.close();
        tmp_f = file{};

        co_await rename_file(tmp_path, final_path);
        tmp_created = false;
    } catch (...) {
        prealloc_ex = std::current_exception();
    }

    if (prealloc_ex) {
        if (tmp_f) {
            co_await tmp_f.close();
        }
        if (tmp_created) {
            co_await remove_file(tmp_path);
        }
        std::rethrow_exception(std::move(prealloc_ex));
    }

    // reopen with o_dsync
    tmp_f = co_await open_file_dma(final_path, open_flags::rw | open_flags::dsync);
    auto size = co_await tmp_f.size();
    SCYLLA_ASSERT(size == max_size);
    size_t align = tmp_f.disk_write_dma_alignment();
    blob_ptr blob_p = make_shared<blob>(this, std::move(tmp_f), d, align, size);
    bslogger.info("blob file {} opening with o_dsync created. alignment {}, max size {}", d.filename(), align, size);
    co_return blob_p;
}

future<std::vector<db::blob_descriptor>>
db::blobstore::list_blobs(sstring &dirname) const {
    auto blob_dir = co_await open_checked_directory(commit_error_handler, dirname);
    std::vector<db::blob_descriptor> result;
    std::vector<sstring> stale_tmp_files;

    std::exception_ptr list_ex;
    try {
        auto h = blob_dir.list_directory([&](directory_entry de) -> future<> {
            auto type = de.type;
            if (!type && !de.name.empty()) {
                type = co_await file_type(dirname + "/" + de.name);
            }
            if (type != directory_entry_type::regular || de.name.empty()) {
                co_return;
            }
            if (de.name[0] == '.') {
                constexpr std::string_view tmp_suffix = ".tmp";
                if (std::string_view(de.name).ends_with(tmp_suffix)) {
                    db::blob_descriptor tmp_desc(std::string(de.name.data() + 1, de.name.size() - 1 - tmp_suffix.size()));
                    if ((tmp_desc.id() >> max_base_bits) == this_shard_id()) {
                        stale_tmp_files.push_back(dirname + "/" + de.name);
                    }
                }
                co_return;
            }
            result.emplace_back(de.name);
        });

        // wait for list finish
        co_await h.done();
    } catch (...) {
        list_ex = std::current_exception();
    }

    co_await blob_dir.close();

    if (list_ex) {
        std::rethrow_exception(std::move(list_ex));
    }

    for (const auto& stale_path : stale_tmp_files) {
        bslogger.info("Removing stale temporary blob file {}", stale_path);
        co_await remove_file(stale_path).handle_exception([&stale_path](std::exception_ptr ep) {
            bslogger.warn("Failed to remove stale temporary blob file {}: {}", stale_path, ep);
        });
    }

    co_return result;
}

db::blobstore::buffer_type db::blobstore::acquire_buffer(size_t s, size_t alignment) {
    s = align_up(s, alignment);
    size_t tail_buffer_size = s % default_max_fragment_size;
    auto fragment_count = s / default_max_fragment_size;
    std::vector<temporary_buffer<char>> buffers;
    buffers.reserve(fragment_count + (tail_buffer_size ? 1 : 0));
    while (buffers.size() < fragment_count) {
        if (!_dma_buffer_pool.empty() && _dma_buffer_pool_alignment == alignment) {
            buffers.emplace_back(std::move(_dma_buffer_pool.back()));
            _dma_buffer_pool.pop_back();
        } else {
            buffers.emplace_back(temporary_buffer<char>::aligned(alignment, default_max_fragment_size));
        }
    }
    if (tail_buffer_size) {
        buffers.emplace_back(temporary_buffer<char>::aligned(alignment, tail_buffer_size));
    }

    bslogger.debug("Allocated {} k buffer (pool remaining: {})", s / 1024, _dma_buffer_pool.size());
    return fragmented_temporary_buffer(std::move(buffers), s);
}

void db::blobstore::release_buffer(buffer_type&& buf, size_t alignment) noexcept {
    if (is_shutdown()) {
        return;
    }
    if (_dma_buffer_pool_alignment == 0) {
        _dma_buffer_pool_alignment = alignment;
    }
    if (_dma_buffer_pool_alignment != alignment) {
        bslogger.warn("_dma_buffer_pool_alignment {} != alignment {}", _dma_buffer_pool_alignment, alignment);
        return;
    }
    auto frags = std::move(buf).release();
    for (auto& frag : frags) {
        if (_dma_buffer_pool.size() >= max_pooled_dma_buffers) {
            break;
        }
        if (frag.size() == default_max_fragment_size) {
            _dma_buffer_pool.emplace_back(std::move(frag));
        }
    }
}


template <typename T>
T db::blobstore::read_cell_value(const row& r, const column_definition* cdef, const abstract_type& type) {
    auto cell = r.cell_at(cdef->id).as_atomic_cell(*cdef);
    return value_cast<T>(type.deserialize(managed_bytes_view(cell.value())));
}
void db::blobstore::remove_columns(row& r, std::initializer_list<column_id> ids_to_remove) {
    r.remove_if([&] (column_id id, atomic_cell_or_collection&) {
        return std::find(ids_to_remove.begin(), ids_to_remove.end(), id) != ids_to_remove.end();
    });
}
void db::blobstore::set_live_cell(row& r, const column_definition* cdef, api::timestamp_type ts, auto&& raw_bytes) {
    r.apply(*cdef, atomic_cell::make_live(*cdef->type, ts, std::forward<decltype(raw_bytes)>(raw_bytes)));
}