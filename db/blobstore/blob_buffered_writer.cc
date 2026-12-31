#include "blob_buffered_writer.hh"
#include "blob_file_impl.hh"
#include "blobstore.hh"
#include <algorithm>
#include <array>
#include <limits>
#include <seastar/core/coroutine.hh>
#include <seastar/core/fstream.hh>
#include <seastar/core/on_internal_error.hh>
#include "errors.hh"

namespace db{

static logging::logger bbwlogger("blob_buffered_writer");

future<> blob_buffered_writer::init(){
    SCYLLA_ASSERT(_closed);
    auto blob = co_await _bs->writing_blob(0);
    file_output_stream_options options;
    options.buffer_size = _bs->_cfg.blob_writer_buffer_size;
    options.write_behind = _bs->_cfg.blob_writer_buffer_write_behind;

    auto f = file(make_shared<blob_file_impl>(blob->get_backed_file(), blob->get_file_pos(), blob->get_alignment()));

    auto data_sink = co_await make_file_data_sink(f, options);
    _out = output_stream<char>(std::move(data_sink));
    _blob = blob;
    _closed = false;
}

void blob_buffered_writer::write(const char* buf, size_t n) {
    _out.write(buf, n).get();
    _blob->set_file_pos(_blob->get_file_pos() + n);
}

void blob_buffered_writer::write(bytes_view s) {
    write(reinterpret_cast<const char*>(s.begin()), s.size());
}

void blob_buffered_writer::write_zeros(size_t n) {
    static constexpr size_t zero_buf_size = 4096;
    static const std::array<char, zero_buf_size> zero_buf{};
    while (n > 0) {
        const size_t chunk = std::min(n, zero_buf.size());
        write(zero_buf.data(), chunk);
        n -= chunk;
    }
}

sstring blob_buffered_writer::get_filename() {
    return _blob->name();
}

payload_pos
blob_buffered_writer::append_record(managed_bytes_view payload, size_t size, lw_shared_ptr<payload_flush_state>& state) {
    SCYLLA_ASSERT(!_closed);

    if (state->current_blob != get_filename()) {
        state->bytes = 0;
        state->current_blob = get_filename();
    }

    if(_blob->get_file_pos() == 0){
        // blob file header info
        write(reinterpret_cast<const char*>(&blob::blob_header_magic), sizeof(blob::blob_header_magic));
        // reserved header space
        write_zeros(blob::blob_header_size - sizeof(blob::blob_header_magic));
    }

    state->bytes += size;

    uint32_t payload_size = size;
    write(reinterpret_cast<const char*>(&payload_size), sizeof(payload_size));
    // The logical offset just past the length field is the first payload byte,
    // even when the stream still holds that byte in memory.
    payload_pos position{_blob->blob_id(), static_cast<blob_offset_type>(_blob->get_file_pos())};
    // write payload bytes
    for (bytes_view fragment : fragment_range(payload)) {
        write(fragment);
    }

    return position;
}


void blob_buffered_writer::finish(lw_shared_ptr<db::payload_flush_state> state) {
    SCYLLA_ASSERT(!_closed);

    if (state->current_blob != get_filename()) {
        return;
    }

    try {
        uint32_t flush_marker = std::numeric_limits<uint32_t>::max();
        write(reinterpret_cast<const char*>(&flush_marker), sizeof(flush_marker));
        // Pad output_stream buffer to DMA alignment boundary.
        const auto padding = align_up(_blob->get_file_pos(), _blob->get_alignment()) - _blob->get_file_pos();
        if (padding > 0) {
            bbwlogger.debug("padding {} bytes to output_stream when blob_buffered_writer finish", padding);
            write_zeros(padding);
        }

        SCYLLA_ASSERT(_blob->get_file_pos() % _blob->get_alignment() == 0);
        if (_blob->get_file_pos() >= _blob->get_max_size()) {
            // file size reached the limit, flush and close the stream
            flush_and_close();
            _blob->mark_flushed();
            _blob->set_sealed();
            // re-init output_stream based on new writing blob
            init().get();
        } else {
            // only flush, output_stream on the current blob can still appendable
            _out.flush().get();
            _blob->mark_flushed();
        }
    } catch (...) {
        throw std::runtime_error(format("failed to finish blob buffered writer: {}", std::current_exception()));
    }
}

void blob_buffered_writer::flush_and_close() {
    SCYLLA_ASSERT(!_closed && "file_writer already closed");
    std::exception_ptr ex;
    try {
        _out.flush().get();
    } catch (...) {
        ex = std::current_exception();
    }
    try {
        _closed = true;
        _out.close().get();
    } catch (...) {
        auto e = std::current_exception();
        bbwlogger.error("Error while closing {}: {}", get_filename(), e);
        if (!ex) {
            ex = std::move(e);
        }
    }
    if (ex) {
        std::rethrow_exception(std::move(ex));
    }
}

future<> blob_buffered_writer::close() {
    if (_closed) {
        co_return;
    }

    auto filename = get_filename();
    _closed = true;
    try {
        // output_stream::close() flushes any remaining buffered bytes (file_data_sink_impl
        // zero-pads an unaligned tail to DMA alignment without writing a 0xFFFFFFFF flush_marker),
        // and blob_file_impl::truncate() is a no-op so the pre-sized blob file is never shrunk.
        co_await _out.close();
        _blob->mark_flushed();
    } catch (...) {
        bbwlogger.error("Error while closing {}: {}", filename, std::current_exception());
    }
    _blob = nullptr;
}

blob_buffered_writer::~blob_buffered_writer() {
    if (!_closed) {
        on_internal_error_noexcept(bbwlogger, format(
            "blob_buffered_writer for {} destroyed without calling close()",
            _blob ? get_filename() : "<none>"));
    }
}

}
