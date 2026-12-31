#pragma once

#include <seastar/core/iostream.hh>
#include "bytes.hh"
#include "utils/assert.hh"
#include "seastarx.hh"
#include "payload_info.hh"

namespace db {

class blobstore;
class blob;
using blob_ptr = ::shared_ptr<blob>;

// Leverage file_data_sink_impl to append payload data to blob files in buffered fashion.
// Serialized externally by dirty_memory_manager::_flush_serializer(1) (memtable flushes only,
// since flushed rows (rows in sstables ) are always uninlined);
// methods must be called in a seastar thread, except close and destructor.
class blob_buffered_writer {
    blobstore* _bs;
    output_stream<char> _out;
    blob_ptr _blob;
    bool _closed = true;
public:
    blob_buffered_writer(blobstore* bs) noexcept
        : _bs(bs)
    {}

    future<> init();
    // only called when bs shutdown
    future<> close();
    // only called when bs shutdown
    virtual ~blob_buffered_writer();
    blob_buffered_writer(const blob_buffered_writer&) = delete;
    blob_buffered_writer(blob_buffered_writer&& x) noexcept
        : _bs(x._bs)
        , _out(std::move(x._out))
        , _blob(std::move(x._blob))
        , _closed(x._closed)
    {
        x._closed = true;   // don't auto-close in destructor
    }

    payload_pos append_record(managed_bytes_view payload, size_t size, lw_shared_ptr<payload_flush_state>& state);
    void finish(lw_shared_ptr<db::payload_flush_state> state);
private:
    void write(const char* buf, size_t n);
    void write(bytes_view s);
    void write_zeros(size_t n);
    sstring get_filename();
    void flush_and_close();
};

}
