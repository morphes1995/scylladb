#pragma once

#include <seastar/core/file.hh>
#include <seastar/core/seastar.hh>
using namespace seastar;

namespace db{
/**
 *  this class is only used for blob_buffered_writer
 *  because file_data_sink_impl always write data to backed file from offset 0,
 *  this class as an adapter allows file_data_sink_impl can write data to blob file from any offset
 */
class blob_file_impl : public file_impl {
private:
    file _f;
    const uint64_t _base_offset;
    uint64_t base_offset(){ return _base_offset;}

public:
    blob_file_impl(file f, uint64_t base_offset, size_t alignment):
        _f(f)
        , _base_offset(base_offset)
    {
        _disk_write_dma_alignment = unsigned(alignment);
    }

    virtual future<size_t> write_dma(uint64_t pos, const void* buffer, size_t len, io_intent* intent) override {
         return _f.dma_write(pos + base_offset(), buffer, len, intent);
    }

    virtual future<size_t> write_dma(uint64_t pos, std::vector<iovec> iov, io_intent* intent) override {
        return _f.dma_write(pos + base_offset(), iov, intent);
    }

    virtual future<> flush(void) override {
        return _f.flush();
    }

    virtual future<> close() override {
        // we need the blob file still alive, so don't close
        return make_ready_future<>();
    }

    virtual future<> truncate(uint64_t /*length*/) override {
        // Pre-sized blob files must never be shrunk by file_data_sink_impl on unaligned flushes.
        return make_ready_future<>();
    }

    virtual future<struct stat> stat(void) override {
        return _f.stat();
    }

    virtual future<> discard(uint64_t offset, uint64_t length) override {
        throw std::runtime_error("blob_file_impl do not support discard");
    }
    virtual future<> allocate(uint64_t position, uint64_t length) override {
        throw std::runtime_error("blob_file_impl do not support allocate");
    }
    virtual future<uint64_t> size(void) override {
       throw std::runtime_error("blob_file_impl do not support get size");
    }
    virtual std::unique_ptr<seastar::file_handle_impl> dup() override {
        throw std::runtime_error("blob_file_impl do not support dup");
    }
    virtual subscription<directory_entry> list_directory(std::function<future<> (directory_entry de)> next) override {
        throw std::runtime_error("blob_file_impl do not support list_directory");
    }
    virtual future<temporary_buffer<uint8_t>> dma_read_bulk(uint64_t offset, size_t range_size, io_intent* intent) override {
        throw std::runtime_error("blob_file_impl do not support dma_read_bulk");
    }
    virtual future<size_t> read_dma(uint64_t pos, void* buffer, size_t len, io_intent* intent) override {
        throw std::runtime_error("blob_file_impl do not support read_dma");
    }
    virtual future<size_t> read_dma(uint64_t pos, std::vector<iovec> iov, io_intent* intent) override {
        throw std::runtime_error("blob_file_impl do not support read_dma");
    }
};

}