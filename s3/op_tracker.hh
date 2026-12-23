#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <unordered_map>
#include <utility>

#include <seastar/core/future.hh>
#include <seastar/core/lowres_clock.hh>
#include <seastar/core/sharded.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/sstring.hh>

namespace s3 {

class op_tracker;

enum class op_kind : uint8_t {
    read,
    write,
};

enum class op_enter_status : uint8_t {
    ok,
    server_shutting_down,
    bucket_draining,
};

// Move-only RAII guard representing one in-flight S3 operation on the current shard.
// Holds an optional bucket name when the operation also participates in per-bucket write draining.
class op_guard {
    op_tracker* _tracker = nullptr;
    op_kind _kind = op_kind::read;
    std::optional<seastar::sstring> _bucket;

    friend class op_tracker;
    op_guard(op_tracker& tracker, op_kind kind, std::optional<seastar::sstring> bucket) noexcept
        : _tracker(&tracker)
        , _kind(kind)
        , _bucket(std::move(bucket)) {}

public:
    op_guard() noexcept = default;
    op_guard(const op_guard&) = delete;
    op_guard& operator=(const op_guard&) = delete;

    op_guard(op_guard&& other) noexcept
        : _tracker(std::exchange(other._tracker, nullptr))
        , _kind(other._kind)
        , _bucket(std::move(other._bucket)) {}

    op_guard& operator=(op_guard&& other) noexcept {
        if (this != &other) {
            release();
            _tracker = std::exchange(other._tracker, nullptr);
            _kind = other._kind;
            _bucket = std::move(other._bucket);
        }
        return *this;
    }

    ~op_guard() noexcept {
        release();
    }

    void release() noexcept;
    explicit operator bool() const noexcept { return _tracker != nullptr; }
    op_kind kind() const noexcept { return _kind; }
};

// Per-shard two-tier operation gate and counter tracking:
//   1) Server-wide in-flight reads and writes (`_in_flight_reads`, `_in_flight_writes`),
//      allowing graceful shutdown to reject all new requests and drain active operations.
//   2) Per-bucket mutating object operations (`_buckets`), allowing DeleteBucket to drain
//      in-flight writes for a specific bucket without touching the read hot path.
//      Idle buckets occupy zero memory.
class op_tracker : public seastar::peering_sharded_service<op_tracker> {
    struct bucket_state {
        uint64_t generation = 0;
        size_t in_flight = 0;
        size_t drain_waiters = 0;
        //  deny all bucket write ops when bucket is draining
        bool draining = false;
        std::optional<seastar::shared_promise<>> drained_promise;
    };
    uint64_t _next_generation = 0;
    std::unordered_map<seastar::sstring, bucket_state> _buckets;

    // deny all new ops when server shutting down start
    bool _shutting_down = false;
    size_t _in_flight_reads = 0;
    size_t _in_flight_writes = 0;
    std::optional<seastar::shared_promise<>> _shutdown_drained_promise;

    friend class op_guard;
    void leave(op_kind kind, const std::optional<seastar::sstring>& bucket) noexcept;

public:
    bool is_shutting_down() const noexcept { return _shutting_down; }

    // Acquires a server-wide op slot (for reads, service ops, and bucket DDL ops such as CreateBucket/DeleteBucket).
    // Performs no allocations or map lookups.
    op_enter_status try_enter(op_kind kind, op_guard& guard) noexcept;

    // Acquires both a server-wide write slot and a per-bucket write slot
    op_enter_status try_enter_bucket_write(const seastar::sstring& bucket, op_guard& guard);

    // Denies all new requests on this shard and waits until both `_in_flight_reads` and `_in_flight_writes` reach 0.
    seastar::future<> shutdown_and_drain(
        seastar::lowres_clock::time_point timeout = seastar::lowres_clock::time_point::max());

    // Denies all new requests across all CPU shards on this node and waits until all in-flight operations finish.
    seastar::future<> shutdown_and_drain_all_shards(
        seastar::lowres_clock::time_point timeout = seastar::lowres_clock::time_point::max());

    // Blocks new write op to `bucket` on this shard while draining, and waits until
    // all currently in-flight bucket writes on this shard finish.
    seastar::future<> drain_bucket(
        const seastar::sstring& bucket,
        seastar::lowres_clock::time_point timeout = seastar::lowres_clock::time_point::max());

    // Drains in-flight bucket-content writes to `bucket` across all CPU shards on this node.
    seastar::future<> drain_bucket_all_shards(
        const seastar::sstring& bucket,
        seastar::lowres_clock::time_point timeout = seastar::lowres_clock::time_point::max());

    size_t in_flight_read_count() const noexcept { return _in_flight_reads; }
    size_t in_flight_write_count() const noexcept { return _in_flight_writes; }
    size_t total_in_flight_count() const noexcept { return _in_flight_reads + _in_flight_writes; }
    size_t bucket_in_flight_write_count(const seastar::sstring& bucket) const noexcept;
    size_t active_buckets_count() const noexcept { return _buckets.size(); }

    seastar::future<> stop();
};

} // namespace s3
