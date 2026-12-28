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
    user_draining,
};

// Move-only RAII guard representing one in-flight S3 operation on the current shard.
// Holds optional (non-empty) bucket/user names when the operation participates in per-bucket or per-user draining.
class op_guard {
    op_tracker* _tracker = nullptr;
    op_kind _kind = op_kind::read;
    seastar::sstring _bucket;
    seastar::sstring _user;

    friend class op_tracker;
    op_guard(
            op_tracker& tracker,
            op_kind kind,
            seastar::sstring bucket,
            seastar::sstring user) noexcept
        : _tracker(&tracker)
        , _kind(kind)
        , _bucket(std::move(bucket))
        , _user(std::move(user)) {}

public:
    op_guard() noexcept = default;
    op_guard(const op_guard&) = delete;
    op_guard& operator=(const op_guard&) = delete;

    op_guard(op_guard&& other) noexcept
        : _tracker(std::exchange(other._tracker, nullptr))
        , _kind(other._kind)
        , _bucket(std::move(other._bucket))
        , _user(std::move(other._user)) {}

    op_guard& operator=(op_guard&& other) noexcept {
        if (this != &other) {
            release();
            _tracker = std::exchange(other._tracker, nullptr);
            _kind = other._kind;
            _bucket = std::move(other._bucket);
            _user = std::move(other._user);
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
//   2) Per-bucket operations (`_buckets`), allowing DeleteBucket to drain
//      in-flight reads and writes for a specific bucket. Idle buckets occupy zero memory.
//   3) Per-user operations (`_users`), allowing DeleteUser to drain
//      in-flight reads and writes for a specific user (such as CreateBucket). Idle users occupy zero memory.
class op_tracker : public seastar::peering_sharded_service<op_tracker> {
    struct drain_state {
        uint64_t generation = 0;
        size_t in_flight = 0;
        size_t drain_waiters = 0;
        // deny all ops when bucket/user is draining
        bool draining = false;
        std::optional<seastar::shared_promise<>> drained_promise;
    };
    uint64_t _next_generation = 0;
    std::unordered_map<seastar::sstring, drain_state> _buckets;
    std::unordered_map<seastar::sstring, drain_state> _users;

    // deny all new ops when server shutting down start
    bool _shutting_down = false;
    size_t _in_flight_reads = 0;
    size_t _in_flight_writes = 0;
    std::optional<seastar::shared_promise<>> _shutdown_drained_promise;

    friend class op_guard;
    void leave(
        op_kind kind,
        const seastar::sstring& bucket,
        const seastar::sstring& user) noexcept;
    static void leave_and_notify_if_drained(
        std::unordered_map<seastar::sstring, drain_state>& map,
        const seastar::sstring& key) noexcept;
    static seastar::future<> drain_entry(
        std::unordered_map<seastar::sstring, drain_state>& map,
        const seastar::sstring& key,
        seastar::lowres_clock::time_point timeout);

public:
    bool is_shutting_down() const noexcept { return _shutting_down; }

    // Acquires a server-wide op slot only (no allocations or map lookups).
    // Used by admin API ops that must not be gated by per-user/per-bucket draining.
    op_enter_status try_enter(op_kind kind, op_guard& guard) noexcept;

    // Acquires a server-wide op slot plus per-bucket and per-user slots
    // Both draining flags are checked before modifying either map or server-wide counters.
    op_enter_status try_enter(
        op_kind kind,
        const seastar::sstring& bucket,
        const seastar::sstring& user,
        op_guard& guard);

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

    // Blocks new write ops by `user_id` on this shard while draining, and waits until
    // all currently in-flight writes by `user_id` on this shard finish.
    seastar::future<> drain_user(
        const seastar::sstring& user_id,
        seastar::lowres_clock::time_point timeout = seastar::lowres_clock::time_point::max());

    // Drains in-flight writes by `user_id` across all CPU shards on this node.
    seastar::future<> drain_user_all_shards(
        const seastar::sstring& user_id,
        seastar::lowres_clock::time_point timeout = seastar::lowres_clock::time_point::max());

    size_t in_flight_read_count() const noexcept { return _in_flight_reads; }
    size_t in_flight_write_count() const noexcept { return _in_flight_writes; }
    size_t total_in_flight_count() const noexcept { return _in_flight_reads + _in_flight_writes; }
    size_t bucket_in_flight_count(const seastar::sstring& bucket) const noexcept;
    size_t user_in_flight_count(const seastar::sstring& user_id) const noexcept;
    size_t active_buckets_count() const noexcept { return _buckets.size(); }
    size_t active_users_count() const noexcept { return _users.size(); }

    seastar::future<> stop();
};

} // namespace s3
