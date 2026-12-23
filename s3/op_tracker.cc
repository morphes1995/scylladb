#include "s3/op_tracker.hh"

#include <seastar/core/coroutine.hh>

#include "utils/assert.hh"

namespace s3 {

using namespace seastar;

void op_guard::release() noexcept {
    if (_tracker) {
        auto* tracker = std::exchange(_tracker, nullptr);
        const auto kind = _kind;
        auto bucket = std::move(_bucket);
        _bucket.reset();
        tracker->leave(kind, bucket);
    }
}

op_enter_status op_tracker::try_enter(op_kind kind, op_guard& guard) noexcept {
    if (_shutting_down) {
        return op_enter_status::server_shutting_down;
    }
    guard.release();
    if (kind == op_kind::read) {
        ++_in_flight_reads;
    } else {
        ++_in_flight_writes;
    }
    guard = op_guard(*this, kind, std::nullopt);
    return op_enter_status::ok;
}

op_enter_status op_tracker::try_enter_bucket_write(const sstring& bucket, op_guard& guard) {
    if (_shutting_down) {
        return op_enter_status::server_shutting_down;
    }
    auto [it, inserted] = _buckets.try_emplace(bucket);
    if (inserted) {
        it->second.generation = ++_next_generation;
    } else if (it->second.draining) {
        return op_enter_status::bucket_draining;
    }
    guard.release();
    ++it->second.in_flight;
    ++_in_flight_writes;
    guard = op_guard(*this, op_kind::write, bucket);
    return op_enter_status::ok;
}

void op_tracker::leave(op_kind kind, const std::optional<sstring>& bucket) noexcept {
    std::optional<shared_promise<>> bucket_promise;
    if (kind == op_kind::read) {
        SCYLLA_ASSERT(_in_flight_reads > 0);
        SCYLLA_ASSERT(!bucket.has_value());
        --_in_flight_reads;
    } else {
        SCYLLA_ASSERT(_in_flight_writes > 0);
        if (bucket) {
            auto it = _buckets.find(*bucket);
            SCYLLA_ASSERT(it != _buckets.end() && it->second.in_flight > 0);
            if (--it->second.in_flight == 0) {
                bucket_promise = std::move(it->second.drained_promise);
                _buckets.erase(it);
            }
        }
        --_in_flight_writes;
    }

    std::optional<shared_promise<>> server_promise;
    if (_in_flight_reads == 0 && _in_flight_writes == 0 && _shutdown_drained_promise) {
        server_promise = std::move(*_shutdown_drained_promise);
        _shutdown_drained_promise.reset();
    }

    if (bucket_promise) {
        bucket_promise->set_value();
    }
    if (server_promise) {
        server_promise->set_value();
    }
}

future<> op_tracker::shutdown_and_drain(lowres_clock::time_point timeout) {
    _shutting_down = true;
    if (_in_flight_reads == 0 && _in_flight_writes == 0) {
        return make_ready_future<>();
    }
    if (!_shutdown_drained_promise) {
        _shutdown_drained_promise.emplace();
    }
    return _shutdown_drained_promise->get_shared_future(timeout);
}

future<> op_tracker::shutdown_and_drain_all_shards(lowres_clock::time_point timeout) {
    return container().invoke_on_all([timeout] (op_tracker& local) {
        return local.shutdown_and_drain(timeout);
    });
}

future<> op_tracker::drain_bucket(const sstring& bucket, lowres_clock::time_point timeout) {
    auto it = _buckets.find(bucket);
    if (it == _buckets.end() || it->second.in_flight == 0) {
        co_return;
    }

    auto& state = it->second;
    const uint64_t gen = state.generation;
    ++state.drain_waiters;
    // deny new bucket writes
    state.draining = true;
    if (!state.drained_promise) {
        state.drained_promise.emplace();
    }
    auto fut = state.drained_promise->get_shared_future(timeout);

    try {
        co_await std::move(fut);
    } catch (...) {
        auto cur = _buckets.find(bucket);
        if (cur != _buckets.end() && cur->second.generation == gen) {
            if (--cur->second.drain_waiters == 0) {
                // Only the last waiter fails/times out (--drain_waiters == 0)
                // does draining revert to false
                cur->second.draining = false;
                cur->second.drained_promise.reset();
            }
        }
        throw;
    }
}

future<> op_tracker::drain_bucket_all_shards(const sstring& bucket, lowres_clock::time_point timeout) {
    return container().invoke_on_all([bucket, timeout] (op_tracker& local) {
        return local.drain_bucket(bucket, timeout);
    });
}

size_t op_tracker::bucket_in_flight_write_count(const sstring& bucket) const noexcept {
    auto it = _buckets.find(bucket);
    return it == _buckets.end() ? 0 : it->second.in_flight;
}

future<> op_tracker::stop() {
    return shutdown_and_drain();
}

} // namespace s3
