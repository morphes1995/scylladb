#include "s3/op_tracker.hh"

#include <seastar/core/coroutine.hh>

#include "utils/assert.hh"

namespace s3 {

using namespace seastar;

void op_guard::release() noexcept {
    if (_tracker) {
        auto* tracker = std::exchange(_tracker, nullptr);
        const auto kind = _kind;
        tracker->leave(kind, std::move(_bucket), std::move(_user));
    }
}

op_enter_status op_tracker::try_enter(op_kind kind, op_guard& guard) noexcept {
    if (_shutting_down) {
        return op_enter_status::server_shutting_down;
    }
    if (kind == op_kind::read) {
        ++_in_flight_reads;
    } else {
        ++_in_flight_writes;
    }
    guard = op_guard(*this, kind, {}, {});
    return op_enter_status::ok;
}

op_enter_status op_tracker::try_enter(
        op_kind kind,
        const sstring& bucket, /* empty bucket name means do not track this op in bucket level */
        const sstring& user,
        op_guard& guard) {
    if (_shutting_down) {
        return op_enter_status::server_shutting_down;
    }

    auto is_draining = [] (const auto& map, const sstring& key) {
        if (key.empty()) {
            return false;
        }
        auto it = map.find(key);
        return it != map.end() && it->second.draining;
    };
    if (is_draining(_buckets, bucket)) {
        return op_enter_status::bucket_draining;
    }
    if (is_draining(_users, user)) {
        return op_enter_status::user_draining;
    }

    auto acquire = [this] (auto& map, const sstring& key) -> sstring {
        if (key.empty()) {
            return {};
        }
        auto [it, inserted] = map.try_emplace(key);
        if (inserted) {
            it->second.generation = ++_next_generation;
        }
        ++it->second.in_flight;
        return key;
    };
    sstring tracked_user = acquire(_users, user);
    sstring tracked_bucket = acquire(_buckets, bucket);

    if (kind == op_kind::read) {
        ++_in_flight_reads;
    } else {
        ++_in_flight_writes;
    }
    guard = op_guard(*this, kind, std::move(tracked_bucket), std::move(tracked_user));
    return op_enter_status::ok;
}

void op_tracker::leave(
        op_kind kind,
        const sstring& bucket,
        const sstring& user) noexcept {
    if (kind == op_kind::read) {
        SCYLLA_ASSERT(_in_flight_reads > 0);
        --_in_flight_reads;
    } else {
        SCYLLA_ASSERT(_in_flight_writes > 0);
        --_in_flight_writes;
    }

    if (!bucket.empty()) {
        leave_and_notify_if_drained(_buckets, bucket);
    }
    if (!user.empty()) {
        leave_and_notify_if_drained(_users, user);
    }

    if (_in_flight_reads == 0 && _in_flight_writes == 0 && _shutdown_drained_promise) {
        auto server_promise = std::move(*_shutdown_drained_promise);
        _shutdown_drained_promise.reset();
        server_promise.set_value();
    }
}

void op_tracker::leave_and_notify_if_drained(
        std::unordered_map<sstring, drain_state> &map,
        const sstring &key) noexcept {
    auto it = map.find(key);
    SCYLLA_ASSERT(it != map.end() && it->second.in_flight > 0);
    if (--it->second.in_flight == 0) {
        auto promise = std::move(it->second.drained_promise);
        map.erase(it);
        if (promise) {
            promise->set_value();
        }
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

future<> op_tracker::drain_entry(
        std::unordered_map<sstring, drain_state>& map,
        const sstring& key,
        lowres_clock::time_point timeout) {
    auto it = map.find(key);
    if (it == map.end() || it->second.in_flight == 0) {
        co_return;
    }

    auto& state = it->second;
    const uint64_t gen = state.generation;
    ++state.drain_waiters;
    // deny new writes
    state.draining = true;
    if (!state.drained_promise) {
        state.drained_promise.emplace();
    }
    auto fut = state.drained_promise->get_shared_future(timeout);

    try {
        // timed_out_error may occur if in-flight ops do not finish before timeout.
        co_await std::move(fut);
    } catch (...) {
        auto cur = map.find(key);
        if (cur != map.end() && cur->second.generation == gen) {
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

future<> op_tracker::drain_bucket(const sstring& bucket, lowres_clock::time_point timeout) {
    return drain_entry(_buckets, bucket, timeout);
}

future<> op_tracker::drain_bucket_all_shards(const sstring& bucket, lowres_clock::time_point timeout) {
    return container().invoke_on_all([bucket, timeout] (op_tracker& local) {
        return local.drain_bucket(bucket, timeout);
    });
}

future<> op_tracker::drain_user(const sstring& user_id, lowres_clock::time_point timeout) {
    return drain_entry(_users, user_id, timeout);
}

future<> op_tracker::drain_user_all_shards(const sstring& user_id, lowres_clock::time_point timeout) {
    return container().invoke_on_all([user_id, timeout] (op_tracker& local) {
        return local.drain_user(user_id, timeout);
    });
}

size_t op_tracker::bucket_in_flight_count(const sstring& bucket) const noexcept {
    auto it = _buckets.find(bucket);
    return it == _buckets.end() ? 0 : it->second.in_flight;
}

size_t op_tracker::user_in_flight_count(const sstring& user_id) const noexcept {
    auto it = _users.find(user_id);
    return it == _users.end() ? 0 : it->second.in_flight;
}

future<> op_tracker::stop() {
    return shutdown_and_drain();
}

} // namespace s3
