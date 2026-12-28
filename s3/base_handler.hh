#pragma once

#include <optional>
#include <string>
#include <vector>

#include <seastar/core/future.hh>
#include <seastar/core/smp.hh>

#include "api_router.hh"
#include "bytes.hh"
#include "cql3/selection/selection.hh"
#include "log.hh"
#include "s3/cache/bucket_cache.hh"
#include "s3/internal/bucket.hh"
#include "s3/cache/user_cache.hh"
#include "utils/managed_bytes.hh"

namespace s3 {

struct sigv4_auth_request;

class base_handler {
public:
    explicit base_handler(
            service::storage_proxy& proxy,
            op_tracker& op_tracker,
            bucket_cache& cache,
            user_cache& user_cache,
            std::optional<seastar::smp_service_group> ssg = std::nullopt)
        : _proxy(proxy)
        , _op_tracker(op_tracker)
        , _bucket_cache(cache)
        , _user_cache(user_cache)
        , _ssg(ssg) {}
    virtual ~base_handler() = default;

    // Fixed execution pipeline: pre_handle -> do_handle -> post_handle.
    future<s3_op_handle_result> operator()(s3_req_state&& req_state);

protected:
    service::storage_proxy& _proxy;
    op_tracker& _op_tracker;
    bucket_cache& _bucket_cache;
    user_cache& _user_cache;
    std::optional<seastar::smp_service_group> _ssg;

    // Pre-execution callback: operation tracking, auth, bucket existence, and ACL/policy checks.
    virtual future<std::optional<s3_op_handle_result>> pre_handle(s3_req_state& req_state);
    // Core request dispatch implemented by concrete handlers.
    virtual future<s3_op_handle_result> do_handle(s3_req_state& req_state) = 0;
    // Post-execution callback: always runs after pre_handle/do_handle
    virtual future<> post_handle(s3_req_state& req_state, s3_op_handle_result& res);

    // Controls whether base_handler::pre_handle() loads req_state.bucket_info and checks bucket ACLs.
    virtual bool needs_bucket_check(const s3_req_state& req_state) const noexcept { return true; }
    // Controls whether this request participates in per-bucket op_tracker tracking/draining
    // (when req_state.bucket is non-empty). DeleteBucket opts out to avoid deadlocking on itself.
    virtual bool needs_bucket_tracking(const s3_req_state& req_state) const noexcept { return true; }

    future<std::optional<s3_op_handle_result>> authenticate(
        s3_req_state& req_state,
        sigv4_auth_request& sigv4_req);
    future<std::optional<s3_op_handle_result>> check_bucket_permission(const s3_req_state& req_state);
    // Verifies the bucket exists, rejecting non-read ops when its status is not active.
    // Returns std::nullopt on success or an error response otherwise, populating `info_out` if non-null.
    future<std::optional<s3_op_handle_result>> get_bucket_info(
        const sstring& bucket,
        internal::bucket_info_ptr* info_out = nullptr);

    template <typename Fn>
    void for_each_present_cell(
        const std::vector<managed_bytes_opt>& row,
        const cql3::selection::selection& selection,
        Fn&& fn){
        const auto& columns = selection.get_columns();
        auto column_it = columns.begin();
        for (const managed_bytes_opt& cell : row) {
            if (cell) {
                std::string column_name = (*column_it)->name_as_text();
                cell->with_linearized([&] (bytes_view c) {
                    fn(column_name, c);
                });
            }
            ++column_it;
        }
    }

    void populate_common_headers(
        const sstring& bucket,
        const sstring& object,
        const std::string& column_name,
        bytes_view c,
        s3_op_handle_result& res);
};

} // namespace s3