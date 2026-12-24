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
#include "s3/bucket_cache.hh"
#include "s3/internal/bucket.hh"
#include "utils/managed_bytes.hh"

namespace s3 {

class base_handler {
public:
    explicit base_handler(
            service::storage_proxy& proxy,
            op_tracker& op_tracker,
            bucket_cache& cache,
            std::optional<seastar::smp_service_group> ssg = std::nullopt)
        : _proxy(proxy)
        , _op_tracker(op_tracker)
        , _bucket_cache(cache)
        , _ssg(ssg) {}
    virtual ~base_handler() = default;

    // Fixed execution pipeline: pre_handle -> do_handle -> post_handle.
    future<s3_op_handle_result> operator()(s3_req_state&& req_state);

protected:
    service::storage_proxy& _proxy;
    op_tracker& _op_tracker;
    bucket_cache& _bucket_cache;
    std::optional<seastar::smp_service_group> _ssg;

    // Pre-execution callback: operation tracking, auth, bucket existence, and ACL/policy checks.
    virtual future<std::optional<s3_op_handle_result>> pre_handle(s3_req_state& req_state);
    // Core request dispatch implemented by concrete handlers.
    virtual future<s3_op_handle_result> do_handle(s3_req_state& req_state) = 0;
    // Post-execution callback: always runs after pre_handle/do_handle
    virtual future<> post_handle(s3_req_state& req_state, s3_op_handle_result& res);

    // Controls whether base_handler::pre_handle() loads req_state.bucket_info and checks bucket ACLs.
    virtual bool needs_bucket_check(const s3_req_state& req_state) const noexcept { return true; }
    // Controls whether write ops in this handler also enter per-bucket write tracking for DeleteBucket draining.
    virtual bool needs_bucket_write_tracking(const s3_req_state& req_state) const noexcept { return false; }

    future<std::optional<s3_op_handle_result>> authenticate(s3_req_state& req_state);
    future<std::optional<s3_op_handle_result>> check_bucket_acl(const s3_req_state& req_state);
    // Verifies the bucket exists, rejecting non-read ops when its status is not active.
    // Returns std::nullopt on success or an error response otherwise, populating `info_out` if non-null.
    future<std::optional<s3_op_handle_result>> get_bucket_info(
        const sstring& bucket,
        bool is_write,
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