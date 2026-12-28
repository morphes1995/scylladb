#pragma once

#include <optional>
#include <vector>

#include <seastar/core/smp.hh>

#include "base_handler.hh"
#include "s3/internal/bucket.hh"

namespace s3 {

class service_handler : public base_handler {
public:
    explicit service_handler(
            service::storage_proxy& proxy,
            op_tracker& op_tracker,
            bucket_cache& cache,
            user_cache& user_cache,
            std::optional<seastar::smp_service_group> ssg = std::nullopt)
        : base_handler(proxy, op_tracker, cache, user_cache, ssg) {}

protected:
    bool needs_bucket_check(const s3_req_state&) const noexcept override { return false; }
    future<s3_op_handle_result> do_handle(s3_req_state& req_state) override;

private:
    future<s3_op_handle_result> handle_list_buckets(const s3_req_state& req_state);
    static sstring build_list_buckets_xml(
            const sstring& owner_id,
            const sstring& owner_display_name,
            const std::vector<internal::bucket_info>& buckets);
};

} // namespace s3
