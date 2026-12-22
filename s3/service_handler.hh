#pragma once

#include <memory>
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
            std::optional<seastar::smp_service_group> ssg = std::nullopt)
        : base_handler(proxy, ssg) {}

    future<s3_op_handle_result> operator()(s3_req_state&& req_state) override;

private:
    future<s3_op_handle_result> handle_list_buckets(std::unique_ptr<request> req);
    static sstring build_list_buckets_xml(const std::vector<internal::bucket_info>& buckets);
};

} // namespace s3
