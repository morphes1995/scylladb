#pragma once

#include <vector>

#include <seastar/util/noncopyable_function.hh>

#include "api_router.hh"
#include "base_handler.hh"
#include "bytes.hh"
#include "log.hh"
#include "mutation/mutation_partition.hh"

namespace s3{

class object_handler : public base_handler{

public:
    struct payload_info {
        fragmented_temporary_buffer buffer;
        sstring md5sum;
        sstring sha256sum;
    };
    object_handler(
            service::storage_proxy& proxy,
            op_tracker& op_tracker,
            bucket_cache& cache,
            std::optional<seastar::smp_service_group> ssg = std::nullopt)
        : base_handler(proxy, op_tracker, cache, ssg) {}

protected:
    bool needs_bucket_write_tracking(const s3_req_state& req_state) const noexcept override;
    future<std::optional<s3_op_handle_result>> pre_handle(s3_req_state& req_state) override;
    future<s3_op_handle_result> do_handle(s3_req_state& req_state) override;

private:
    future<s3_op_handle_result> handle_object_put(s3_req_state& req_state);
    future<s3_op_handle_result> handle_object_get(const s3_req_state& req_state);
    future<s3_op_handle_result> handle_object_head(const s3_req_state& req_state);

    future<s3_op_handle_result> query_object_cells(
        const internal::bucket_info& bucket_info,
        const sstring& object,
        const std::vector<sstring>& column_names,
        seastar::noncopyable_function<void(const std::string&, bytes_view, s3_op_handle_result&)> handle_cell);

    future<payload_info> read_and_hash_payload(input_stream<char>& stream, int32_t size, bool compute_sha256);
    void apply_live_cell(
        const schema& s,
        deletable_row& row,
        const bytes& col_name,
        api::timestamp_type now,
        auto&& value);
};

} // namespace end