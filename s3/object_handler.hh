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
    };
    object_handler(
            service::storage_proxy& proxy,
            std::optional<seastar::smp_service_group> ssg = std::nullopt)
        : base_handler(proxy, ssg) {}
    future<s3_op_handle_result> operator()(s3_req_state&& req_state) override;

private:
    future<s3_op_handle_result> handle_object_put(sstring& bucket, sstring& object, std::unique_ptr<request> req);
    future<s3_op_handle_result> handle_object_get(sstring& bucket, sstring& object, std::unique_ptr<request> req);
    future<s3_op_handle_result> handle_object_head(sstring& bucket, sstring& object, std::unique_ptr<request> req);

    future<s3_op_handle_result> query_object_cells(
        const sstring& bucket,
        const sstring& object,
        int32_t shard_count,
        const std::vector<sstring>& column_names,
        seastar::noncopyable_function<void(const std::string&, bytes_view, s3_op_handle_result&)> handle_cell);

    future<payload_info> read_and_hash_payload(input_stream<char>& stream, int32_t size);
    void apply_live_cell(
        const schema& s,
        deletable_row& row,
        const bytes& col_name,
        api::timestamp_type now,
        auto&& value);
};

} // namespace end