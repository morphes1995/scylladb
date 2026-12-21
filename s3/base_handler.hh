#pragma once

#include <string>
#include <vector>

#include "api_router.hh"
#include "bytes.hh"
#include "cql3/selection/selection.hh"
#include "log.hh"
#include "utils/managed_bytes.hh"

namespace s3 {

class base_handler {
public:
    explicit base_handler(service::storage_proxy& proxy) : _proxy(proxy) {}

protected:
    service::storage_proxy& _proxy;
    virtual future<s3_op_handle_result> operator()(s3_req_state&& req_state) = 0;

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