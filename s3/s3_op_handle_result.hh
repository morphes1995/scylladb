#pragma once

#include <map>
#include <string_view>

#include "log.hh"
#include "seastar/core/sstring.hh"
#include "seastar/http/reply.hh"

using namespace seastar;

namespace s3{

const sstring  mime_type_xml = "application/xml";

struct s3_op_handle_result{
    http::reply::status_type status;

    sstring mime_type;
    sstring resp_body;

    std::map<sstring, sstring> header;
};

inline logging::logger& s3_error_logger() {
    static logging::logger logger("s3_error");
    return logger;
}

inline s3_op_handle_result make_error_result(
        http::reply::status_type status,
        std::string_view code,
        std::string_view message) {
    s3_error_logger().debug("s3 error status={}, code={}, message={}", status, code, message);
    s3_op_handle_result res;
    res.status = status;
    return res;
}


}

