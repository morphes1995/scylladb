#pragma once

#include <fmt/format.h>
#include <map>
#include <string_view>
#include "seastar/core/sstring.hh"
#include "seastar/http/reply.hh"
#include "utils.hh"

using namespace seastar;

namespace s3{


const sstring  mime_type_xml = "application/xml";

struct s3_op_handle_result{
    http::reply::status_type status;

    sstring mime_type;
    sstring resp_body;

    std::map<sstring, sstring> header;
};

inline s3_op_handle_result make_error_result(
        http::reply::status_type status,
        std::string_view code,
        std::string_view message) {
    s3_op_handle_result res;
    res.status = status;
    res.mime_type = mime_type_xml;
    res.resp_body = fmt::format(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"
        "<Error><Code>{}</Code><Message>{}</Message></Error>\n",
        xml_escape(code),
        xml_escape(message));
    return res;
}


}

