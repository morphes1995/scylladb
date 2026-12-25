#pragma once

#include <chrono>
#include <cstdint>
#include <string_view>

#include <seastar/core/sstring.hh>

namespace s3 {

// Used for generating object version nano timestamps.
using timestamp_type = int64_t;
class object_version_clock final {
    using base = std::chrono::system_clock;
public:
    using rep = timestamp_type;
    using duration = std::chrono::nanoseconds;
    using period = typename duration::period;
    using time_point = std::chrono::time_point<object_version_clock, duration>;
    static timestamp_type now() {
        return time_point(std::chrono::duration_cast<duration>(base::now().time_since_epoch())).time_since_epoch().count();
    }
};

// FC 7231 / IMF-fixdate format
// used in Last-Modified HTTP header returned by GET or HEAD object requests
seastar::sstring format_time_gmt(int64_t nanoseconds);
// All timestamps inside XML payloads use extended ISO 8601 format in UTC with millisecond precision
// used in Object & Bucket Listings, list Multipart Uploads, Bucket Configuration & Lifecycle Rules, Object Lock & Retention etc
seastar::sstring format_time_iso8601(int64_t nanoseconds);
// Format: YYYYMMDDTHHMMSSZ (16 chars)
bool parse_amz_date(std::string_view sv, std::chrono::system_clock::time_point& out);
// IMF-fixdate: "Sun, 06 Nov 1994 08:49:37 GMT" (29 chars)
bool parse_http_date(std::string_view sv, std::chrono::system_clock::time_point& out);

} // namespace s3
