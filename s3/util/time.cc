#include "s3/util/time.hh"

#include <array>
#include <cstdio>
#include <ctime>

#include "s3/util/string.hh"

namespace s3 {

seastar::sstring format_time_gmt(int64_t nanoseconds) {
    std::chrono::nanoseconds duration(nanoseconds);
    std::chrono::system_clock::time_point tp(
        std::chrono::duration_cast<std::chrono::system_clock::duration>(duration)
    );

    std::time_t time = std::chrono::system_clock::to_time_t(tp);
    std::tm gmt_time{};
    gmtime_r(&time, &gmt_time);

    char buffer[100];
    std::strftime(buffer, sizeof(buffer), "%a, %d %b %Y %H:%M:%S GMT", &gmt_time);
    return seastar::sstring(buffer);
}

seastar::sstring format_time_iso8601(int64_t nanoseconds) {
    std::chrono::nanoseconds duration(nanoseconds);
    auto secs = std::chrono::duration_cast<std::chrono::seconds>(duration);
    auto millis = std::chrono::duration_cast<std::chrono::milliseconds>(duration - secs).count();
    if (millis < 0) {
        secs -= std::chrono::seconds(1);
        millis += 1000;
    }
    std::time_t time = secs.count();
    std::tm gmt_time{};
    gmtime_r(&time, &gmt_time);

    char buf[100];
    size_t n = std::strftime(buf, sizeof(buf), "%Y-%m-%dT%H:%M:%S", &gmt_time);
    std::snprintf(buf + n, sizeof(buf) - n, ".%03ldZ", static_cast<long>(millis));
    return seastar::sstring(buf);
}

static bool make_utc_time_point(
        uint32_t year, uint32_t month, uint32_t day,
        uint32_t hour, uint32_t minute, uint32_t second,
        std::chrono::system_clock::time_point& out) noexcept {
    if (month < 1 || month > 12 || day < 1 || day > 31
            || hour > 23 || minute > 59 || second > 60) {
        return false;
    }
    std::tm tm{};
    tm.tm_year = static_cast<int>(year) - 1900;
    tm.tm_mon = static_cast<int>(month) - 1;
    tm.tm_mday = static_cast<int>(day);
    tm.tm_hour = static_cast<int>(hour);
    tm.tm_min = static_cast<int>(minute);
    tm.tm_sec = static_cast<int>(second);
    tm.tm_isdst = 0;
    const std::time_t epoch = timegm(&tm);
    if (epoch == static_cast<std::time_t>(-1)) {
        return false;
    }
    out = std::chrono::system_clock::from_time_t(epoch);
    return true;
}

bool parse_amz_date(std::string_view sv, std::chrono::system_clock::time_point& out) {
    // Format: YYYYMMDDTHHMMSSZ (16 chars)
    if (sv.size() != 16 || sv[8] != 'T' || sv[15] != 'Z') {
        return false;
    }
    uint32_t year = 0, month = 0, day = 0, hour = 0, minute = 0, second = 0;
    if (!parse_uint32(sv.substr(0, 4), year)
            || !parse_uint32(sv.substr(4, 2), month)
            || !parse_uint32(sv.substr(6, 2), day)
            || !parse_uint32(sv.substr(9, 2), hour)
            || !parse_uint32(sv.substr(11, 2), minute)
            || !parse_uint32(sv.substr(13, 2), second)) {
        return false;
    }
    return make_utc_time_point(year, month, day, hour, minute, second, out);
}

static bool parse_http_month(std::string_view m, uint32_t& out) noexcept {
    static constexpr std::array<std::string_view, 12> months{
        "Jan", "Feb", "Mar", "Apr", "May", "Jun",
        "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    };
    for (size_t i = 0; i < months.size(); ++i) {
        if (m == months[i]) {
            out = static_cast<uint32_t>(i + 1);
            return true;
        }
    }
    return false;
}

bool parse_http_date(std::string_view sv, std::chrono::system_clock::time_point& out) {
    // IMF-fixdate: "Sun, 06 Nov 1994 08:49:37 GMT" (29 chars)
    sv = trim_ascii_whitespace(sv);
    if (sv.size() != 29 || sv[3] != ',' || sv[4] != ' ' || sv[7] != ' '
            || sv[11] != ' ' || sv[16] != ' ' || sv[19] != ':' || sv[22] != ':'
            || sv.substr(25) != " GMT") {
        return false;
    }
    uint32_t day = 0, month = 0, year = 0, hour = 0, minute = 0, second = 0;
    if (!parse_uint32(sv.substr(5, 2), day)
            || !parse_http_month(sv.substr(8, 3), month)
            || !parse_uint32(sv.substr(12, 4), year)
            || !parse_uint32(sv.substr(17, 2), hour)
            || !parse_uint32(sv.substr(20, 2), minute)
            || !parse_uint32(sv.substr(23, 2), second)) {
        return false;
    }
    return make_utc_time_point(year, month, day, hour, minute, second, out);
}

} // namespace s3
