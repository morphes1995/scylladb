#pragma once

#include <cstdint>
#include <optional>
#include <string_view>
#include "seastar/core/sstring.hh"


namespace s3{

enum http_op {
  OP_GET,
  OP_PUT,
  OP_DELETE,
  OP_HEAD,
  OP_POST,
  OP_COPY,
  OP_OPTIONS,
  OP_UNKNOWN,
};
http_op op_from_method(const char *method);

inline bool is_write_op(http_op op) noexcept {
    return op == OP_PUT
        || op == OP_DELETE
        || op == OP_POST
        || op == OP_COPY;
}

inline bool is_read_op(http_op op) noexcept {
    return op == OP_GET
        || op == OP_HEAD
        || op == OP_OPTIONS;
}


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
seastar::sstring xml_escape(std::string_view input);
// Encodes `input` using application/x-www-form-urlencoded semantics as used by S3 `encoding-type=url`
//   - ASCII alphanumerics and '*', '-', '.', '_' are kept as-is
//   - ' ' (0x20) is encoded as '+'
//   - All other bytes (including '/', '~', and multi-byte UTF-8) are encoded as '%XX'
seastar::sstring url_encode_s3(std::string_view input);

int32_t bucket_shard(const seastar::sstring& key, int max_shards);

bool parse_uint32(std::string_view sv, uint32_t& out);
std::string_view trim_ascii_whitespace(std::string_view sv) noexcept;

// refer to https://docs.aws.amazon.com/AmazonS3/latest/userguide/bucketnamingrules.html
bool validate_bucket_name(std::string_view bucket) noexcept;
bool validate_user_id(std::string_view user_id) noexcept;
bool validate_secret_key(std::string_view secret_key) noexcept;
seastar::sstring generate_secret_key();

// finds the smallest string strictly greater than every string starting with prefix,
// so that the clustering range [prefix, *ub) matches exactly all keys with that prefix (and nothing beyond).
// Returns std::nullopt if no finite upper bound exists (empty prefix or all 0xFF bytes).
// examples:
// Input prefix	   Last byte conversion    	 Return value (ub)	Resulting range
// "abc"	       'c' (0x63 → 0x64 'd')	 "abd"	            ["abc", "abd")
// "logs/"	       '/' (0x2F → 0x30 '0')	 "logs0"	        ["logs/", "logs0")
// "a\xFF"	       'a' (0x61 → 0x62 'b')	 "b"	            ["a\xFF", "b")
// "" (empty)	                             std::nullopt	    (-inf, +inf)(no upper bound)
// "\xFF\xFF"	                             std::nullopt	    ["\xFF\xFF", +inf) (no upper bound)
std::optional<seastar::sstring> smallest_str_strictly_greater_than(std::string_view prefix);

// given the delimiter and prefix, return whether the marker is common prefix or not
// examples:
// prefix	delimiter	marker	      dpos	  dpos + delimiter.size() == marker.size()	Result & meaning
// ""	    "/"	        "dir1/"	      4	      4 + 1 == 5	                            true — marker is a CommonPrefix
// "dir1/"	"/"	        "dir1/sub/"   8	      8 + 1 == 9	                            true — marker is a CommonPrefix under "dir1/"
// ""	    "/"	        "dir1/a.txt"  4	      4 + 1 != 10	                            false — object key inside "dir1/"
// ""	    "/"	        "file.txt"	  npos	  false	                                    false — flat object key
// "a/"	    "--"	    "a/b--"       3	      3 + 2 == 5	                            true — multi-char delimiter ends at marker.size()
bool is_common_prefix_marker(
        std::string_view marker,
        std::string_view prefix,
        std::string_view delimiter) noexcept;

}
