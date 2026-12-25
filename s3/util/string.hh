#pragma once

#include <cstdint>
#include <optional>
#include <string_view>

#include <seastar/core/sstring.hh>

namespace s3 {

seastar::sstring xml_escape(std::string_view input);

bool parse_uint32(std::string_view sv, uint32_t& out);
std::string_view trim_ascii_whitespace(std::string_view sv) noexcept;
seastar::sstring to_lower_sstring(std::string_view sv);

// refer to https://docs.aws.amazon.com/AmazonS3/latest/userguide/bucketnamingrules.html
bool validate_bucket_name(std::string_view bucket) noexcept;
bool validate_user_id(std::string_view user_id) noexcept;
bool validate_secret_key(std::string_view secret_key) noexcept;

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

} // namespace s3
