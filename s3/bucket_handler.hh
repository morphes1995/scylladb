#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <string_view>
#include <variant>
#include <vector>

#include "base_handler.hh"
#include "internal/objects_list.hh"

namespace s3 {

inline constexpr uint32_t default_max_keys = 1000;

// Parsed S3 ListObjects (v1 or v2) request parameters together with the derived
// clustering-key scan bounds passed to `s3::internal::list_objects`.
struct list_objects_params {
    bool is_v2 = true;
    // `prefix`: limits returned keys (and CommonPrefixes) to those starting
    // with this string. Empty means no prefix restriction.
    sstring prefix;
    // `delimiter`: substring (typically "/") used to group keys into
    // <CommonPrefixes>. Empty disables grouping and lists flat keys.
    sstring delimiter;
    // `marker` (v1 only): key (or CommonPrefix) to start listing after (exclusive).
    sstring marker;
    // `start-after` (v2 only): key to start listing strictly after (exclusive).
    // Ignored when `continuation_token` is provided.
    sstring start_after;
    // `continuation-token` (v2 only): opaque Base64 token from a prior response's
    // <NextContinuationToken> (tagged 'O' for object key or 'P' for prefix).
    // Takes precedence over `start_after`.
    sstring continuation_token;
    // `encoding-type`: optional; when set to "url", keys, Prefix, Delimiter,
    // Marker/NextMarker, StartAfter, and CommonPrefixes/Prefix are form-URL-encoded in XML.
    sstring encoding_type;
    // `max-keys`: maximum combined count of <Contents> + <CommonPrefixes>
    // entries per page (defaults to and capped at 1000; 0 returns empty page).
    uint32_t max_keys = default_max_keys;
    // `fetch-owner`: whether to include <Owner> elements inside <Contents>
    // (always true for v1; controlled by `fetch-owner=true` for v2).
    bool fetch_owner = false;

    // below are derived clustering key range bounds on `object` (CLUSTERING ORDER BY object ASC)

    // Initial lower bound on the `object` clustering column, combining
    // `prefix` with `marker` (v1) or `continuation_token`/`start_after` (v2).
    // Empty with `lower_inclusive == true` represents an open start (-inf).
    sstring lower_key;
    // Whether `lower_key` is inclusive (`>= lower_key`) or exclusive(`> lower_key`).
    bool lower_inclusive = true;

    // Exclusive upper bound (`< *prefix_upper`) derived from `prefix` via
    // `smallest_str_strictly_greater_than()`. std::nullopt means no finite upper bound.
    std::optional<sstring> prefix_upper;
    // True when the effective range `[lower_key, prefix_upper)` is provably
    // empty (e.g., `lower_key >= *prefix_upper` or an un-increasible prefix bound),
    // allowing an immediate empty response without querying any shard.
    bool empty_range = false;
};

class bucket_handler : public base_handler {
public:
    explicit bucket_handler(
            service::storage_proxy& proxy,
            op_tracker& op_tracker,
            bucket_cache& cache,
            user_cache& user_cache,
            std::optional<seastar::smp_service_group> ssg = std::nullopt)
        : base_handler(proxy, op_tracker, cache, user_cache, ssg) {}

protected:
    bool needs_bucket_check(const s3_req_state& req_state) const noexcept override;
    bool needs_bucket_tracking(const s3_req_state& req_state) const noexcept override;
    future<s3_op_handle_result> do_handle(s3_req_state& req_state) override;

private:
    future<s3_op_handle_result> handle_create_bucket(const s3_req_state& req_state);
    future<s3_op_handle_result> handle_delete_bucket(const s3_req_state& req_state);
    future<s3_op_handle_result> handle_head_bucket(const s3_req_state& req_state);
    future<s3_op_handle_result> handle_get_bucket_location(const s3_req_state& req_state);
    future<s3_op_handle_result> handle_list_objects(const s3_req_state& req_state, bool is_v2);
    static std::variant<list_objects_params, s3_op_handle_result> parse_list_objects_params_common(const request& req, bool is_v2);
    static std::variant<list_objects_params, s3_op_handle_result> parse_list_objects_params_v1(const request& req);
    static std::variant<list_objects_params, s3_op_handle_result> parse_list_objects_params_v2(const request& req);
    static sstring build_bucket_location_xml(std::string_view region);
    static sstring build_list_objects_xml(
            const sstring& bucket,
            const sstring& owner_id,
            const sstring& owner_display_name,
            const list_objects_params& params,
            const std::vector<internal::list_entry>& entries,
            bool is_truncated);
};

} // namespace s3
