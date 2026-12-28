find_package(rapidxml REQUIRED)

add_library(s3 STATIC)
target_sources(s3
  PRIVATE
    api_admin.cc
    api_router.cc
    base_handler.cc
    bucket_handler.cc
    cache/bucket_cache.cc
    cache/user_cache.cc
    controller.cc
    internal/bucket.cc
    internal/common.cc
    internal/object.cc
    internal/objects_list.cc
    internal/schema.cc
    internal/user.cc
    object_handler.cc
    op_tracker.cc
    server.cc
    service_handler.cc
    sigv4.cc
    util/crypto.cc
    util/http.cc
    util/string.cc
    util/time.cc
    ${cql_grammar_srcs})
target_include_directories(s3
  PUBLIC
    ${CMAKE_SOURCE_DIR}
    ${CMAKE_BINARY_DIR}
  PRIVATE
    ${RAPIDJSON_INCLUDE_DIRS})
target_link_libraries(s3
  cql3
  idl
  Seastar::seastar
  xxHash::xxhash
  absl::headers
  rapidxml::rapidxml)

check_headers(check-headers s3
  GLOB_RECURSE ${CMAKE_CURRENT_SOURCE_DIR}/*.hh)
