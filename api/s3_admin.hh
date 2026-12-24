/*
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

#pragma once

namespace s3 {
class controller;
}

namespace seastar::httpd {
class routes;
}

namespace api {
struct http_context;

void set_s3_admin(http_context& ctx, seastar::httpd::routes& r, s3::controller& ctl);
void unset_s3_admin(http_context& ctx, seastar::httpd::routes& r);

} // namespace api
