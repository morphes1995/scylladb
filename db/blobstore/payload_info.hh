#pragma once

#include "seastar/core/sstring.hh"
#include "schema/schema.hh"
#include "utils/managed_bytes.hh"

using namespace  seastar;

namespace db{

using blob_id_type = uint64_t;
using blob_offset_type = uint64_t;

struct object_meta_columns {
    const column_definition* inlined;
    const column_definition* payload;
    const column_definition* blob_id;
    const column_definition* offset;
    const column_definition* size;

    explicit object_meta_columns(const schema& s)
        : inlined(s.get_column_definition(bytes("inlined")))
        , payload(s.get_column_definition(bytes("payload")))
        , blob_id(s.get_column_definition(bytes("blob_id")))
        , offset(s.get_column_definition(bytes("offset")))
        , size(s.get_column_definition(bytes("size"))) {}
};



// keep track of state when row payload flush to blobstore from memtable
struct payload_flush_state {
    sstring current_blob;
    uint64_t bytes = 0; // bytes written to current_blob
};

struct payload_pos{
    blob_id_type blob_id;
    blob_offset_type offset;
};


}
