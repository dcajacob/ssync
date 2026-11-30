-- Wireshark dissector for the Space Sync (ssync) UDP wire protocol, version 2.
--
-- Install: copy this file into Wireshark's personal Lua plugins folder
-- (Help > About Wireshark > Folders), or load it for one run with
--   tshark -X lua_script:tools/wireshark/ssync.lua -r capture.pcap
--
-- The wire format is specified in docs/draft-space-sync-transport-00.md and
-- implemented in src/ssync/space_sync/frames.py. All integers are unsigned,
-- network byte order. Only version 2 is decoded; any other version is flagged
-- as unsupported and left undecoded.
--
-- Written against the Lua API of Wireshark 3.6 and later; it avoids operators
-- that only exist in newer Lua versions.

local SSYNC_VERSION = 2
local DEFAULT_UDP_PORT = 9000
local HEADER_LEN = 10
local ID_LEN = 16
local MAX_RANGES_PER_FRAME = 2048

local ssync = Proto("ssync", "Space Sync")

-- Enumerations (src/ssync/space_sync/types.py) --------------------------------

local FRAME_METADATA, FRAME_DATA, FRAME_REQUEST, FRAME_STATUS, FRAME_FEC, FRAME_BEACON =
    1, 2, 3, 4, 5, 10
local frame_types = {
    [FRAME_METADATA] = "METADATA",
    [FRAME_DATA] = "DATA",
    [FRAME_REQUEST] = "REQUEST",
    [FRAME_STATUS] = "STATUS",
    [FRAME_FEC] = "FEC",
    [FRAME_BEACON] = "BEACON",
}
local fec_schemes = { [0] = "NONE", [1] = "RS_GF256", [2] = "XOR" }
local checksum_types = { [0] = "NONE", [1] = "CRC32", [2] = "SHA256" }
local checksum_sizes = { [0] = 0, [1] = 4, [2] = 32 }
local content_kinds = { [0] = "FILE", [1] = "DIRECTORY_LISTING", [2] = "QUEUE_LISTING" }
local metadata_tags = {
    [1] = "MISSION_TAG",
    [2] = "USER_NOTE",
    [3] = "SOURCE_MTIME_NS",
    [4] = "REPLY_PORT",
    [5] = "PRIMARY_FRONTIER",
    [6] = "IN_REPLY_TO",
    [7] = "CONTENT_KIND",
    [8] = "BLOCK_CHUNKS",
    [9] = "BLOCK_CRCS",
    [10] = "DESTINATION",
    [11] = "FEC_SCHEME",
}
local request_ops = {
    [1] = "FILE_INFO",
    [2] = "LIST",
    [3] = "GET",
    [4] = "CANCEL",
    [5] = "QUEUE_INFO",
    [6] = "DELETE",
    [7] = "TAKE",
    [8] = "FETCH_STATUS",
}
local request_tags = {
    [1] = "PATH",
    [2] = "INCLUDE_CHECKSUM",
    [3] = "RECURSIVE",
    [4] = "PATTERN",
    [5] = "SAVE_AS",
    [6] = "TRANSFER_ID",
    [7] = "RATE_LIMIT",
}
local STATUS_TRANSFER, STATUS_FILE_INFO, STATUS_RESULT, STATUS_BINDING = 0, 1, 2, 3
local status_kinds = {
    [STATUS_TRANSFER] = "TRANSFER",
    [STATUS_FILE_INFO] = "FILE_INFO_RESPONSE",
    [STATUS_RESULT] = "REQUEST_RESULT",
    [STATUS_BINDING] = "FETCH_BINDING",
}
local transfer_states = {
    [0] = "INCOMPLETE",
    [1] = "COMPLETE",
    [2] = "HASH_MISMATCH",
    [3] = "PENDING_METADATA",
    [4] = "KEEPALIVE",
}
local result_codes = {
    [0] = "ACCEPTED",
    [1] = "NOT_FOUND",
    [2] = "NOT_PERMITTED",
    [3] = "NOT_SUPPORTED",
    [4] = "BUSY",
    [5] = "TOO_LARGE",
    [6] = "BAD_REQUEST",
    [7] = "SUPERSEDED",
    [8] = "CANCELLED",
}
local capabilities = {
    { 0x01, "RECEIVES" },
    { 0x02, "FEEDBACK" },
    { 0x04, "SENDS" },
    { 0x08, "SERVES_REQUESTS" },
    { 0x10, "CALLING" },
}

-- Fields ----------------------------------------------------------------------

local f = {
    -- Common header
    magic = ProtoField.string("ssync.magic", "Magic"),
    version = ProtoField.uint8("ssync.version", "Version", base.DEC),
    type = ProtoField.uint8("ssync.type", "Frame type", base.DEC, frame_types),
    flags = ProtoField.uint8("ssync.flags", "Flags", base.HEX),
    reserved = ProtoField.uint8("ssync.reserved", "Reserved", base.HEX),
    payload_length = ProtoField.uint32("ssync.payload_length", "Payload length", base.DEC),
    payload = ProtoField.bytes("ssync.payload", "Undecoded payload"),

    -- Identifiers shared between frame types
    transfer_id = ProtoField.bytes("ssync.transfer_id", "Transfer ID"),
    token = ProtoField.bytes("ssync.token", "Request token"),

    -- TLVs (METADATA tagged fields and REQUEST fields)
    tlv_value = ProtoField.bytes("ssync.tlv.value", "Value"),
    tlv_length = ProtoField.uint16("ssync.tlv.length", "Length", base.DEC),

    -- METADATA
    md_file_size = ProtoField.uint64("ssync.metadata.file_size", "File size", base.DEC),
    md_chunk_size = ProtoField.uint32("ssync.metadata.chunk_size", "Chunk size", base.DEC),
    md_total_chunks = ProtoField.uint32("ssync.metadata.total_chunks", "Total chunks", base.DEC),
    md_checksum_type = ProtoField.uint8(
        "ssync.metadata.checksum_type", "Checksum type", base.DEC, checksum_types
    ),
    md_digest_size = ProtoField.uint8("ssync.metadata.digest_size", "Digest size", base.DEC),
    md_digest = ProtoField.bytes("ssync.metadata.digest", "Whole-file digest"),
    md_digest_pending = ProtoField.bool("ssync.metadata.digest_pending", "Digest pending"),
    md_name_length = ProtoField.uint16(
        "ssync.metadata.file_name_length", "File name length", base.DEC
    ),
    md_name = ProtoField.string("ssync.metadata.file_name", "File name"),
    md_tlv_length = ProtoField.uint16("ssync.metadata.tlv_length", "Tagged fields length", base.DEC),
    md_tag = ProtoField.uint8("ssync.metadata.tag", "Tag", base.DEC, metadata_tags),
    md_mission_tag = ProtoField.bytes("ssync.metadata.mission_tag", "Mission tag"),
    md_user_note = ProtoField.bytes("ssync.metadata.user_note", "User note"),
    md_destination = ProtoField.string("ssync.metadata.destination", "Destination path"),
    md_mtime_ns = ProtoField.uint64(
        "ssync.metadata.source_mtime_ns", "Source mtime (ns since epoch)", base.DEC
    ),
    md_mtime = ProtoField.absolute_time("ssync.metadata.source_mtime", "Source mtime", base.UTC),
    md_reply_port = ProtoField.uint16("ssync.metadata.reply_port", "Reply UDP port", base.DEC),
    md_frontier = ProtoField.uint32(
        "ssync.metadata.primary_frontier", "Primary frontier (chunks sent, exclusive)", base.DEC
    ),
    md_in_reply_to = ProtoField.bytes("ssync.metadata.in_reply_to", "In reply to request token"),
    md_content_kind = ProtoField.uint8(
        "ssync.metadata.content_kind", "Content kind", base.DEC, content_kinds
    ),
    md_block_chunks = ProtoField.uint32(
        "ssync.metadata.block_chunks", "Chunks per digest block", base.DEC
    ),
    md_block_first = ProtoField.uint32(
        "ssync.metadata.block_crcs.first_block", "First block index", base.DEC
    ),
    md_block_count = ProtoField.uint32(
        "ssync.metadata.block_crcs.count", "Block digests in this frame", base.DEC
    ),
    md_block_crc = ProtoField.uint32("ssync.metadata.block_crc", "Block CRC-32", base.HEX),
    md_fec_scheme = ProtoField.uint8(
        "ssync.metadata.fec.scheme", "FEC scheme", base.DEC, fec_schemes
    ),
    md_fec_k = ProtoField.uint8("ssync.metadata.fec.data_shards", "FEC data shards (k)", base.DEC),
    md_fec_m = ProtoField.uint8(
        "ssync.metadata.fec.parity_shards", "FEC parity shards (m)", base.DEC
    ),

    -- DATA
    data_chunk_index = ProtoField.uint32("ssync.data.chunk_index", "Chunk index", base.DEC),
    data_length = ProtoField.uint16("ssync.data.length", "Chunk payload length", base.DEC),
    data_payload = ProtoField.bytes("ssync.data.payload", "Chunk payload"),

    -- FEC
    fec_block_start = ProtoField.uint32(
        "ssync.fec.block_start_chunk", "Block start chunk", base.DEC
    ),
    fec_scheme = ProtoField.uint8("ssync.fec.scheme", "FEC scheme", base.DEC, fec_schemes),
    fec_block_k = ProtoField.uint8("ssync.fec.block_k", "Block data chunks (k)", base.DEC),
    fec_parity_index = ProtoField.uint8("ssync.fec.parity_index", "Parity index", base.DEC),
    fec_length = ProtoField.uint16("ssync.fec.length", "Parity payload length", base.DEC),
    fec_payload = ProtoField.bytes("ssync.fec.payload", "Parity payload"),

    -- REQUEST
    req_op = ProtoField.uint8("ssync.request.op", "Operation", base.DEC, request_ops),
    req_flags = ProtoField.uint8("ssync.request.flags", "Request flags", base.HEX),
    req_flag_binding = ProtoField.bool(
        "ssync.request.flags.want_binding", "WANT_BINDING (return transfer ID)", 8, nil, 0x02
    ),
    req_flag_now = ProtoField.bool(
        "ssync.request.flags.now", "NOW (pre-empt current work)", 8, nil, 0x01
    ),
    req_fields_length = ProtoField.uint16(
        "ssync.request.fields_length", "Fields length", base.DEC
    ),
    req_tag = ProtoField.uint8("ssync.request.field", "Field", base.DEC, request_tags),
    req_path = ProtoField.string("ssync.request.path", "Path"),
    req_include_checksum = ProtoField.bool("ssync.request.include_checksum", "Include checksum"),
    req_recursive = ProtoField.bool("ssync.request.recursive", "Recursive"),
    req_pattern = ProtoField.string("ssync.request.pattern", "Pattern"),
    req_save_as = ProtoField.string("ssync.request.save_as", "Save as"),
    req_rate_limit_bps = ProtoField.uint64(
        "ssync.request.rate_limit_bps", "Rate limit (bps)", base.DEC
    ),
    req_rate_limit_group = ProtoField.bytes("ssync.request.rate_limit_group", "Rate limit group"),

    -- STATUS
    st_kind = ProtoField.uint8("ssync.status.kind", "Kind", base.DEC, status_kinds),
    st_state = ProtoField.uint8("ssync.status.state", "State", base.DEC, transfer_states),
    st_result = ProtoField.uint8("ssync.status.result", "Result", base.DEC, result_codes),
    st_range_count = ProtoField.uint16("ssync.status.range_count", "Range count", base.DEC),
    st_range_start = ProtoField.uint32("ssync.status.range.start", "First missing chunk", base.DEC),
    st_range_end = ProtoField.uint32(
        "ssync.status.range.end", "End of range (exclusive)", base.DEC
    ),
    st_missing_chunks = ProtoField.uint32(
        "ssync.status.missing_chunks", "Missing chunks requested", base.DEC
    ),
    fi_exists = ProtoField.bool("ssync.status.file_info.exists", "Exists"),
    fi_has_sha256 = ProtoField.bool("ssync.status.file_info.has_sha256", "Has SHA-256"),
    fi_size = ProtoField.uint64("ssync.status.file_info.size", "File size", base.DEC),
    fi_mtime_ns = ProtoField.uint64(
        "ssync.status.file_info.mtime_ns", "mtime (ns since epoch)", base.DEC
    ),
    fi_sha256 = ProtoField.bytes("ssync.status.file_info.sha256", "SHA-256"),
    fi_path_length = ProtoField.uint16(
        "ssync.status.file_info.path_length", "Path length", base.DEC
    ),
    fi_path = ProtoField.string("ssync.status.file_info.path", "Path"),

    -- BEACON
    bc_node_id = ProtoField.bytes("ssync.beacon.node_id", "Node ID"),
    bc_caps = ProtoField.uint16("ssync.beacon.capabilities", "Capabilities", base.HEX),
    bc_cap_receives = ProtoField.bool(
        "ssync.beacon.capabilities.receives", "RECEIVES (accepts incoming files)", 16, nil, 0x0001
    ),
    bc_cap_feedback = ProtoField.bool(
        "ssync.beacon.capabilities.feedback", "FEEDBACK (sends repair and completion STATUS)",
        16, nil, 0x0002
    ),
    bc_cap_sends = ProtoField.bool(
        "ssync.beacon.capabilities.sends", "SENDS (sends files)", 16, nil, 0x0004
    ),
    bc_cap_serves = ProtoField.bool(
        "ssync.beacon.capabilities.serves_requests", "SERVES_REQUESTS (answers LIST and GET)",
        16, nil, 0x0008
    ),
    bc_cap_calling = ProtoField.bool(
        "ssync.beacon.capabilities.calling", "CALLING (transmitting on its own account)",
        16, nil, 0x0010
    ),
    bc_peer_age = ProtoField.uint32(
        "ssync.beacon.peer_age_ms", "Time since peer's last beacon (ms)", base.DEC
    ),
    bc_sending = ProtoField.uint16(
        "ssync.beacon.sending_transfers", "Files being sent", base.DEC
    ),
}

local field_list = {}
for _, field in pairs(f) do
    field_list[#field_list + 1] = field
end
ssync.fields = field_list

local e = {
    version = ProtoExpert.new(
        "ssync.unsupported_version", "Unsupported Space Sync version (only version 2 is decoded)",
        expert.group.PROTOCOL, expert.severity.ERROR
    ),
    length = ProtoExpert.new(
        "ssync.bad_length", "Length field does not match the frame",
        expert.group.MALFORMED, expert.severity.ERROR
    ),
    malformed = ProtoExpert.new(
        "ssync.malformed", "Malformed Space Sync frame",
        expert.group.MALFORMED, expert.severity.ERROR
    ),
    unknown_type = ProtoExpert.new(
        "ssync.unknown_type", "Unknown frame type (receivers ignore it)",
        expert.group.UNDECODED, expert.severity.WARN
    ),
    nonzero = ProtoExpert.new(
        "ssync.nonzero_reserved", "Flags and reserved bytes are zero when sent",
        expert.group.PROTOCOL, expert.severity.NOTE
    ),
}
ssync.experts = { e.version, e.length, e.malformed, e.unknown_type, e.nonzero }

ssync.prefs.udp_port = Pref.uint("UDP port", DEFAULT_UDP_PORT, "UDP port decoded as Space Sync")
ssync.prefs.heuristic = Pref.bool(
    "Recognise Space Sync on any UDP port", true,
    "Decode a UDP datagram on any port when it starts with the Space Sync magic and its "
        .. "length matches the header. Replies often leave from a port other than 9000."
)

-- Helpers ---------------------------------------------------------------------

local function name_of(names, value)
    return names[value] or string.format("Unknown (%d)", value)
end

local function hex(range)
    return string.lower(range:bytes():tohex())
end

-- The first four bytes of an ID, enough to follow one transfer in the packet list.
local function id_prefix(range)
    return string.sub(hex(range), 1, 8)
end

local function text(range)
    return range:string(ENC_UTF_8)
end

local function add_text(tree, field, range)
    return tree:add_packet_field(field, range, ENC_UTF_8 + ENC_NA)
end

local function plural(count, noun)
    if count == 1 then
        return "1 " .. noun
    end
    return count .. " " .. noun .. "s"
end

-- Walk a run of TLVs (8-bit tag, 16-bit length, value). ``decode`` adds the
-- typed value for a tag and may return a short summary for the TLV's label.
local function dissect_tlvs(tvb, offset, length, tree, tag_field, tag_names, decode)
    local stop = offset + length
    local seen = {}
    while offset < stop do
        if stop - offset < 3 then
            tree:add_proto_expert_info(e.malformed, "Truncated TLV header")
            return seen
        end
        local tag = tvb(offset, 1):uint()
        local value_len = tvb(offset + 1, 2):uint()
        if stop - offset - 3 < value_len then
            local bad = tree:add(tag_field, tvb(offset, 1))
            bad:add(f.tlv_length, tvb(offset + 1, 2))
            bad:add_proto_expert_info(e.malformed, "TLV value runs past the end of its container")
            return seen
        end
        local sub = tree:add(ssync, tvb(offset, 3 + value_len), name_of(tag_names, tag))
        sub:add(tag_field, tvb(offset, 1))
        sub:add(f.tlv_length, tvb(offset + 1, 2))
        local summary
        if value_len > 0 then
            local value = tvb(offset + 3, value_len)
            summary = decode(tag, value, value_len, sub)
            if summary == nil then
                sub:add(f.tlv_value, value)
            end
        else
            summary = "(empty)"
        end
        if summary and summary ~= "" then
            sub:append_text(": " .. summary)
        end
        seen[tag] = true
        offset = offset + 3 + value_len
    end
    return seen
end

-- METADATA --------------------------------------------------------------------

local function decode_metadata_tlv(tag, value, len, tree)
    if tag == 1 then
        tree:add(f.md_mission_tag, value)
        return hex(value)
    elseif tag == 2 then
        tree:add(f.md_user_note, value)
        local note = value:raw()
        if string.find(note, "^[\32-\126]+$") then
            return '"' .. note .. '"'
        end
        return hex(value)
    elseif tag == 10 then
        add_text(tree, f.md_destination, value)
        return '"' .. text(value) .. '"'
    elseif tag == 11 and len == 4 then
        local scheme = value(0, 1):uint()
        local k = value(1, 1):uint()
        local m = value(2, 1):uint()
        tree:add(f.md_fec_scheme, value(0, 1))
        tree:add(f.md_fec_k, value(1, 1))
        tree:add(f.md_fec_m, value(2, 1))
        return string.format("%s %d+%d", name_of(fec_schemes, scheme), k, m)
    elseif tag == 3 and len == 8 then
        tree:add(f.md_mtime_ns, value)
        local ns = value:uint64()
        local secs = (ns / 1000000000):tonumber()
        local nsecs = (ns % 1000000000):tonumber()
        tree:add(f.md_mtime, value, NSTime.new(secs, nsecs)):set_generated()
        return tostring(ns) .. " ns"
    elseif tag == 4 and len == 2 then
        tree:add(f.md_reply_port, value)
        return tostring(value:uint())
    elseif tag == 5 and len == 4 then
        tree:add(f.md_frontier, value)
        return tostring(value:uint())
    elseif tag == 6 and len == ID_LEN then
        tree:add(f.md_in_reply_to, value)
        tree:add(f.token, value):set_hidden()
        return hex(value)
    elseif tag == 7 and len == 1 then
        tree:add(f.md_content_kind, value)
        return name_of(content_kinds, value:uint())
    elseif tag == 8 and len == 4 then
        tree:add(f.md_block_chunks, value)
        return tostring(value:uint())
    elseif tag == 9 and len >= 4 and (len - 4) % 4 == 0 then
        local first = value(0, 4):uint()
        local count = (len - 4) / 4
        tree:add(f.md_block_first, value(0, 4))
        tree:add(f.md_block_count, value, count):set_generated()
        for i = 0, count - 1 do
            local crc = value(4 + 4 * i, 4)
            tree:add(f.md_block_crc, crc):set_text(
                string.format("Block %d CRC-32: 0x%08x", first + i, crc:uint())
            )
        end
        if count == 0 then
            return "no blocks"
        end
        return string.format("blocks %d-%d", first, first + count - 1)
    elseif metadata_tags[tag] then
        tree:add(f.tlv_value, value)
        tree:add_proto_expert_info(e.malformed, "Unexpected length for " .. metadata_tags[tag])
        return ""
    end
    return nil
end

local function dissect_metadata(tvb, pinfo, tree, offset, length)
    local stop = offset + length
    local id = tvb(offset, ID_LEN)
    tree:add(f.transfer_id, id)
    tree:add(f.md_file_size, tvb(offset + 16, 8))
    tree:add(f.md_chunk_size, tvb(offset + 24, 4))
    tree:add(f.md_total_chunks, tvb(offset + 28, 4))
    tree:add(f.md_checksum_type, tvb(offset + 32, 1))
    local digest_item = tree:add(f.md_digest_size, tvb(offset + 33, 1))
    local checksum_type = tvb(offset + 32, 1):uint()
    local digest_size = tvb(offset + 33, 1):uint()
    local expected = checksum_sizes[checksum_type]
    if expected == nil then
        digest_item:add_proto_expert_info(e.malformed, "Unknown checksum type")
    elseif digest_size ~= 0 and digest_size ~= expected then
        digest_item:add_proto_expert_info(e.malformed, "Digest size does not match checksum type")
    end
    local pending = digest_size == 0 and checksum_type ~= 0
    tree:add(f.md_digest_pending, tvb(offset + 33, 1), pending):set_generated()
    local cursor = offset + 34
    pinfo.cols.info:set("METADATA " .. id_prefix(id) .. " [malformed]")
    if stop - cursor < digest_size + 2 then
        tree:add_proto_expert_info(e.malformed, "Digest runs past the end of the payload")
        return
    end
    if digest_size > 0 then
        local digest = tree:add(f.md_digest, tvb(cursor, digest_size))
        digest:append_text(" (" .. name_of(checksum_types, checksum_type) .. ")")
        cursor = cursor + digest_size
    end
    local name_len = tvb(cursor, 2):uint()
    tree:add(f.md_name_length, tvb(cursor, 2))
    cursor = cursor + 2
    if stop - cursor < name_len + 2 then
        tree:add_proto_expert_info(e.malformed, "File name runs past the end of the payload")
        return
    end
    local name = ""
    if name_len > 0 then
        name = text(tvb(cursor, name_len))
        add_text(tree, f.md_name, tvb(cursor, name_len))
        cursor = cursor + name_len
    else
        tree:add_proto_expert_info(e.malformed, "File name must not be empty")
    end
    local tlv_len = tvb(cursor, 2):uint()
    local tlv_item = tree:add(f.md_tlv_length, tvb(cursor, 2))
    cursor = cursor + 2
    local info = string.format(
        "METADATA %s name=%s size=%s chunks=%d",
        id_prefix(id), name, tostring(tvb(offset + 16, 8):uint64()), tvb(offset + 28, 4):uint()
    )
    if pending then
        info = info .. " digest=pending"
    else
        info = info .. " digest=" .. name_of(checksum_types, checksum_type)
    end
    pinfo.cols.info:set(info)
    if stop - cursor ~= tlv_len then
        tlv_item:add_proto_expert_info(e.length, "Tagged fields length does not match the payload")
        tlv_len = math.min(tlv_len, stop - cursor)
    end
    if tlv_len > 0 then
        local tlvs = tree:add(ssync, tvb(cursor, tlv_len), "Tagged fields")
        dissect_tlvs(tvb, cursor, tlv_len, tlvs, f.md_tag, metadata_tags, decode_metadata_tlv)
    end
end

-- DATA ------------------------------------------------------------------------

local function dissect_data(tvb, pinfo, tree, offset, length)
    local id = tvb(offset, ID_LEN)
    tree:add(f.transfer_id, id)
    tree:add(f.data_chunk_index, tvb(offset + 16, 4))
    local len_item = tree:add(f.data_length, tvb(offset + 20, 2))
    local chunk_len = tvb(offset + 20, 2):uint()
    local remaining = length - 22
    pinfo.cols.info:set(string.format(
        "DATA %s chunk %d (%s)", id_prefix(id), tvb(offset + 16, 4):uint(),
        plural(chunk_len, "byte")
    ))
    if chunk_len ~= remaining then
        len_item:add_proto_expert_info(e.length, "Chunk payload length does not match the payload")
        chunk_len = math.min(chunk_len, remaining)
    end
    if chunk_len > 0 then
        tree:add(f.data_payload, tvb(offset + 22, chunk_len))
    end
end

-- FEC -------------------------------------------------------------------------

local function dissect_fec(tvb, pinfo, tree, offset, length)
    local id = tvb(offset, ID_LEN)
    tree:add(f.transfer_id, id)
    local block_start = tvb(offset + 16, 4):uint()
    local scheme = tvb(offset + 20, 1):uint()
    local block_k = tvb(offset + 21, 1):uint()
    local parity_index = tvb(offset + 22, 1):uint()
    local parity_len = tvb(offset + 23, 2):uint()
    tree:add(f.fec_block_start, tvb(offset + 16, 4))
    tree:add(f.fec_scheme, tvb(offset + 20, 1))
    tree:add(f.fec_block_k, tvb(offset + 21, 1))
    tree:add(f.fec_parity_index, tvb(offset + 22, 1))
    local len_item = tree:add(f.fec_length, tvb(offset + 23, 2))
    pinfo.cols.info:set(string.format(
        "FEC %s %s block=%d (k=%d) parity=%d (%s)",
        id_prefix(id), name_of(fec_schemes, scheme), block_start, block_k,
        parity_index, plural(parity_len, "byte")
    ))
    local remaining = length - 25
    if parity_len ~= remaining then
        len_item:add_proto_expert_info(
            e.length,
            string.format("Parity length is %d, but %d bytes follow", parity_len, remaining)
        )
        parity_len = math.min(parity_len, remaining)
    end
    if parity_len > 0 then
        tree:add(f.fec_payload, tvb(offset + 25, parity_len))
    end
end

-- REQUEST ---------------------------------------------------------------------

local function first_byte_set(value)
    return value(0, 1):uint() ~= 0
end

local function dissect_request(tvb, pinfo, tree, offset, length)
    local id = tvb(offset, ID_LEN)
    tree:add(f.token, id)
    tree:add(f.req_op, tvb(offset + 16, 1))
    local flags = tree:add(f.req_flags, tvb(offset + 17, 1))
    flags:add(f.req_flag_now, tvb(offset + 17, 1))
    flags:add(f.req_flag_binding, tvb(offset + 17, 1))
    local fields_item = tree:add(f.req_fields_length, tvb(offset + 18, 2))
    local op = tvb(offset + 16, 1):uint()
    local flags_val = tvb(offset + 17, 1):uint()
    local now = flags_val % 2 == 1
    local want_binding = math.floor(flags_val / 2) % 2 == 1
    local fields_len = tvb(offset + 18, 2):uint()
    local details = {}

    local function decode(tag, value, len, sub)
        if tag == 1 then
            add_text(sub, f.req_path, value)
            details[#details + 1] = "path=" .. text(value)
            return text(value)
        elseif tag == 2 then
            local yes = first_byte_set(value)
            sub:add(f.req_include_checksum, value(0, 1), yes)
            if yes then
                details[#details + 1] = "checksum"
            end
            return tostring(yes)
        elseif tag == 3 then
            local yes = first_byte_set(value)
            sub:add(f.req_recursive, value(0, 1), yes)
            if yes then
                details[#details + 1] = "recursive"
            end
            return tostring(yes)
        elseif tag == 4 then
            add_text(sub, f.req_pattern, value)
            details[#details + 1] = "pattern=" .. text(value)
            return text(value)
        elseif tag == 5 then
            add_text(sub, f.req_save_as, value)
            details[#details + 1] = "save_as=" .. text(value)
            return text(value)
        elseif tag == 6 and len == ID_LEN then
            sub:add(f.transfer_id, value)
            details[#details + 1] = "transfer=" .. id_prefix(value)
            return hex(value)
        elseif tag == 7 and len >= 8 and len <= 24 then
            local bps = value(0, 8)
            sub:add(f.req_rate_limit_bps, bps)
            local summary = tostring(bps:uint64()) .. " bps"
            if len > 8 then
                local grp = value(8, len - 8)
                sub:add(f.req_rate_limit_group, grp)
                summary = summary .. " group=" .. hex(grp)
            end
            details[#details + 1] = "rate=" .. tostring(bps:uint64()) .. "bps"
            return summary
        end
        return nil
    end

    local remaining = length - 20
    if fields_len ~= remaining then
        fields_item:add_proto_expert_info(e.length, "Fields length does not match the payload")
        fields_len = math.min(fields_len, remaining)
    end
    if fields_len > 0 then
        local fields = tree:add(ssync, tvb(offset + 20, fields_len), "Fields")
        dissect_tlvs(tvb, offset + 20, fields_len, fields, f.req_tag, request_tags, decode)
    end
    local info = string.format("REQUEST %s %s", id_prefix(id), name_of(request_ops, op))
    if now then
        info = info .. " NOW"
    end
    if want_binding then
        info = info .. " WANT_BINDING"
    end
    if #details > 0 then
        info = info .. " " .. table.concat(details, " ")
    end
    pinfo.cols.info:set(info)
end

-- STATUS ----------------------------------------------------------------------

local function dissect_file_info(tvb, tree, offset, length)
    if length < 52 then
        tree:add_proto_expert_info(e.malformed, "File info answer is too short")
        return ""
    end
    tree:add(f.fi_exists, tvb(offset, 1))
    tree:add(f.fi_has_sha256, tvb(offset + 1, 1))
    tree:add(f.fi_size, tvb(offset + 2, 8))
    local mtime = tree:add(f.fi_mtime_ns, tvb(offset + 10, 8))
    if hex(tvb(offset + 10, 8)) == "ffffffffffffffff" then
        mtime:append_text(" (unavailable)")
    end
    local sha = tree:add(f.fi_sha256, tvb(offset + 18, 32))
    local has_sha = tvb(offset + 1, 1):uint() ~= 0
    if not has_sha then
        sha:append_text(" (absent)")
    end
    local path_item = tree:add(f.fi_path_length, tvb(offset + 50, 2))
    local path_len = tvb(offset + 50, 2):uint()
    local remaining = length - 52
    if path_len ~= remaining then
        path_item:add_proto_expert_info(e.length, "Path length does not match the payload")
        path_len = math.min(path_len, remaining)
    end
    local path = ""
    if path_len > 0 then
        path = text(tvb(offset + 52, path_len))
        add_text(tree, f.fi_path, tvb(offset + 52, path_len))
    end
    if tvb(offset, 1):uint() == 0 then
        return "path=" .. path .. " absent"
    end
    local summary = "path=" .. path .. " size=" .. tostring(tvb(offset + 2, 8):uint64())
    if has_sha then
        summary = summary .. " sha256=" .. id_prefix(tvb(offset + 18, 32))
    end
    return summary
end

local function dissect_status(tvb, pinfo, tree, offset, length)
    local id = tvb(offset, ID_LEN)
    local kind = tvb(offset + 16, 1):uint()
    local state = tvb(offset + 17, 1):uint()
    local range_count = tvb(offset + 18, 2):uint()
    local tail = offset + 20
    local tail_len = length - 20

    if kind == STATUS_FILE_INFO or kind == STATUS_BINDING then
        tree:add(f.token, id)
    elseif kind == STATUS_RESULT then
        -- Either the token of the request being answered, or the ID of the
        -- transfer being refused or cancelled; the frame does not say which.
        tree:add(f.transfer_id, id):set_text("ID (request token or transfer ID): " .. hex(id))
        tree:add(f.token, id):set_hidden()
    else
        tree:add(f.transfer_id, id)
    end
    local kind_item = tree:add(f.st_kind, tvb(offset + 16, 1))
    if kind == STATUS_RESULT then
        tree:add(f.st_result, tvb(offset + 17, 1))
    else
        tree:add(f.st_state, tvb(offset + 17, 1))
    end
    local count_item = tree:add(f.st_range_count, tvb(offset + 18, 2))
    local info = "STATUS " .. id_prefix(id) .. " "

    if kind == STATUS_TRANSFER then
        info = info .. name_of(transfer_states, state)
        if range_count > MAX_RANGES_PER_FRAME then
            count_item:add_proto_expert_info(e.malformed, "More than 2048 ranges")
        end
        if tail_len ~= range_count * 8 then
            count_item:add_proto_expert_info(e.length, "Range count does not match the payload")
        end
        local usable = math.min(range_count, math.floor(tail_len / 8))
        if usable > 0 then
            local ranges = tree:add(ssync, tvb(tail, usable * 8), "Missing ranges")
            local missing = 0
            local preview = {}
            for i = 0, usable - 1 do
                local at = tail + 8 * i
                local first = tvb(at, 4):uint()
                local last = tvb(at + 4, 4):uint()
                local item = ranges:add(
                    ssync, tvb(at, 8),
                    string.format("Chunks %d-%d (%s)", first, last - 1, plural(last - first, "chunk"))
                )
                item:add(f.st_range_start, tvb(at, 4))
                item:add(f.st_range_end, tvb(at + 4, 4))
                if first >= last then
                    item:set_text(string.format("Invalid range [%d, %d)", first, last))
                    item:add_proto_expert_info(e.malformed, "Range start must be below its end")
                else
                    missing = missing + (last - first)
                end
                if i < 3 then
                    preview[#preview + 1] = string.format("%d-%d", first, last - 1)
                end
            end
            ranges:append_text(
                string.format(": %s, %s", plural(usable, "range"), plural(missing, "chunk"))
            )
            tree:add(f.st_missing_chunks, tvb(tail, usable * 8), missing):set_generated()
            info = info .. string.format(
                " missing %s in %s: %s", plural(missing, "chunk"), plural(usable, "range"),
                table.concat(preview, ",")
            )
            if usable > 3 then
                info = info .. ",..."
            end
        end
    elseif kind == STATUS_FILE_INFO then
        info = info .. "FILE_INFO_RESPONSE "
        if range_count ~= 0 then
            count_item:add_proto_expert_info(e.malformed, "A file info answer carries no ranges")
        end
        local body = tree
        if tail_len > 0 then
            body = tree:add(ssync, tvb(tail, tail_len), "File info")
        end
        info = info .. dissect_file_info(tvb, body, tail, tail_len)
    elseif kind == STATUS_BINDING then
        info = info .. "FETCH_BINDING"
        if range_count ~= 0 or state ~= 0 or tail_len ~= ID_LEN then
            kind_item:add_proto_expert_info(e.malformed, "Malformed fetch binding")
        else
            tree:add(f.transfer_id, tvb(tail, ID_LEN))
        end
    elseif kind == STATUS_RESULT then
        info = info .. "RESULT " .. name_of(result_codes, state)
        if range_count ~= 0 or tail_len ~= 0 then
            count_item:add_proto_expert_info(e.malformed, "A request result carries no body")
        end
    else
        info = info .. "kind " .. kind
        kind_item:add_proto_expert_info(e.malformed, "Unknown STATUS kind")
        if tail_len > 0 then
            tree:add(f.payload, tvb(tail, tail_len))
        end
    end
    pinfo.cols.info:set(info)
end

-- BEACON ----------------------------------------------------------------------

local function dissect_beacon(tvb, pinfo, tree, offset)
    local id = tvb(offset, ID_LEN)
    tree:add(f.bc_node_id, id)
    local caps_range = tvb(offset + 16, 2)
    local caps = caps_range:uint()
    local caps_item = tree:add(f.bc_caps, caps_range)
    caps_item:add(f.bc_cap_receives, caps_range)
    caps_item:add(f.bc_cap_feedback, caps_range)
    caps_item:add(f.bc_cap_sends, caps_range)
    caps_item:add(f.bc_cap_serves, caps_range)
    caps_item:add(f.bc_cap_calling, caps_range)
    local names = {}
    for _, cap in ipairs(capabilities) do
        if math.floor(caps / cap[1]) % 2 == 1 then
            names[#names + 1] = cap[2]
        end
    end
    local caps_text = #names > 0 and table.concat(names, "|") or "NONE"
    caps_item:append_text(" (" .. caps_text .. ")")
    local age_range = tvb(offset + 18, 4)
    local age_item = tree:add(f.bc_peer_age, age_range)
    local age_text = age_range:uint() .. "ms"
    if hex(age_range) == "ffffffff" then
        age_text = "never"
        age_item:append_text(" (never heard the peer)")
    end
    tree:add(f.bc_sending, tvb(offset + 22, 2))
    pinfo.cols.info:set(string.format(
        "BEACON node %s caps=%s peer_age=%s sending=%d",
        id_prefix(id), caps_text, age_text, tvb(offset + 22, 2):uint()
    ))
end

-- Frame -----------------------------------------------------------------------

-- Smallest payload each frame type can have, so a short one is reported as
-- malformed instead of raising while reading its fixed fields.
local minimum_payload = {
    [FRAME_METADATA] = 38,
    [FRAME_DATA] = 22,
    [FRAME_REQUEST] = 20,
    [FRAME_STATUS] = 20,
    [FRAME_FEC] = 25,
    [FRAME_BEACON] = 24,
}

local function looks_like_ssync(tvb)
    return tvb:len() >= HEADER_LEN and tvb(0, 2):string() == "SS"
end

local function dissect(tvb, pinfo, root)
    if not looks_like_ssync(tvb) then
        return 0
    end
    local total = tvb:reported_len()
    pinfo.cols.protocol:set("SSYNC")
    local version = tvb(2, 1):uint()
    local frame_type = tvb(3, 1):uint()
    local payload_len = tvb(6, 4):uint()
    local actual = total - HEADER_LEN

    local tree = root:add(ssync, tvb(0, tvb:len()))
    tree:add(f.magic, tvb(0, 2))
    local version_item = tree:add(f.version, tvb(2, 1))
    if version ~= SSYNC_VERSION then
        version_item:add_proto_expert_info(
            e.version,
            string.format("Unsupported Space Sync version %d (only version 2 is decoded)", version)
        )
        tree:append_text(string.format(", unsupported version %d", version))
        pinfo.cols.info:set(string.format("Unsupported Space Sync version %d", version))
        if tvb:len() > 3 then
            tree:add(f.payload, tvb(3, tvb:len() - 3)):set_text(
                string.format("Not decoded: %d bytes of a version %d frame", total - 3, version)
            )
        end
        return tvb:len()
    end
    tree:add(f.type, tvb(3, 1))
    local flags_item = tree:add(f.flags, tvb(4, 1))
    tree:add(f.reserved, tvb(5, 1))
    if tvb(4, 2):uint() ~= 0 then
        flags_item:add_proto_expert_info(e.nonzero)
    end
    local length_item = tree:add(f.payload_length, tvb(6, 4))
    local type_name = frame_types[frame_type]
    tree:append_text(", " .. (type_name or string.format("unknown type %d", frame_type)))

    if payload_len ~= actual then
        length_item:add_proto_expert_info(
            e.length,
            string.format("Payload length %d, but the datagram carries %d bytes", payload_len, actual)
        )
        pinfo.cols.info:set(string.format(
            "%s [bad payload length %d, datagram carries %d]",
            type_name or "Unknown", payload_len, actual
        ))
        if tvb:len() > HEADER_LEN then
            tree:add(f.payload, tvb(HEADER_LEN, tvb:len() - HEADER_LEN))
        end
        return tvb:len()
    end
    if type_name == nil then
        tree:add_proto_expert_info(e.unknown_type)
        pinfo.cols.info:set(
            string.format("Unknown frame type %d (%s)", frame_type, plural(actual, "byte"))
        )
        if tvb:len() > HEADER_LEN then
            tree:add(f.payload, tvb(HEADER_LEN, tvb:len() - HEADER_LEN))
        end
        return tvb:len()
    end

    local body = tree
    if tvb:len() > HEADER_LEN then
        body = tree:add(ssync, tvb(HEADER_LEN, tvb:len() - HEADER_LEN), type_name)
    end
    if actual < minimum_payload[frame_type]
        or (frame_type == FRAME_BEACON and actual ~= minimum_payload[frame_type]) then
        body:add_proto_expert_info(e.malformed, type_name .. " payload has the wrong size")
        pinfo.cols.info:set(type_name .. " [malformed: wrong payload size]")
        return tvb:len()
    end
    if frame_type == FRAME_METADATA then
        dissect_metadata(tvb, pinfo, body, HEADER_LEN, actual)
    elseif frame_type == FRAME_DATA then
        dissect_data(tvb, pinfo, body, HEADER_LEN, actual)
    elseif frame_type == FRAME_REQUEST then
        dissect_request(tvb, pinfo, body, HEADER_LEN, actual)
    elseif frame_type == FRAME_STATUS then
        dissect_status(tvb, pinfo, body, HEADER_LEN, actual)
    elseif frame_type == FRAME_FEC then
        dissect_fec(tvb, pinfo, body, HEADER_LEN, actual)
    else
        dissect_beacon(tvb, pinfo, body, HEADER_LEN)
    end
    return tvb:len()
end

function ssync.dissector(tvb, pinfo, tree)
    return dissect(tvb, pinfo, tree)
end

-- Registration ----------------------------------------------------------------

-- Any port: the magic plus a payload length that matches the datagram exactly.
local function heuristic(tvb, pinfo, tree)
    if not ssync.prefs.heuristic or not looks_like_ssync(tvb) then
        return false
    end
    if tvb(6, 4):uint() ~= tvb:reported_len() - HEADER_LEN then
        return false
    end
    dissect(tvb, pinfo, tree)
    -- Keep the rest of this flow on this dissector.
    pinfo.conversation = ssync
    return true
end
ssync:register_heuristic("udp", heuristic)

-- Registering on a port also lists the protocol under "Decode As..." for UDP.
local udp_ports = DissectorTable.get("udp.port")
local registered_port = nil

local function register_port()
    if registered_port == ssync.prefs.udp_port then
        return
    end
    -- Port 0 turns the fixed port off, leaving the heuristic and "Decode As".
    if registered_port ~= nil then
        udp_ports:remove(registered_port, ssync)
    end
    registered_port = nil
    if ssync.prefs.udp_port ~= 0 then
        registered_port = ssync.prefs.udp_port
        udp_ports:add(registered_port, ssync)
    end
end

function ssync.prefs_changed()
    register_port()
end

register_port()
