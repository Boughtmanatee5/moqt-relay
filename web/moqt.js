// moqt.js: the MOQT draft-23 pieces the browser test pages need, mirroring
// the Go code in internal/wire (and internal/loc for LOC properties). A
// plain ES module with no dependencies; nothing touches the DOM or the
// network at import time, so `node --test web/` can test the codecs.
//
// IDs, lengths and timestamps are BigInt: vi64 values use all 64 bits.

// --- bytes ---

export function concat(...parts) {
  const out = new Uint8Array(parts.reduce((n, p) => n + p.length, 0));
  let off = 0;
  for (const p of parts) { out.set(p, off); off += p.length; }
  return out;
}

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();
export const utf8 = (s) => textEncoder.encode(s);
export const fromUtf8 = (b) => textDecoder.decode(b);
export const hex = (b) => Array.from(b, (x) => x.toString(16).padStart(2, "0")).join("");

// --- vi64 (T§8.1) ---
// The number of leading 1 bits in the first byte gives the length (1-9
// bytes); the remaining bits are the value, big-endian. Not the QUIC varint.

function vi64Len(v) {
  for (let n = 1; n < 9; n++) if (v < (1n << BigInt(7 * n))) return n;
  return 9;
}

export function encodeVi64(value) {
  const v = BigInt(value);
  const n = vi64Len(v);
  const out = new Uint8Array(n);
  if (n === 9) {
    out[0] = 0xff;
    for (let i = 0; i < 8; i++) out[8 - i] = Number((v >> BigInt(8 * i)) & 0xffn);
    return out;
  }
  for (let i = 0; i < n; i++) out[n - 1 - i] = Number((v >> BigInt(8 * i)) & 0xffn);
  out[0] |= (0xff << (9 - n)) & 0xff; // n-1 ones, then a zero
  return out;
}

function lenFromFirst(first) {
  let n = 1;
  while (n < 9 && (first & (0x80 >> (n - 1)))) n++;
  return n;
}

// decodeVi64 decodes from buf at off: {value, n}, or null if truncated.
export function decodeVi64(buf, off = 0) {
  if (off >= buf.length) return null;
  const n = lenFromFirst(buf[off]);
  if (off + n > buf.length) return null;
  let v = n < 9 ? BigInt(buf[off] & (0xff >> n)) : 0n;
  for (let i = 1; i < n; i++) v = (v << 8n) | BigInt(buf[off + i]);
  return { value: v, n };
}

// Bytes reads fields from an in-memory message body.
export class Bytes {
  constructor(buf) { this.buf = buf; this.off = 0; }
  get remaining() { return this.buf.length - this.off; }
  vi64() {
    const v = decodeVi64(this.buf, this.off);
    if (!v) throw new Error("truncated vi64");
    this.off += v.n;
    return v.value;
  }
  uint8() {
    if (this.off >= this.buf.length) throw new Error("truncated uint8");
    return this.buf[this.off++];
  }
  bytes(n) {
    const count = Number(n);
    if (this.off + count > this.buf.length) throw new Error("truncated bytes");
    const out = this.buf.subarray(this.off, this.off + count);
    this.off += count;
    return out;
  }
  lengthPrefixed() { return this.bytes(this.vi64()); }
  rest() { return this.bytes(this.remaining); }
  finish(what) { if (this.remaining) throw new Error(`${what}: ${this.remaining} bytes left over`); }
}

// StreamReader reads vi64s and byte runs from a ReadableStream.
export class StreamReader {
  constructor(readable) { this.reader = readable.getReader(); this.buf = new Uint8Array(0); this.done = false; }
  // fill reads until min bytes are buffered; false if the stream ended first.
  async fill(min) {
    while (this.buf.length < min) {
      if (this.done) return false;
      const { value, done } = await this.reader.read();
      if (done) { this.done = true; return this.buf.length >= min; }
      this.buf = this.buf.length ? concat(this.buf, value) : value;
    }
    return true;
  }
  // atEnd reports a clean end of stream (FIN) between fields.
  async atEnd() { return !(await this.fill(1)); }
  async need(n, what) { if (!(await this.fill(n))) throw new Error(`stream ended inside ${what}`); }
  async vi64(what = "a vi64") {
    await this.need(1, what);
    const n = lenFromFirst(this.buf[0]);
    await this.need(n, what);
    const { value } = decodeVi64(this.buf, 0);
    this.buf = this.buf.subarray(n);
    return value;
  }
  async uint8(what = "a byte") {
    await this.need(1, what);
    const b = this.buf[0];
    this.buf = this.buf.subarray(1);
    return b;
  }
  async bytes(n, what = "bytes") {
    const count = Number(n);
    await this.need(count, what);
    const out = this.buf.slice(0, count);
    this.buf = this.buf.subarray(count);
    return out;
  }
  // skip discards n bytes without keeping them (media payloads).
  async skip(n, what = "a payload") {
    let left = Number(n);
    while (left > 0) {
      if (this.buf.length === 0) {
        if (this.done) throw new Error(`stream ended inside ${what}`);
        const { value, done } = await this.reader.read();
        if (done) { this.done = true; throw new Error(`stream ended inside ${what}`); }
        this.buf = value;
      }
      const take = Math.min(left, this.buf.length);
      this.buf = this.buf.subarray(take);
      left -= take;
    }
  }
  cancel(reason) { return this.reader.cancel(reason).catch(() => {}); }
}

// --- control messages (T§9): Type (vi64), Length (vi64), body ---

export const MSG = {
  SETUP: 0x2F00n, GOAWAY: 0x10n, SUBSCRIBE: 0x03n, SUBSCRIBE_OK: 0x04n, PUBLISH_DONE: 0x0Bn,
  FETCH: 0x16n, TRACK_STATUS: 0x0Dn, REQUEST_UPDATE: 0x02n, REQUEST_OK: 0x07n, REQUEST_ERROR: 0x05n,
  NAMESPACE: 0x08n, NAMESPACE_DONE: 0x0En,
};
export const MSG_NAMES = Object.fromEntries(Object.entries(MSG).map(([name, type]) => [type, name]));

export function encodeMessage(type, body) {
  return concat(encodeVi64(type), encodeVi64(body.length), body);
}

export async function readMessage(reader) {
  const type = await reader.vi64("a message type");
  const length = await reader.vi64("a message length");
  return { type, body: await reader.bytes(length, "a message body") };
}

// --- SETUP (T§9.1): Setup Options are KVPs ---

export const OPTION_NAMES = {
  0x01n: "PATH", 0x03n: "AUTHORIZATION_TOKEN", 0x04n: "MAX_AUTH_TOKEN_CACHE_SIZE",
  0x05n: "AUTHORITY", 0x06n: "MAX_FILTER_RANGES", 0x07n: "MOQT_IMPLEMENTATION",
  0x08n: "MAX_REQUEST_UPDATES", 0x09n: "MAX_CONTROL_MESSAGE_SIZE",
};

// encodeSetup builds a SETUP with one option, MOQT_IMPLEMENTATION.
export function encodeSetup(implementation) {
  const impl = utf8(implementation);
  return encodeMessage(MSG.SETUP, concat(encodeVi64(0x07), encodeVi64(impl.length), impl));
}

// describeOptions lists Setup Options for display.
export function describeOptions(body) {
  return decodeKVPs(body).map(({ type, value, bytes }) => {
    const name = OPTION_NAMES[type] || `unknown(0x${type.toString(16)})`;
    if (bytes === undefined) return `${name} = ${value}`;
    if (type === 0x09n) { // MAX_CONTROL_MESSAGE_SIZE: a vi64 inside the bytes
      const v = decodeVi64(bytes, 0);
      return `${name} = ${v ? v.value : "(malformed)"}`;
    }
    return `${name} = "${fromUtf8(bytes)}"`;
  });
}

// --- Key-Value-Pairs (T§8.3): delta-encoded types; even types carry a
// vi64, odd ones length-prefixed bytes ---

export function decodeKVPs(buf) {
  const r = new Bytes(buf);
  const pairs = [];
  let type = 0n;
  while (r.remaining) {
    type += r.vi64();
    if (type % 2n === 0n) pairs.push({ type, value: r.vi64() });
    else pairs.push({ type, bytes: r.lengthPrefixed() });
  }
  return pairs;
}

// describeKVPs lists pairs as type=value, odd ones as a byte count.
export function describeKVPs(pairs) {
  if (!pairs.length) return "none";
  return pairs.map((p) => `0x${p.type.toString(16)}=${p.bytes === undefined ? p.value : `<${p.bytes.length} bytes>`}`).join(" ");
}

// --- Message Parameters (T§9.19): Type Delta then a type-specific value ---

export const PARAM = {
  EXPIRES: 0x08n, LARGEST_OBJECT: 0x09n, SUBSCRIBER_PRIORITY: 0x20n, LOCATION_FILTER: 0x21n,
  GROUP_ORDER: 0x22n, FILL_PARAMETERS: 0x23n,
};

export const FILTER = { NONE: 0, RELATIVE_START: 1, ABSOLUTE_START: 2, ABSOLUTE_START_GROUP_END: 3, ABSOLUTE_RANGE: 4, NEXT_OBJECT: 5 };

// encodeParams encodes [type, valueBytes] pairs, sorted by type.
function encodeParams(params) {
  const sorted = [...params].sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0));
  const parts = [encodeVi64(sorted.length)];
  let prev = 0n;
  for (const [type, value] of sorted) {
    parts.push(encodeVi64(type - prev), value);
    prev = type;
  }
  return concat(...parts);
}

// encodeLocationFilter: the type, then the fields it carries (T§9.19.9).
function encodeLocationFilter({ type, startGroup = 0n, startObject = 0n, endGroupDelta = 0n, endObject = 0n }) {
  const parts = [encodeVi64(type)];
  if (type >= FILTER.RELATIVE_START && type <= FILTER.ABSOLUTE_RANGE) parts.push(encodeVi64(startGroup));
  if (type >= FILTER.ABSOLUTE_START && type <= FILTER.ABSOLUTE_RANGE) parts.push(encodeVi64(startObject));
  if (type === FILTER.ABSOLUTE_START_GROUP_END || type === FILTER.ABSOLUTE_RANGE) parts.push(encodeVi64(endGroupDelta));
  if (type === FILTER.ABSOLUTE_RANGE) parts.push(encodeVi64(endObject));
  return concat(...parts);
}

// subscriptionParams builds SUBSCRIBE (or FILL_PARAMETERS) parameters.
function subscriptionParams({ priority, filter, groupOrder, fill }) {
  const params = [];
  if (priority !== undefined) params.push([PARAM.SUBSCRIBER_PRIORITY, new Uint8Array([priority])]);
  if (filter) params.push([PARAM.LOCATION_FILTER, encodeLocationFilter(filter)]);
  if (groupOrder) params.push([PARAM.GROUP_ORDER, new Uint8Array([groupOrder])]);
  // FILL_PARAMETERS: nested parameters encoded as if a separate message (T§9.19.15).
  if (fill) params.push([PARAM.FILL_PARAMETERS, encodeParams(subscriptionParams(fill))]);
  return params;
}

export function encodeNamespace(fields) {
  const parts = [encodeVi64(fields.length)];
  for (const field of fields) {
    const b = typeof field === "string" ? utf8(field) : field;
    parts.push(encodeVi64(b.length), b);
  }
  return concat(...parts);
}

// encodeSubscribe builds SUBSCRIBE (T§9.6). params: {priority, filter,
// groupOrder, fill: {filter, priority, groupOrder}}.
export function encodeSubscribe(requestId, namespace, name, params = {}) {
  const nameBytes = utf8(name);
  const body = concat(encodeVi64(requestId), encodeNamespace(namespace), encodeVi64(nameBytes.length), nameBytes,
    encodeParams(subscriptionParams(params)));
  return encodeMessage(MSG.SUBSCRIBE, body);
}

// decodeReplyParams reads EXPIRES and LARGEST_OBJECT (SUBSCRIBE_OK, REQUEST_OK).
function decodeReplyParams(r) {
  const out = {};
  const count = r.vi64();
  let type = 0n;
  for (let i = 0n; i < count; i++) {
    type += r.vi64();
    if (type === PARAM.EXPIRES) out.expires = r.vi64();
    else if (type === PARAM.LARGEST_OBJECT) out.largest = { group: r.vi64(), object: r.vi64() };
    else throw new Error(`unexpected reply parameter 0x${type.toString(16)}`);
  }
  return out;
}

// decodeSubscribeOK (T§9.7): Track Alias, parameters, Track Properties.
export function decodeSubscribeOK(body) {
  const r = new Bytes(body);
  const alias = r.vi64();
  const params = decodeReplyParams(r);
  const trackProperties = r.rest();
  decodeKVPs(trackProperties); // they must be well formed
  return { alias, ...params, trackProperties };
}

export const REQUEST_ERROR_NAMES = {
  0x0n: "INTERNAL_ERROR", 0x1n: "UNAUTHORIZED", 0x2n: "TIMEOUT", 0x3n: "NOT_SUPPORTED",
  0x6n: "GOING_AWAY", 0x9n: "EXCESSIVE_LOAD", 0xAn: "UNAVAILABLE", 0x10n: "DOES_NOT_EXIST",
  0x11n: "INVALID_RANGE", 0x12n: "MALFORMED_TRACK", 0x36n: "INVALID_FILTER",
};

// decodeRequestError (T§9.4): code, retry interval, reason phrase.
export function decodeRequestError(body) {
  const r = new Bytes(body);
  const code = r.vi64();
  const retry = r.vi64();
  const reason = fromUtf8(r.lengthPrefixed());
  return { code, name: REQUEST_ERROR_NAMES[code] || `unknown(0x${code.toString(16)})`, retry, reason };
}

// decodeGoaway (T§9.2): New Session URI, Timeout.
export function decodeGoaway(body) {
  const r = new Bytes(body);
  return { uri: fromUtf8(r.lengthPrefixed()), timeoutMs: r.vi64() };
}

// --- data streams (T§11) ---

export const STREAM_FETCH_HEADER = 0x05n;
export const STATUS = { NORMAL: 0n, END_OF_GROUP: 3n, END_OF_TRACK: 4n };
export const STATUS_NAMES = { 0: "Normal", 3: "EndOfGroup", 4: "EndOfTrack" };

// isSubgroupType: SUBGROUP_HEADER types are 0b0XX1XXXX (T§11.3.1).
export function isSubgroupType(type) {
  return type < 0x80n && (type & 0x10n) !== 0n;
}

// SubgroupReader reads a subgroup stream whose type has been read.
// Payloads are skipped unless keepPayloads; each object reports its size.
export class SubgroupReader {
  static async open(reader, type, { keepPayloads = false } = {}) {
    const mode = Number((type & 0x06n) >> 1n);
    if (mode === 3) throw new Error("reserved SUBGROUP_ID_MODE");
    const header = {
      hasProperties: (type & 0x01n) !== 0n,
      endOfGroup: (type & 0x08n) !== 0n,
      hasPriority: (type & 0x20n) === 0n,
      firstObject: (type & 0x40n) !== 0n,
      idMode: mode, // 0: zero, 1: the first object's ID, 2: explicit
    };
    header.alias = await reader.vi64("the Track Alias");
    header.group = await reader.vi64("the Group ID");
    header.subgroup = mode === 2 ? await reader.vi64("the Subgroup ID") : 0n;
    if (header.hasPriority) header.priority = await reader.uint8("the priority");
    return new SubgroupReader(reader, header, keepPayloads);
  }
  constructor(reader, header, keepPayloads) {
    this.reader = reader; this.header = header; this.keepPayloads = keepPayloads; this.previous = null;
  }
  // next returns the next object, or null at a clean FIN.
  async next() {
    if (await this.reader.atEnd()) return null;
    const delta = await this.reader.vi64("an Object ID delta");
    const objectId = this.previous === null ? delta : this.previous + delta + 1n;
    if (this.previous === null && this.header.idMode === 1) this.header.subgroup = objectId;
    this.previous = objectId;
    const obj = { objectId, properties: new Uint8Array(0), status: STATUS.NORMAL, size: 0 };
    if (this.header.hasProperties) obj.properties = await this.reader.bytes(await this.reader.vi64("a properties length"), "properties");
    const length = await this.reader.vi64("a payload length");
    if (length === 0n) {
      obj.status = await this.reader.vi64("an object status"); // a zero length is followed by the status (T§11.1.1)
    } else {
      obj.size = Number(length);
      if (this.keepPayloads) obj.payload = await this.reader.bytes(length, "a payload");
      else await this.reader.skip(length);
    }
    return obj;
  }
}

// FETCH serialization flags (T§11.4.1.1) and markers (T§11.4.2).
const FETCH_FLAG = { SUBGROUP_MASK: 0x03n, OBJECT_ID: 0x04n, GROUP_ID: 0x08n, PRIORITY: 0x10n, PROPERTIES: 0x20n, DATAGRAM: 0x40n };
export const RANGE_NAMES = { 0x8C: "DoesNotExist", 0x10C: "Unknown", 0x20C: "TimedOut", 0x40C: "Gone" };
const MAX_VI64 = (1n << 64n) - 1n;

// FetchReader reads a FETCH stream (a fill, or a FETCH's response) after
// its type, starting with the Request ID. Entries mirror wire.FetchEntry:
// {kind: "object" | "endOfGroup" | "endOfTrack" | "endOfRange", ...}.
export class FetchReader {
  static async open(reader, { descending = false, keepPayloads = false } = {}) {
    const requestId = await reader.vi64("the Request ID");
    return new FetchReader(reader, requestId, descending, keepPayloads);
  }
  constructor(reader, requestId, descending, keepPayloads) {
    Object.assign(this, { reader, requestId, descending, keepPayloads });
    this.state = { hasEntry: false, group: 0n, object: 0n, afterEnd: false, hasSub: false, subgroup: 0n, hasPrio: false, priority: 0 };
  }
  groupDelta(delta, extra) {
    if (!this.state.hasEntry) return delta;
    return this.descending ? this.state.group - delta - extra : this.state.group + delta + extra;
  }
  // next returns the next entry, or null at a clean FIN.
  async next() {
    if (await this.reader.atEnd()) return null;
    const flags = await this.reader.vi64("serialization flags");
    const s = this.state;
    if (flags === 0x80n || flags === 0x81n) {
      if (!s.hasEntry) throw new Error("End of Group/Track with no previous entry");
      s.object = MAX_VI64; s.afterEnd = true;
      return { kind: flags === 0x80n ? "endOfGroup" : "endOfTrack" };
    }
    if (flags >= 0x80n) {
      const range = RANGE_NAMES[Number(flags)];
      if (!range) throw new Error(`undefined serialization flags 0x${flags.toString(16)}`);
      const groupDelta = await this.reader.vi64(), objectDelta = await this.reader.vi64();
      let location;
      if (!s.hasEntry) location = { group: groupDelta, object: objectDelta };
      else if (groupDelta === 0n) location = { group: s.group, object: s.object + objectDelta + 1n };
      else location = { group: this.groupDelta(groupDelta, 0n), object: objectDelta };
      Object.assign(s, { hasEntry: true, afterEnd: false, group: location.group, object: location.object });
      return { kind: "endOfRange", range, location };
    }
    if (!s.hasEntry && (!(flags & FETCH_FLAG.GROUP_ID) || !(flags & FETCH_FLAG.OBJECT_ID))) {
      throw new Error("the first object must carry absolute Group and Object IDs");
    }
    const entry = { kind: "object", datagram: (flags & FETCH_FLAG.DATAGRAM) !== 0n, subgroup: 0n, properties: new Uint8Array(0), size: 0 };
    let group = s.group, groupChanged = false;
    if (flags & FETCH_FLAG.GROUP_ID) { group = this.groupDelta(await this.reader.vi64(), 1n); groupChanged = true; }
    if (!entry.datagram) {
      const mode = flags & FETCH_FLAG.SUBGROUP_MASK;
      if (mode === 1n || mode === 2n) {
        if (!s.hasSub) throw new Error("subgroup refers to a previous object that has none");
        entry.subgroup = s.subgroup + (mode === 2n ? 1n : 0n);
      } else if (mode === 3n) entry.subgroup = await this.reader.vi64();
    }
    let object;
    if (flags & FETCH_FLAG.OBJECT_ID) {
      const delta = await this.reader.vi64();
      object = groupChanged ? delta : s.object + delta + 2n; // T§11.4.1.1
    } else if (groupChanged && s.afterEnd) object = 0n;
    else object = s.object + 1n;
    if (flags & FETCH_FLAG.PRIORITY) entry.priority = await this.reader.uint8();
    else if (s.hasPrio) entry.priority = s.priority;
    else throw new Error("priority refers to a previous object that doesn't exist");
    if (flags & FETCH_FLAG.PROPERTIES) entry.properties = await this.reader.bytes(await this.reader.vi64(), "properties");
    const length = await this.reader.vi64("a payload length");
    entry.size = Number(length);
    if (this.keepPayloads) entry.payload = await this.reader.bytes(length, "a payload");
    else await this.reader.skip(length);
    entry.location = { group, object };
    Object.assign(s, { hasEntry: true, afterEnd: false, group, object, hasPrio: true, priority: entry.priority });
    if (!entry.datagram) { s.hasSub = true; s.subgroup = entry.subgroup; }
    return entry;
  }
}

// --- LOC-05 properties (internal/loc) ---

export const LOC = { TIMESCALE: 0x08n, FRAME_MARKING: 0x09n, VIDEO_CONFIG: 0x0Dn, AUDIO_CONFIG: 0x0Fn, TIMESTAMP: 0x10n };
const IMMUTABLE_PROPERTIES = 0x0Bn;

// locPairs decodes properties with an IMMUTABLE_PROPERTIES container's
// contents flattened in.
function locPairs(buf) {
  const out = [];
  for (const pair of decodeKVPs(buf)) {
    if (pair.type === IMMUTABLE_PROPERTIES) out.push(...decodeKVPs(pair.bytes));
    else out.push(pair);
  }
  return out;
}

// parseLOCObject reads an object's TIMESTAMP (µs) and frame marking (RFC
// 9626 short form: S 0x80, E 0x40, I 0x20, D 0x10).
export function parseLOCObject(buf) {
  const out = { timestamp: null, marking: null, key: false };
  for (const pair of locPairs(buf)) {
    if (pair.type === LOC.TIMESTAMP) out.timestamp = pair.value;
    if (pair.type === LOC.FRAME_MARKING && pair.bytes.length === 1) {
      const b = pair.bytes[0];
      out.marking = { start: !!(b & 0x80), end: !!(b & 0x40), independent: !!(b & 0x20), discardable: !!(b & 0x10) };
      out.key = out.marking.independent;
    }
  }
  return out;
}

// parseLOCTrack reads a track's codec configs and TIMESCALE.
export function parseLOCTrack(buf) {
  const out = {};
  for (const pair of locPairs(buf)) {
    if (pair.type === LOC.VIDEO_CONFIG) out.videoConfig = pair.bytes;
    if (pair.type === LOC.AUDIO_CONFIG) out.audioConfig = pair.bytes;
    if (pair.type === LOC.TIMESCALE) out.timescale = pair.value;
  }
  return out;
}

// describeAVCC: the avc1 codec string from an avcC record's profile,
// compatibility and level bytes.
export function describeAVCC(record) {
  if (record.length < 4 || record[0] !== 1) return { error: "not an avcC record" };
  return { codec: `avc1.${hex(record.subarray(1, 4))}` };
}

const AAC_OBJECT_TYPES = { 1: "AAC Main", 2: "AAC-LC", 3: "AAC SSR", 4: "AAC LTP", 5: "HE-AAC (SBR)", 29: "HE-AACv2 (PS)" };
const AAC_FREQUENCIES = [96000, 88200, 64000, 48000, 44100, 32000, 24000, 22050, 16000, 12000, 11025, 8000, 7350];

// describeASC: an AudioSpecificConfig's object type, sample rate and channels.
export function describeASC(config) {
  let pos = 0, short = false;
  const read = (n) => {
    let v = 0;
    for (let i = 0; i < n; i++) {
      const byte = config[pos >> 3];
      if (byte === undefined) { short = true; v <<= 1; continue; }
      v = (v << 1) | ((byte >> (7 - (pos & 7))) & 1);
      pos++;
    }
    return v;
  };
  let objectType = read(5);
  if (objectType === 31) objectType = 32 + read(6);
  const frequencyIndex = read(4);
  const samplerate = frequencyIndex === 15 ? read(24) : AAC_FREQUENCIES[frequencyIndex];
  const channels = read(4);
  if (short) return { error: "truncated AudioSpecificConfig" };
  return { codec: `mp4a.40.${objectType}`, name: AAC_OBJECT_TYPES[objectType] || `audio object type ${objectType}`, samplerate, channels };
}

// --- MSF catalog (internal/msf) ---

// validateCatalog lists what MSF-02 requires and the catalog lacks
// (M§5.1, Table 6), plus initRefs that name no initDataList entry.
export function validateCatalog(catalog) {
  const problems = [];
  if (!catalog || typeof catalog !== "object") return ["not a JSON object"];
  if (!catalog.version) problems.push("no version");
  if (!Array.isArray(catalog.tracks)) problems.push("no tracks array");
  const initIds = new Set((catalog.initDataList || []).map((entry) => entry.id));
  for (const [index, track] of (catalog.tracks || []).entries()) {
    const label = `track ${index} (${track.name ?? "?"})`;
    if (!track.name) problems.push(`${label}: no name`);
    if (!track.packaging) problems.push(`${label}: no packaging`);
    if (typeof track.isLive !== "boolean") problems.push(`${label}: no isLive`);
    const needs = track.packaging === "loc" && track.role === "video" ? ["codec", "bitrate", "framerate"]
      : track.packaging === "loc" && track.role === "audio" ? ["codec", "bitrate", "samplerate", "channelConfig"] : [];
    for (const field of needs) if (track[field] === undefined || track[field] === "") problems.push(`${label}: loc ${track.role} track needs ${field}`);
    if (track.targetLatency !== undefined && track.buffers !== undefined) problems.push(`${label}: both targetLatency and buffers`);
    if (track.initRef !== undefined && !initIds.has(track.initRef)) problems.push(`${label}: initRef "${track.initRef}" isn't in initDataList`);
  }
  return problems;
}

// --- a session (browser only) ---

// fetchCertificateHash gets the relay's dev certificate hash over plain
// HTTP (the relay's -dev-cert, served at /certificate.sha256).
export async function fetchCertificateHash(relay) {
  const res = await fetch(`http://${relay}/certificate.sha256`, { cache: "no-store" });
  if (!res.ok) throw new Error(`hash fetch: HTTP ${res.status}`);
  const base64 = (await res.text()).trim();
  return { base64, bytes: Uint8Array.from(atob(base64), (c) => c.charCodeAt(0)) };
}

// streamErrorText names how a stream failed.
export function streamErrorText(err) {
  if (err && err.streamErrorCode !== undefined && err.streamErrorCode !== null) return `reset with code ${err.streamErrorCode}`;
  return err && err.message ? err.message : String(err);
}

// Session is a client MOQT session over WebTransport: SETUP, then requests
// on bidirectional streams, and the relay's data streams routed to the
// subscription (by Track Alias) or fill (by Request ID) they belong to.
export class Session {
  static async connect(relay, { implementation = "moqt-relay/debug-page", log = () => {} } = {}) {
    const hash = await fetchCertificateHash(relay);
    const wt = new WebTransport(`https://${relay}/moq`, {
      serverCertificateHashes: [{ algorithm: "sha-256", value: hash.bytes }],
      protocols: ["moqt-23"], // WT-Available-Protocols
    });
    wt.closed.catch(() => {});
    await wt.ready;
    const session = new Session(wt, log);
    session.certificateHash = hash.base64;
    await session.setup(implementation);
    return session;
  }

  constructor(wt, log) {
    this.wt = wt;
    this.log = log;
    this.nextRequestId = 0n; // a client's Request IDs are even (T§6.4.2.1)
    this.fills = new Map(); // Request ID → handler
    this.aliases = new Map(); // Track Alias → handler
    this.waitingStreams = new Map(); // Track Alias → [resolve], for streams before SUBSCRIBE_OK
    this.closed = false;
  }

  get protocol() { return this.wt.protocol; }

  async setup(implementation) {
    const ctrl = await this.wt.createUnidirectionalStream();
    this.controlWriter = ctrl.getWriter(); // kept open: closing it ends the session (T§6.3)
    await this.controlWriter.write(encodeSetup(implementation));
    this.incoming = this.wt.incomingUnidirectionalStreams.getReader();
    const { value: stream, done } = await this.incoming.read();
    if (done) throw new Error("no control stream from the relay");
    this.control = new StreamReader(stream);
    const { type, body } = await readMessage(this.control);
    if (type !== MSG.SETUP) throw new Error(`first message 0x${type.toString(16)}, want SETUP`);
    this.setupOptions = describeOptions(body);
    this.acceptStreams();
    this.readControl();
  }

  // readControl reads the relay's control stream after SETUP: GOAWAY.
  async readControl() {
    try {
      while (!(await this.control.atEnd())) {
        const { type, body } = await readMessage(this.control);
        if (type === MSG.GOAWAY) {
          const goaway = decodeGoaway(body);
          this.log(`GOAWAY: uri "${goaway.uri || "(same URL)"}", timeout ${goaway.timeoutMs} ms`);
        } else this.log(`control message 0x${type.toString(16)}`);
      }
    } catch (err) { if (!this.closed) this.log(`control stream: ${streamErrorText(err)}`); }
  }

  // acceptStreams routes each incoming unidirectional stream.
  async acceptStreams() {
    try {
      for (;;) {
        const { value: stream, done } = await this.incoming.read();
        if (done) return;
        this.routeStream(new StreamReader(stream));
      }
    } catch (err) { if (!this.closed) this.log(`incoming streams: ${streamErrorText(err)}`); }
  }

  async routeStream(reader) {
    try {
      const type = await reader.vi64("a stream type");
      if (type === STREAM_FETCH_HEADER) {
        const requestId = await reader.vi64("the Request ID");
        const handler = this.fills.get(requestId);
        if (!handler) { this.log(`FETCH stream for unknown request ${requestId}: stopped`); reader.cancel(); return; }
        const fetch = new FetchReader(reader, requestId, handler.descending, handler.keepPayloads);
        handler.onStream?.(fetch);
        let entry;
        while ((entry = await fetch.next()) !== null) handler.onEntry(entry);
        handler.onEnd?.(null);
        return;
      }
      if (!isSubgroupType(type)) { this.log(`stream type 0x${type.toString(16)}: stopped`); reader.cancel(); return; }
      const subgroup = await SubgroupReader.open(reader, type);
      const handler = this.aliases.get(subgroup.header.alias) || await this.waitForAlias(subgroup.header.alias);
      if (!handler) { this.log(`stream for unknown track alias ${subgroup.header.alias}: stopped`); reader.cancel(); return; }
      subgroup.keepPayloads = handler.keepPayloads;
      handler.onStream?.(subgroup.header);
      let obj;
      while ((obj = await subgroup.next()) !== null) handler.onObject(subgroup.header, obj);
      handler.onStreamEnd?.(subgroup.header, null);
    } catch (err) {
      if (!this.closed) this.log(`data stream: ${streamErrorText(err)}`);
    }
  }

  // waitForAlias waits briefly for a SUBSCRIBE_OK naming alias: objects can
  // arrive before it (T§11).
  waitForAlias(alias) {
    return new Promise((resolve) => {
      const list = this.waitingStreams.get(alias) || [];
      list.push(resolve);
      this.waitingStreams.set(alias, list);
      setTimeout(() => resolve(this.aliases.get(alias)), 2000);
    });
  }

  registerAlias(alias, handler) {
    this.aliases.set(alias, handler);
    for (const resolve of this.waitingStreams.get(alias) || []) resolve(handler);
    this.waitingStreams.delete(alias);
  }

  // subscribe sends SUBSCRIBE and waits for the reply. handler: {onObject,
  // onStream, onStreamEnd} for live objects; fill: {onEntry, onEnd} for
  // the fill stream if params.fill is set. Returns {requestId, reply,
  // cancel}; a refusal throws an Error with .requestError.
  async subscribe(namespace, name, params, handler, fillHandler) {
    const requestId = this.nextRequestId;
    this.nextRequestId += 2n;
    if (params.fill && fillHandler) this.fills.set(requestId, { ...fillHandler, descending: params.fill.groupOrder === 2 });
    const stream = await this.wt.createBidirectionalStream();
    const writer = stream.writable.getWriter();
    const reader = new StreamReader(stream.readable);
    await writer.write(encodeSubscribe(requestId, namespace, name, params));
    const { type, body } = await readMessage(reader);
    if (type === MSG.REQUEST_ERROR) {
      this.fills.delete(requestId);
      const rejection = decodeRequestError(body);
      const err = new Error(`${rejection.name}: ${rejection.reason}`);
      err.requestError = rejection;
      throw err;
    }
    if (type !== MSG.SUBSCRIBE_OK) throw new Error(`reply 0x${type.toString(16)}, want SUBSCRIBE_OK`);
    const reply = decodeSubscribeOK(body);
    this.registerAlias(reply.alias, handler);
    const subscription = {
      requestId, reply,
      cancel: () => {
        writer.abort().catch(() => {}); // RESET_STREAM
        reader.cancel(); // STOP_SENDING
        this.aliases.delete(reply.alias);
        this.fills.delete(requestId);
      },
    };
    // Later messages on the request stream: PUBLISH_DONE, GOAWAY.
    (async () => {
      try {
        while (!(await reader.atEnd())) {
          const message = await readMessage(reader);
          handler.onMessage?.(message);
        }
      } catch (err) { /* cancelled, or the session closed */ }
    })();
    return subscription;
  }

  close(reason = "done") {
    this.closed = true;
    try { this.wt.close({ closeCode: 0, reason }); } catch { /* already closed */ }
  }
}
