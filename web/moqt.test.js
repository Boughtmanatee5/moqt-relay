// Tests for moqt.js: run with `node --test web/moqt.test.js` (Node 22+, no
// dependencies). The byte vectors come from the Go code (internal/wire), so
// the browser's codecs agree with the relay's.
import { test } from "node:test";
import assert from "node:assert/strict";
import {
  encodeVi64, decodeVi64, Bytes, StreamReader, encodeSubscribe, decodeSubscribeOK, decodeRequestError,
  readMessage, MSG, FILTER, SubgroupReader, FetchReader, STATUS, parseLOCObject, parseLOCTrack,
  describeAVCC, describeASC, validateCatalog, decodeKVPs, describeKVPs, isSubgroupType, hex,
} from "./moqt.js";

const bytes = (text) => Uint8Array.from(text.trim().split(/\s+/), (b) => parseInt(b, 16));

// streamOf makes a ReadableStream delivering buf in chunks of size chunk.
function streamOf(buf, chunk = 3) {
  let off = 0;
  return new ReadableStream({
    pull(controller) {
      if (off >= buf.length) { controller.close(); return; }
      controller.enqueue(buf.slice(off, off + chunk));
      off += chunk;
    },
  });
}

test("vi64 round trips at every length boundary", () => {
  for (const value of [0n, 127n, 128n, 16383n, 16384n, (1n << 56n) - 1n, 1n << 56n, (1n << 64n) - 1n]) {
    const encoded = encodeVi64(value);
    assert.deepEqual(decodeVi64(encoded, 0), { value, n: encoded.length });
  }
  assert.deepEqual(encodeVi64(0x80), bytes("80 80"));
  assert.equal(decodeVi64(bytes("80"), 0), null, "truncated");
});

// Go: (&wire.Subscribe{RequestID: 2, Track: bbb/catalog, Params: priority 0,
// Next Object, Fill: Relative Start 1}).AppendBody, framed.
test("SUBSCRIBE with FILL_PARAMETERS matches Go", () => {
  const encoded = encodeSubscribe(2, ["bbb"], "catalog", {
    priority: 0, filter: { type: FILTER.NEXT_OBJECT },
    fill: { filter: { type: FILTER.RELATIVE_START, startGroup: 1n } },
  });
  assert.equal(hex(encoded), hex(bytes("03 18 02 01 03 62 62 62 07 63 61 74 61 6c 6f 67 03 20 00 01 05 02 01 21 01 01")));
});

// The walkthrough SUBSCRIBE (internal/wire TestSubscribeWalkthrough).
test("SUBSCRIBE walkthrough matches Go", () => {
  const encoded = encodeSubscribe(0, ["bbb"], "video", { priority: 64, filter: { type: FILTER.NEXT_OBJECT } });
  assert.equal(hex(encoded.subarray(2)), hex(bytes("00 01 03 62 62 62 05 76 69 64 65 6f 02 20 40 01 05")));
});

test("SUBSCRIBE_OK, REQUEST_ERROR match Go", async () => {
  let message = await readMessage(new StreamReader(streamOf(bytes("04 0e 03 01 09 e1 c9 50 5a 01 0d 04 01 64 00 28"))));
  assert.equal(message.type, MSG.SUBSCRIBE_OK);
  const ok = decodeSubscribeOK(message.body);
  assert.equal(ok.alias, 3n);
  assert.deepEqual(ok.largest, { group: 29970522n, object: 1n });
  assert.equal(ok.expires, undefined);
  assert.equal(describeKVPs(decodeKVPs(ok.trackProperties)), "0xd=<4 bytes>");

  message = await readMessage(new StreamReader(streamOf(bytes("04 05 00 01 08 93 88"))));
  const empty = decodeSubscribeOK(message.body);
  assert.equal(empty.expires, 5000n);
  assert.equal(empty.largest, undefined, "no objects yet");
  assert.equal(empty.trackProperties.length, 0);

  message = await readMessage(new StreamReader(streamOf(bytes("05 10 10 00 0d 6e 6f 20 73 75 63 68 20 74 72 61 63 6b"))));
  assert.deepEqual(decodeRequestError(message.body), { code: 0x10n, name: "DOES_NOT_EXIST", retry: 0n, reason: "no such track" });
});

// Go: a SubgroupWriter with PROPERTIES, priority 128, FIRST_OBJECT: two
// objects with LOC properties, then End of Group.
test("subgroup stream with LOC properties matches Go", async () => {
  const stream = bytes(`51 03 f0 35 ba ce 66 80 00 0c 09 01 e0 07 fe 06 63 79 35 42 35 86 04 6b 65 79 21
    00 0c 09 01 c0 07 fe 06 63 79 35 42 d8 48 02 64 64 00 00 00 03`);
  for (const chunk of [1, 5, 1000]) {
    const reader = new StreamReader(streamOf(stream, chunk));
    const type = await reader.vi64();
    assert.ok(isSubgroupType(type));
    const subgroup = await SubgroupReader.open(reader, type);
    assert.deepEqual({ ...subgroup.header }, { hasProperties: true, endOfGroup: false, hasPriority: true, firstObject: true,
      idMode: 0, alias: 3n, group: 901434982n, subgroup: 0n, priority: 128 });
    const first = await subgroup.next();
    assert.equal(first.objectId, 0n);
    assert.equal(first.size, 4);
    assert.deepEqual(parseLOCObject(first.properties), { timestamp: 1798222095988102n, key: true,
      marking: { start: true, end: true, independent: true, discardable: false } });
    const second = await subgroup.next();
    assert.equal(second.objectId, 1n);
    assert.equal(parseLOCObject(second.properties).key, false);
    const endOfGroup = await subgroup.next();
    assert.equal(endOfGroup.objectId, 2n);
    assert.equal(endOfGroup.status, STATUS.END_OF_GROUP);
    assert.equal(await subgroup.next(), null, "FIN");
  }
});

// Go: explicit Subgroup ID 2, END_OF_GROUP, default priority, no properties.
test("subgroup stream with an explicit ID matches Go", async () => {
  const reader = new StreamReader(streamOf(bytes("3c 07 05 02 03 01 78 02 02 79 7a")));
  const type = await reader.vi64();
  assert.equal(type, 0x3cn);
  const subgroup = await SubgroupReader.open(reader, type, { keepPayloads: true });
  assert.equal(subgroup.header.subgroup, 2n);
  assert.equal(subgroup.header.endOfGroup, true);
  assert.equal(subgroup.header.hasPriority, false);
  const first = await subgroup.next();
  assert.equal(first.objectId, 3n);
  assert.deepEqual(first.payload, new TextEncoder().encode("x"));
  const second = await subgroup.next();
  assert.equal(second.objectId, 6n, "delta 2: 3 + 2 + 1");
  assert.equal(await subgroup.next(), null);
});

// internal/wire TestFetchExample.
test("FETCH stream example matches Go", async () => {
  const stream = bytes(`05 07 1C 03 00 80 01 61 00 01 62 04 01 01 63 80 80 81 0C 02 09 0C 00 00 01 64 80 81`);
  const reader = new StreamReader(streamOf(stream, 2));
  assert.equal(await reader.vi64(), 0x05n);
  const fetch = await FetchReader.open(reader, { keepPayloads: true });
  assert.equal(fetch.requestId, 7n);
  const entries = [];
  let entry;
  while ((entry = await fetch.next()) !== null) entries.push(entry);
  const summary = entries.map((e) => e.kind === "object" ? `${e.location.group},${e.location.object}:${new TextDecoder().decode(e.payload)}@${e.priority}`
    : e.kind === "endOfRange" ? `${e.range}..${e.location.group},${e.location.object}` : e.kind);
  assert.deepEqual(summary, ["3,0:a@128", "3,1:b@128", "3,4:c@128", "endOfGroup", "Unknown..5,9", "6,0:d@128", "endOfTrack"]);
});

test("FETCH descending order subtracts group deltas", async () => {
  // (10,5) then Group ID Delta 0 descending: 10 - 0 - 1 = 9, absolute object 0.
  const reader = new StreamReader(streamOf(bytes("05 01 1C 0A 05 80 00 0C 00 00 00")));
  await reader.vi64();
  const fetch = await FetchReader.open(reader, { descending: true });
  assert.deepEqual((await fetch.next()).location, { group: 10n, object: 5n });
  assert.deepEqual((await fetch.next()).location, { group: 9n, object: 0n });
});

test("truncated streams are errors, not FIN", async () => {
  const reader = new StreamReader(streamOf(bytes("10 03 05 00 02 61")));
  const subgroup = await SubgroupReader.open(reader, await reader.vi64());
  await assert.rejects(subgroup.next(), /stream ended inside/);
});

test("LOC track properties and codec configs (the real file's)", () => {
  const avcC = bytes("01 64 00 28 ff e1 00 1e");
  const asc = bytes("11 90 56 e5 00");
  assert.deepEqual(describeAVCC(avcC), { codec: "avc1.640028" });
  assert.deepEqual(describeASC(asc), { codec: "mp4a.40.2", name: "AAC-LC", samplerate: 48000, channels: 2 });
  assert.deepEqual(describeASC(bytes("17 80 61 A8 10")), { codec: "mp4a.40.2", name: "AAC-LC", samplerate: 50000, channels: 2 });
  assert.ok(describeASC(bytes("11")).error);
  assert.ok(describeAVCC(bytes("02 64 00 28")).error);
  const track = parseLOCTrack(concatKVP(0x0D, avcC));
  assert.deepEqual(track.videoConfig, avcC);
});

// concatKVP encodes one odd-type property.
function concatKVP(type, value) {
  return Uint8Array.from([...encodeVi64(type), ...encodeVi64(value.length), ...value]);
}

test("properties inside IMMUTABLE_PROPERTIES count", () => {
  const inner = Uint8Array.from([0x10, ...encodeVi64(42)]); // TIMESTAMP 42
  const outer = Uint8Array.from([0x0B, ...encodeVi64(inner.length), ...inner]);
  assert.equal(parseLOCObject(outer).timestamp, 42n);
});

test("catalog validation follows MSF Table 6", () => {
  const catalog = {
    version: "draft-02", generatedAt: 1798227960000,
    tracks: [
      { name: "video", packaging: "loc", role: "video", isLive: true, codec: "avc1.640028", bitrate: 1, framerate: 24, initRef: "v" },
      { name: "audio", packaging: "loc", role: "audio", isLive: true, codec: "mp4a.40.2", bitrate: 1, samplerate: 48000, channelConfig: "2", initRef: "a" },
    ],
    initDataList: [{ id: "v", type: "track-property", data: "0x0D" }, { id: "a", type: "track-property", data: "0x0F" }],
  };
  assert.deepEqual(validateCatalog(catalog), []);
  delete catalog.tracks[0].framerate;
  catalog.tracks[1].initRef = "nope";
  delete catalog.version;
  assert.deepEqual(validateCatalog(catalog), [
    "no version",
    "track 0 (video): loc video track needs framerate",
    `track 1 (audio): initRef "nope" isn't in initDataList`,
  ]);
  assert.deepEqual(validateCatalog(null), ["not a JSON object"]);
});

test("Bytes reports truncation and leftovers", () => {
  const r = new Bytes(bytes("05 01"));
  assert.equal(r.vi64(), 5n);
  assert.throws(() => r.finish("x"), /1 bytes left over/);
  assert.throws(() => r.bytes(3), /truncated/);
});
