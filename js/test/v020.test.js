import assert from "node:assert/strict";
import http from "node:http";
import test from "node:test";

import {
  MetarClient,
  handshakeUrl,
  mergeEarly,
  mergeRecord,
  newerThan,
  officialCoversEarly,
  parseRetryAfter,
  refusalCode,
  retryWait,
  shouldRetry,
} from "../src/index.js";

const LABEL = "EXPERIMENTAL EARLY PRINT. NOT THE AWC PRINT.";
const T1 = "2026-12-07T14:51:00+00:00";
const T2 = "2026-12-07T14:56:00+00:00";
const V1 = T1 + "/METAR/0";
const V2 = T2 + "/SPECI/0";

function rec(obs, versions, extra = {}) {
  return Object.assign(
    {icao: "KLGA", raw_metar: "METAR KLGA " + obs, obs_time: obs, report_type: "METAR", versions, awc_confirmed: false, ingest_age_s: 4},
    extra,
  );
}
function frame(data, seq, extra = {}) {
  return Object.assign({type: "new_metar_arrived", cached: false, replay: false, seq, data: [data]}, extra);
}
function reopen(client) {
  for (const held of Object.values(client.latest)) held._live = false;
  for (const bucket of Object.values(client.older)) for (const held of Object.values(bucket)) held._live = false;
}
function make(extra = {}) {
  const seen = [];
  const revised = [];
  const client = new MetarClient(Object.assign({airports: ["KLGA"], token: "t", url: "ws://127.0.0.1:9/v1/ws/metar", onRecord: (r) => seen.push(r), onRevision: (r) => revised.push(r)}, extra));
  return {client, seen, revised};
}
function early(extra = {}) {
  return Object.assign(
    {icao: "CYYZ", raw_metar: "METAR CYYZ 071200Z 03006KT", obs_time: "2026-12-07T12:00:00+00:00", report_type: "METAR",
     arrived_at: "2026-12-07T12:01:04.120+00:00", source: "msc", early_versions: "early:2026-12-07T12:00:00+00:00/METAR/0",
     label: LABEL, experimental: true, official: false, print_class: "experimental", settlement_print: false},
    extra,
  );
}

// ---------------------------------------------------------------- merge rules

test("obs_time first: an older report never replaces a newer one, a later one always does", () => {
  const latest = {};
  mergeRecord(latest, rec(T2, V2), true);
  mergeRecord(latest, rec(T1, T1 + "/METAR/1", {raw_metar: "COR"}), true);
  assert.equal(latest.KLGA.obs_time, T2);
  const back = {};
  mergeRecord(back, rec(T1, V1), true);
  mergeRecord(back, rec(T2, V2), false);
  assert.equal(back.KLGA.obs_time, T2);
});

test("same versions: confirmed beats unconfirmed, never the reverse; cached never replaces live", () => {
  assert.equal(newerThan(rec(T1, V1, {awc_confirmed: true}), rec(T1, V1)), true);
  assert.equal(newerThan(rec(T1, V1), rec(T1, V1, {awc_confirmed: true})), false);
  assert.equal(newerThan(rec(T1, V1, {_live: false}), rec(T1, V1, {_live: true})), false);
  assert.equal(newerThan(rec(T1, V1, {_live: true}), rec(T1, V1, {_live: false})), true);
});

test("same obs_time: a lower revision never replaces a higher one when both carry it", () => {
  assert.equal(newerThan(rec(T1, "v1", {revision: 1}), rec(T1, "v2", {revision: 2})), false);
  assert.equal(newerThan(rec(T1, "v3", {revision: 3}), rec(T1, "v2", {revision: 2})), true);
  assert.equal(newerThan(rec(T1, "v0"), rec(T1, "v9", {revision: 9})), true);
});

test("a cached copy of the held report keeps its fields and the held ingest_age_s", () => {
  const latest = {};
  mergeRecord(latest, rec(T1, V1, {extra_field: "kept"}), true);
  latest.KLGA._live = false;
  mergeRecord(latest, rec(T1, V1, {ingest_age_s: null}), false);
  assert.equal(latest.KLGA.ingest_age_s, 4);
  assert.equal(latest.KLGA.extra_field, "kept");
});

test("a reconnect snapshot that repeats the held report does not call onRecord; a real change does", () => {
  const {client, seen} = make();
  client.handleFrame(frame(rec(T1, V1), 1));
  reopen(client);
  client.handleFrame(frame(rec(T1, V1, {ingest_age_s: null}), 1, {cached: true}));
  assert.equal(seen.length, 1);
  assert.equal(client.latest.KLGA.ingest_age_s, 4);
  reopen(client);
  client.handleFrame(frame(rec(T1, V1, {ingest_age_s: null, awc_confirmed: true}), 1, {cached: true}));
  assert.equal(seen.length, 2);
  assert.equal(seen[1].awc_confirmed, true);
});

// ---------------------------------------------------------------- reports older than latest

test("AWC's copy of an earlier report after a SPECI reaches onRevision, not onRecord or latest", () => {
  const {client, seen, revised} = make();
  client.handleFrame(frame(rec(T1, V1), 1));
  client.handleFrame(frame(rec(T2, V2, {report_type: "SPECI"}), 2));
  assert.deepEqual(seen.map((r) => r.versions), [V1, V2]);
  client.handleFrame({type: "awc_confirmed", icao: "KLGA", versions: V1, awc_confirmed_at: "x", seq: 3});
  assert.deepEqual(revised.map((r) => r.awc_confirmed), [true]);
  const copy = rec(T1, V1, {awc_confirmed: true, source: "awc", platforms_class: {polymarket: {settlement_print: true}}});
  client.handleFrame(frame(copy, 4));
  assert.equal(revised.at(-1).platforms_class.polymarket.settlement_print, true);
  assert.equal(client.latest.KLGA.versions, V2);
  assert.equal(seen.length, 2);
  const n = revised.length;
  client.handleFrame(frame(copy, 4, {replay: true}));
  assert.equal(revised.length, n);
});

test("a late COR of an older report reaches onRevision and never moves latest or seq backwards", () => {
  const {client, seen, revised} = make();
  client.handleFrame(frame(rec(T1, V1), 1));
  client.handleFrame(frame(rec(T2, V2, {report_type: "SPECI"}), 2));
  client.handleFrame(frame(rec(T1, T1 + "/METAR/1", {raw_metar: "METAR KLGA COR", revision: 1}), 3));
  assert.equal(client.latest.KLGA.versions, V2);
  assert.equal(seen.length, 2);
  assert.deepEqual(revised.map((r) => r.versions), [T1 + "/METAR/1"]);
  assert.equal(client.seq, 3);
});

test("the older book keeps the newest twelve per station", () => {
  const {client} = make();
  for (let m = 0; m < 20; m++) {
    const obs = "2026-12-07T14:" + String(m).padStart(2, "0") + ":00+00:00";
    client.handleFrame(frame(rec(obs, obs + "/METAR/0"), m + 1));
  }
  const kept = Object.keys(client.older.KLGA).sort();
  assert.equal(kept.length, 12);
  assert.equal(kept[0], "2026-12-07T14:07:00+00:00");
  assert.equal(kept.at(-1), "2026-12-07T14:18:00+00:00");
});

// ---------------------------------------------------------------- Direct feeds (experimental)

test("the opt-in uses the unchanged wire names", () => {
  assert.equal(new URL(handshakeUrl("wss://mobs.ws/v1/ws/metar", ["CYYZ"], {early: true})).searchParams.get("early"), "experimental");
  assert.equal(new URL(handshakeUrl("wss://mobs.ws/v1/ws/metar", ["CYYZ"])).searchParams.has("early"), false);
  const {client} = make({early: true});
  assert.equal(new URL(client.handshakeUrl()).searchParams.get("early"), "experimental");
  const sent = [];
  client._ws = {readyState: 1, send: (text) => sent.push(JSON.parse(text))};
  client.setEarly(true);
  client.setEarly(false);
  assert.deepEqual(sent, [{action: "subscribe", early: "experimental"}, {action: "subscribe", early: null}]);
  assert.equal(new URL(client.handshakeUrl()).searchParams.has("early"), false);
});

test("early frames go to the early book, never to latest or onRecord; supersedes and retirement", () => {
  const {client, seen} = make({airports: ["CYYZ"], early: true});
  const shown = [];
  client.onEarly = (r) => shown.push(r);
  client.handleFrame({type: "subscription_updated", icaos: ["CYYZ"], protocol: 4, early: "experimental"});
  assert.equal(client.earlyOn, true);
  client.handleFrame({type: "early_metar_arrived", seq: 4830, cached: false, replay: false, early: early()});
  assert.deepEqual(client.latest, {});
  assert.equal(seen.length, 0);
  assert.equal(client.seq, 4830);
  assert.equal(client.earlyLatest.CYYZ.label, LABEL);
  client.handleFrame({type: "early_metar_arrived", seq: 4831, cached: false, replay: false, early: early()});
  assert.equal(shown.length, 1); // the same early_versions is not an update
  const amended = early({early_versions: "early:2026-12-07T12:00:00+00:00/METAR/1", supersedes_early: "early:2026-12-07T12:00:00+00:00/METAR/0", raw_metar: "METAR CYYZ AMD"});
  client.handleFrame({type: "early_metar_arrived", seq: 4832, cached: false, replay: false, early: amended});
  assert.equal(shown.length, 2);
  client.handleFrame({type: "early_metar_arrived", seq: 4833, cached: true, replay: false, early: early({obs_time: "2026-12-07T13:00:00+00:00", early_versions: "early:c"})});
  assert.equal(client.seq, 4832); // a cached early frame does not advance seq
  const official = {icao: "CYYZ", versions: "2026-12-07T13:00:00+00:00/METAR/0", obs_time: "2026-12-07T13:00:00+00:00", report_type: "METAR", raw_metar: "METAR CYYZ", awc_confirmed: true};
  client.handleFrame(frame(official, 4834));
  assert.deepEqual(client.earlyLatest, {});
});

test("a SPECI is labeled like the stream; a later SPECI does not retire an early METAR, a later METAR does", () => {
  assert.equal(officialCoversEarly({obs_time: "2026-12-07T13:07:00+00:00", report_type: "SPECI"}, early()), false);
  assert.equal(officialCoversEarly({obs_time: "2026-12-07T13:00:00+00:00", report_type: "METAR"}, early()), true);
  assert.equal(officialCoversEarly({obs_time: "2026-12-07T12:00:00+00:00", report_type: "SPECI"}, early()), true);
  assert.equal(mergeEarly({}, early({obs_time: null})), false);
});

test("an early copy of a report already held, as latest or as older, is ignored", () => {
  const {client} = make({airports: ["KLGA"], early: true});
  client.handleFrame(frame(rec(T1, V1, {awc_confirmed: true}), 1));
  client.handleFrame(frame(rec(T2, V2, {report_type: "SPECI"}), 2));
  client.handleFrame({type: "early_metar_arrived", seq: 3, cached: false, replay: false, early: early({icao: "KLGA", obs_time: T1, early_versions: "early:x"})});
  client.handleFrame({type: "early_metar_arrived", seq: 4, cached: false, replay: false, early: early({icao: "KLGA", obs_time: T2, early_versions: "early:y"})});
  assert.deepEqual(client.earlyLatest, {});
});

test("a refused opt-in lands on lastEarlyError and lastError; the echo clears it and drops the book", () => {
  const {client} = make({early: true});
  const refusal = {type: "error", code: "not_in_plan", message: "Direct feeds (experimental) are included in Platform and Pro.", plan: "sandbox"};
  client.datisSupported = false;
  client.handleFrame(refusal);
  assert.deepEqual(client.lastEarlyError, refusal);
  assert.deepEqual(client.lastError, refusal);
  assert.equal(client.datisSupported, false);
  client.handleFrame({type: "subscription_updated", icaos: ["KLGA"], early: "experimental"});
  assert.equal(client.lastEarlyError, null);
  client.earlyLatest.CYYZ = early();
  client.handleFrame({type: "subscription_updated", icaos: ["KLGA"]});
  assert.equal(client.earlyOn, false);
  assert.deepEqual(client.earlyLatest, {});
});

// ---------------------------------------------------------------- plan state

test("planState and lag mirror the last subscription_updated", () => {
  const {client} = make();
  client.handleFrame({type: "subscription_updated", icaos: ["KLGA"], plan_state: {tier: "sandbox", platforms: ["kalshi"], rt_station: "KDEN", lag_s: 30}, lag: {"mobs.metar.kalshi": {lag_s: 30, realtime_stations: ["KDEN"]}}, reason: "rt_station_changed"});
  assert.equal(client.planState.tier, "sandbox");
  assert.equal(client.lag["mobs.metar.kalshi"].lag_s, 30);
  client.handleFrame({type: "subscription_updated", icaos: ["KLGA"], plan_state: {tier: "platform", platforms: ["kalshi"], rt_station: null, lag_s: 0}});
  assert.equal(client.planState.tier, "platform");
  assert.equal(client.lag, null);
});

// ---------------------------------------------------------------- refused handshakes

test("retry helpers", () => {
  assert.equal(parseRetryAfter("30"), 30);
  assert.equal(parseRetryAfter("9999"), 300);
  assert.equal(parseRetryAfter("Wed, 21 Oct 2026 07:28:00 GMT"), null);
  assert.equal(parseRetryAfter(null), null);
  assert.equal(retryWait(1000, {status: 503, retry_after_s: 5}, () => 0), 5000 + 0);
  assert.ok(retryWait(1000, {status: 429, retry_after_s: 5}, () => 1) >= 6000);
  assert.equal(retryWait(1000, {status: 401, retry_after_s: 5}), 1000);
  assert.equal(retryWait(1000, null), 1000);
  assert.equal(refusalCode(409), 4409);
  assert.equal(refusalCode(401), 4403);
  assert.equal(refusalCode(403), 4403);
  assert.equal(refusalCode(502), 1006);
  assert.equal(shouldRetry(4409), false);
  assert.equal(shouldRetry(4403), false);
  assert.equal(shouldRetry(1006), true);
});

function refusingServer(status, body, headers = {}) {
  const seen = [];
  const server = http.createServer((req, res) => {
    seen.push({method: req.method, auth: req.headers.authorization || null, upgrade: req.headers.upgrade || null});
    res.writeHead(status, Object.assign({"content-type": "application/json"}, headers));
    res.end(JSON.stringify(body));
  });
  return new Promise((resolve) => server.listen(0, "127.0.0.1", () => resolve({server, seen, port: server.address().port})));
}

for (const [status, code] of [[409, "platform_not_selected"], [401, "unauthorized"], [403, "access_expired"]]) {
  test("runForever stops after one refused handshake: " + status, {timeout: 10000}, async () => {
    const {server, seen, port} = await refusingServer(status, {error: code, message: "refused", account_url: "https://mobs.ws/account"});
    try {
      const client = new MetarClient({airports: ["KLGA"], token: "t", url: "ws://127.0.0.1:" + port + "/v1/ws/metar"});
      await client.runForever();
      assert.equal(client.lastRefusal.status, status);
      assert.equal(client.lastRefusal.code, code);
      assert.equal(client.lastError.code, code);
      assert.equal(client.lastError.status, status);
      assert.equal(client.lastError.account_url, "https://mobs.ws/account");
      assert.ok(seen.filter((r) => r.method === "GET" && r.upgrade === null).length === 1); // exactly one probe
      assert.equal(seen.find((r) => r.upgrade === null).auth, "Bearer t");
    } finally {
      server.close();
    }
  });
}

test("a 429 or 503 is read but not a stop: Retry-After is kept for the wait", async () => {
  for (const status of [429, 503]) {
    const {server, port} = await refusingServer(status, {error: "rate_limited", message: "slow down", retry_after_s: 30}, {"retry-after": "7"});
    try {
      const client = new MetarClient({airports: ["KLGA"], token: "t", url: "ws://127.0.0.1:" + port + "/v1/ws/metar"});
      assert.equal(await client._probeRefusal(), null);
      assert.equal(client.lastRefusal.status, status);
      assert.equal(client.lastRefusal.retry_after_s, 7); // the header wins over the body
    } finally {
      server.close();
    }
  }
});

test("an unreachable server is not a refusal: the probe returns null and the client would retry", async () => {
  const client = new MetarClient({airports: ["KLGA"], token: "t", url: "ws://127.0.0.1:9/v1/ws/metar"});
  assert.equal(await client._probeRefusal(), null);
  assert.equal(client.lastRefusal, null);
});

// ---------------------------------------------------------------- review additions

class FakeWS {
  static last = null;
  constructor(url, options) {
    this.url = url;
    this.options = options;
    this.readyState = 0;
    this.sent = [];
    this.listeners = {};
    FakeWS.last = this;
  }
  addEventListener(name, fn) { (this.listeners[name] ||= []).push(fn); }
  emit(name, event = {}) { for (const fn of this.listeners[name] || []) fn(event); }
  send(text) { this.sent.push(text); }
  close() { this.readyState = 3; }
  open() { this.readyState = 1; this.emit("open"); }
  message(obj) { this.emit("message", {data: JSON.stringify(obj)}); }
  hangup(code = 1000) { this.readyState = 3; this.emit("close", {code}); }
}
const tick = (ms = 20) => new Promise((resolve) => setTimeout(resolve, ms));

test("opening a socket marks held records (latest and older) not live; a changed snapshot row calls onRecord", async () => {
  const realWS = globalThis.WebSocket;
  globalThis.WebSocket = FakeWS;
  try {
    const {client, seen} = make();
    client.handleFrame(frame(rec(T1, V1), 1));
    client.handleFrame(frame(rec(T2, V2, {report_type: "SPECI"}), 2));
    assert.equal(client.latest.KLGA._live, true);
    assert.equal(client.older.KLGA[T1]._live, true);
    const session = client._session();
    const ws = FakeWS.last;
    assert.equal(client.latest.KLGA._live, false);
    assert.equal(client.older.KLGA[T1]._live, false);
    ws.open();
    seen.length = 0;
    ws.message(frame(rec(T2, V2, {report_type: "SPECI", ingest_age_s: null, platforms_class: {polymarket: {settlement_print: true}}}), 2, {cached: true}));
    await tick();
    assert.equal(seen.length, 1);
    assert.equal(client.latest.KLGA.ingest_age_s, 4);
    ws.hangup(1000);
    await session;
  } finally {
    globalThis.WebSocket = realWS;
  }
});

test("frames after a resume are applied after its REST rows, so a live revision is not overwritten", async () => {
  const realWS = globalThis.WebSocket;
  globalThis.WebSocket = FakeWS;
  try {
    const {client, seen} = make();
    let release;
    client.fetchLatest = () => new Promise((resolve) => { release = () => resolve([rec(T1, V1)]); });
    client.handleFrame(frame(rec(T1, V1, {ingest_age_s: 1}), 1));
    const session = client._session();
    const ws = FakeWS.last;
    ws.open();
    ws.message({type: "resume", seq: 1});
    ws.message(frame(rec(T1, T1 + "/METAR/1", {raw_metar: "METAR KLGA COR"}), 2));
    await tick();
    assert.equal(client.latest.KLGA.versions, V1); // the live frame is waiting for the backfill
    release();
    await tick();
    assert.equal(client.latest.KLGA.versions, T1 + "/METAR/1");
    assert.equal(seen.at(-1).versions, T1 + "/METAR/1");
    ws.hangup(1000);
    await session;
  } finally {
    globalThis.WebSocket = realWS;
  }
});

test("an official SPECI through handleFrame does not retire an early METAR; a later METAR does", () => {
  const {client} = make({airports: ["CYYZ"], early: true});
  client.earlyOn = true;
  client.handleFrame({type: "early_metar_arrived", seq: 1, cached: false, replay: false, early: early()});
  const speci = {icao: "CYYZ", versions: "2026-12-07T12:07:00+00:00/SPECI/0", obs_time: "2026-12-07T12:07:00+00:00", report_type: "SPECI", raw_metar: "SPECI CYYZ"};
  client.handleFrame(frame(speci, 2));
  assert.ok(client.earlyLatest.CYYZ);
  client.handleFrame(frame({icao: "CYYZ", versions: "2026-12-07T13:00:00+00:00/METAR/0", obs_time: "2026-12-07T13:00:00+00:00", report_type: "METAR", raw_metar: "METAR CYYZ"}, 3));
  assert.deepEqual(client.earlyLatest, {});
});

test("early frames are ignored when not opted in; the book is cleared in place", () => {
  const {client} = make({airports: ["CYYZ"]});
  client.handleFrame({type: "early_metar_arrived", seq: 1, cached: false, replay: false, early: early()});
  assert.deepEqual(client.earlyLatest, {});
  client.setEarly(true);
  client.handleFrame({type: "early_metar_arrived", seq: 2, cached: false, replay: false, early: early()});
  const book = client.earlyLatest;
  assert.ok(book.CYYZ);
  client.setEarly(false);
  assert.equal(client.earlyLatest, book);
  assert.deepEqual(book, {});
});

test("an unavailable error does not reset a D-ATIS flag that is known to work", () => {
  const {client} = make();
  client.datisSupported = true;
  client.handleFrame({type: "error", code: "unavailable", message: "Something else is off"});
  assert.equal(client.datisSupported, true);
});

test("the probe: HTML 403 is recorded but is not a stop; 200 and 426 are not refusals; stop() aborts a slow probe", async () => {
  const html = await refusingServer(403, "x");
  html.server.removeAllListeners("request");
  html.server.on("request", (req, res) => { res.writeHead(403, {"content-type": "text/html"}); res.end("<html>blocked</html>"); });
  try {
    const client = new MetarClient({airports: ["KLGA"], token: "t", url: "ws://127.0.0.1:" + html.port + "/v1/ws/metar"});
    assert.equal(await client._probeRefusal(), null);
    assert.equal(client.lastRefusal.status, 403);
    assert.equal(client.lastRefusal.code, null);
  } finally {
    html.server.close();
  }
  for (const status of [200, 426]) {
    const ok = await refusingServer(status, {});
    try {
      const client = new MetarClient({airports: ["KLGA"], token: "t", url: "ws://127.0.0.1:" + ok.port + "/v1/ws/metar"});
      assert.equal(await client._probeRefusal(), null);
      assert.equal(client.lastRefusal, null);
    } finally {
      ok.server.close();
    }
  }
  const slow = http.createServer(() => {});
  await new Promise((resolve) => slow.listen(0, "127.0.0.1", resolve));
  try {
    const client = new MetarClient({airports: ["KLGA"], token: "t", url: "ws://127.0.0.1:" + slow.address().port + "/v1/ws/metar"});
    const started = Date.now();
    const probe = client._probeRefusal();
    await tick(50);
    client.stop();
    assert.equal(await probe, null);
    assert.ok(Date.now() - started < 2000);
  } finally {
    slow.closeAllConnections();
    slow.close();
  }
});

test("the probe reads a redirect without following it", async () => {
  const target = await refusingServer(409, {error: "platform_not_selected"});
  const redirecting = http.createServer((req, res) => { res.writeHead(302, {location: "http://127.0.0.1:" + target.port + "/x"}); res.end(); });
  await new Promise((resolve) => redirecting.listen(0, "127.0.0.1", resolve));
  try {
    const client = new MetarClient({airports: ["KLGA"], token: "t", url: "ws://127.0.0.1:" + redirecting.address().port + "/v1/ws/metar"});
    assert.equal(await client._probeRefusal(), null);
    assert.equal(target.seen.length, 0);
  } finally {
    redirecting.close();
    target.server.close();
  }
});

test("no banned wording in the JS package", async () => {
  const fs = await import("node:fs");
  for (const file of ["../src/index.js", "../README.md", "../package.json"]) {
    const text = fs.readFileSync(new URL(file, import.meta.url), "utf8");
    assert.doesNotMatch(text, /metar\.ws|metarws|delayed|\bkma\b|korea|\bmgm\b/i, file);
  }
});

test("a socket that closes with frames still queued finishes them before the session returns", async () => {
  const realWS = globalThis.WebSocket;
  globalThis.WebSocket = FakeWS;
  try {
    const {client} = make();
    let release;
    client.fetchLatest = () => new Promise((resolve) => { release = () => resolve([rec(T1, V1)]); });
    client.handleFrame(frame(rec(T1, V1), 1));
    const session = client._session();
    const ws = FakeWS.last;
    ws.open();
    ws.message({type: "resume", seq: 1});
    ws.message(frame(rec(T1, T1 + "/METAR/1", {raw_metar: "METAR KLGA COR"}), 2));
    ws.hangup(1006);
    let done = false;
    session.then(() => { done = true; });
    await tick(50);
    assert.equal(done, false);
    release();
    assert.equal(await session, 1006);
    assert.equal(client.latest.KLGA.versions, T1 + "/METAR/1");
  } finally {
    globalThis.WebSocket = realWS;
  }
});

test("a throwing onRecord does not stall later frames and is kept in lastCallbackError", async () => {
  const realWS = globalThis.WebSocket;
  globalThis.WebSocket = FakeWS;
  try {
    let calls = 0;
    const {client} = make({onRecord: () => { calls += 1; if (calls === 1) throw new Error("boom"); }});
    const session = client._session();
    const ws = FakeWS.last;
    ws.open();
    ws.message(frame(rec(T1, V1), 1));
    ws.message(frame(rec(T2, V2, {report_type: "SPECI"}), 2));
    ws.hangup(1000);
    await session;
    assert.equal(calls, 2);
    assert.equal(client.lastCallbackError.message, "boom");
  } finally {
    globalThis.WebSocket = realWS;
  }
});
