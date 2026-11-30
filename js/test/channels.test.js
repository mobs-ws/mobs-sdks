// 0.19.0: channels and the single-station REST helpers (server v0.79.0+).
import { test } from "node:test";
import assert from "node:assert/strict";
import http from "node:http";

import {
  CHANNEL_PLATFORMS, ERROR_CODES, MetarClient, MobsHTTPError, channelName, fetchPlatforms, fetchStation,
  platformsUrl, stationUrl,
} from "../src/index.js";

test("channelName and the REST urls", () => {
  assert.equal(channelName("metar", "KSEA"), "mobs.metar.ksea");
  assert.equal(channelName("DATIS", "Polymarket-US"), "mobs.datis.polymarket-us");
  assert.throws(() => channelName("radar", "KSEA"));
  assert.equal(stationUrl("wss://mobs.ws/v1/ws/metar", "hf", "kord"), "https://mobs.ws/v1/hf/KORD");
  assert.equal(platformsUrl("wss://mobs.ws/v1/ws/metar"), "https://mobs.ws/v1/platforms");
  assert.equal(platformsUrl("ws://127.0.0.1:9", "Polymarket"), "http://127.0.0.1:9/v1/platforms/polymarket");
  for (const code of ["unknown_channel", "not_in_plan", "airport_limit", "unknown_platform"]) assert.ok(ERROR_CODES.includes(code));
  assert.deepEqual([...CHANNEL_PLATFORMS], ["polymarket", "polymarket-us"]);
});

test("channels are restored in the first reconnect body and not doubled as platform grants", () => {
  const client = new MetarClient({url: "ws://127.0.0.1:9/v1/ws/metar", token: "t", airports: ["KNYC"]});
  client.subscribeChannels(["MOBS.HF.KORD", "mobs.metar.polymarket-us"]);
  assert.deepEqual(client.channels, ["mobs.hf.kord", "mobs.metar.polymarket-us"]);
  assert.ok(client.hasGrants());
  assert.ok(!client.handshakeUrl().includes("since_seq"));
  client.handleFrame({type: "subscription_updated", icaos: []});
  client.handleFrame({type: "subscription_updated", icaos: ["KNYC"], channels: ["mobs.metar.polymarket-us"],
    platforms: ["polymarket_us", "polymarket_com"]});
  assert.deepEqual(client.heldChannels, ["mobs.metar.polymarket-us"]);
  assert.deepEqual(client.platforms, ["polymarket_com"]);
  client.seq = 7; client.bootId = "b1";
  const first = client.reconnectSubscribeBodies()[0];
  assert.deepEqual(first.channels, ["mobs.hf.kord", "mobs.metar.polymarket-us"]);
  assert.equal(first.since_seq, 7);
  client.unsubscribeChannels(["mobs.hf.kord"]);
  assert.deepEqual(client.channels, ["mobs.metar.polymarket-us"]);
});

function serveOnce(status, body) {
  const seen = {};
  const server = http.createServer((req, res) => {
    seen.path = req.url; seen.auth = req.headers.authorization ?? null;
    res.writeHead(status, {"Content-Type": "application/json"});
    res.end(JSON.stringify(body));
    server.close();
  });
  return new Promise((resolve) => server.listen(0, "127.0.0.1", () => resolve({port: server.address().port, seen})));
}

test("fetchStation returns the body and throws plan errors; fetchPlatforms sends no key", async () => {
  const ok = {channel: "mobs.hf.kord", icao: "KORD", data: null, attribution: {official: false}};
  let {port, seen} = await serveOnce(200, ok);
  assert.deepEqual(await fetchStation(`ws://127.0.0.1:${port}/v1/ws/metar`, "tok", "hf", "kord"), ok);
  assert.deepEqual(seen, {path: "/v1/hf/KORD", auth: "Bearer tok"});
  ({port} = await serveOnce(403, {error: "not_in_plan", message: "D-ATIS isn't included in this plan"}));
  await assert.rejects(fetchStation(`ws://127.0.0.1:${port}`, "tok", "datis", "KLAX"),
    (err) => err instanceof MobsHTTPError && err.status === 403 && err.code === "not_in_plan");
  ({port, seen} = await serveOnce(200, {version: 1, platforms: []}));
  assert.equal((await fetchPlatforms(`ws://127.0.0.1:${port}`)).version, 1);
  assert.equal(seen.path, "/v1/platforms");
  assert.equal(seen.auth, null);
});
