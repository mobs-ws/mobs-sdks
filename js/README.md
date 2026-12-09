# mobs-ws (JavaScript)

The JavaScript client for the MOBS WebSocket (`wss://mobs.ws/v1/ws/metar`, protocol 4). No dependencies: it uses the global
`WebSocket` (browsers and Node 22+). The API key comes from the caller or `MOBS_TOKEN`; it is never embedded.

```sh
npm install mobs-ws
```

```javascript
import { MetarClient } from "mobs-ws";

const client = new MetarClient({
  airports: ["KLGA", "KJFK"],
  token: process.env.MOBS_API_KEY, // or leave out and set MOBS_TOKEN
  onRecord: (record) => console.log(record.icao, record.raw_metar),
  // A report older than the latest one (a late COR, AWC's copy of an earlier METAR after a SPECI):
  onRevision: (record) => console.log("revision", record.icao, record.obs_time),
});
await client.runForever();
```

## 0.20.0

- **Merge rule.** `client.latest` never moves backwards: `obs_time` first, then a different `versions`, then
  `awc_confirmed`, then live over cached. A report older than `latest` goes to `onRevision` and `client.older`
  (newest 12 per station), not to `onRecord`. A reconnect snapshot that only repeats a held report does not call
  `onRecord` and keeps the held `ingest_age_s`.
- **Refused handshakes.** `runForever()` returns on 409 `platform_not_selected` (the account has not picked a platform
  yet), 401 and 403, instead of reconnecting forever; read `client.lastRefusal` / `client.lastError` for the reason. 429
  and 503 wait at least `Retry-After`. A WebSocket cannot read the HTTP status of a refused handshake, so after a
  connection that never opened the client sends one plain GET to the same URL with the same key and reads the
  server's JSON refusal; it stops only on that JSON refusal, and an HTML block page is recorded in `lastRefusal` and retried. In a browser that request can be blocked by CORS; then the client retries as before.
- **Plan state.** `client.planState` and `client.lag` mirror the last `subscription_updated`.
- **Direct feeds (experimental).** Opt in with `new MetarClient({early: true, onEarly})` or `client.setEarly(true)`
  (`false` to turn off). Prints are labeled copies kept in `client.earlyLatest`; they never enter `latest` or
  `onRecord`, are not the AWC print and are never a resolution value (show the `label`). A refusal lands on
  `client.lastEarlyError` (matched on the server's message, which begins "Direct feeds (experimental)"; `lastError` always holds the frame); `client.earlyOn` mirrors what the server echoed.
- **Not in JS (Python only):** named channels, CLI, HF METAR, `fields=trader` and the print-classification helpers. See the
  [Python package](https://pypi.org/project/mobs-ws/) (`pip install mobs-ws`, Python 3.11+) and the
  [changelog](https://github.com/mobs-ws/mobs-sdks/blob/main/CHANGELOG.md).

## Raw WebSocket

You can also use the WebSocket API directly: https://docs.mobs.ws/websocket.

Connect to `wss://mobs.ws/v1/ws/metar`. Send the API key in the
`Authorization: Bearer` header from Node, or as `?token=` from a browser
(browsers cannot set WebSocket headers; `?token=` is for browsers only).
Subscribe to named channels such as `mobs.metar.ksea` in a `subscribe`
message after the socket opens — channels are not accepted in the
handshake query.

### Node 22+ (global `WebSocket`)

```javascript
const key = process.env.MOBS_API_KEY;
const ws = new WebSocket("wss://mobs.ws/v1/ws/metar", {
  headers: { Authorization: `Bearer ${key}` },
});

ws.addEventListener("open", () => {
  ws.send(JSON.stringify({ action: "subscribe", channels: ["mobs.metar.ksea"] }));
});

ws.addEventListener("message", (event) => {
  const frame = JSON.parse(event.data);
  if (frame.type === "new_metar_arrived") console.log(frame);
});
```

The same header form works with the [`ws`](https://www.npmjs.com/package/ws)
package.

### Browser

```javascript
// Browsers cannot set socket headers; use ?token= here only.
const ws = new WebSocket(
  `wss://mobs.ws/v1/ws/metar?token=${encodeURIComponent("YOUR_API_KEY")}`
);

ws.addEventListener("open", () => {
  ws.send(JSON.stringify({ action: "subscribe", channels: ["mobs.metar.ksea"] }));
});

ws.addEventListener("message", (event) => {
  const frame = JSON.parse(event.data);
  if (frame.type === "new_metar_arrived") console.log(frame);
});
```

MIT licensed. See [LICENSE](https://github.com/mobs-ws/mobs-sdks/blob/main/LICENSE).
