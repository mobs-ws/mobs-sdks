# mobs-ws (JavaScript, unmaintained)

The JavaScript SDK is no longer maintained. The last published release is
`mobs-ws@0.18.1` on npm. Use the WebSocket API directly:
https://docs.mobs.ws/websocket (raw WebSocket examples are also in the
[repository README](https://github.com/mobs-ws/mobs-sdks#readme)).

Do not use this client with a Plans v2 account (Sandbox, Platform or Pro). It retries on every handshake
refusal, including `409 platform_not_selected` (an account that has not picked a platform yet), so it keeps
reconnecting until the platform is chosen. It will not be updated. The Python client 0.20.0 (not released yet)
stops on a 409 and honours `Retry-After`.

The official client is the Python package
[`mobs-ws`](https://pypi.org/project/mobs-ws/) (`pip install mobs-ws`,
Python 3.11+). Source for this frozen 0.18.1 JS tree stays in this
directory for existing installs; it is not updated for server v0.79.0
channels.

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
