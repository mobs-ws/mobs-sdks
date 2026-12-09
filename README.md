# MOBS client SDK

Official Python and JavaScript clients for the MOBS `/v1/ws/metar` WebSocket.
Full documentation: https://docs.mobs.ws/websocket

| Language | Package | Install | Source |
| --- | --- | --- | --- |
| Python 3.11+ | [`mobs-ws`](https://pypi.org/project/mobs-ws/) | `pip install mobs-ws` | [`python/`](python/) |
| JavaScript (Node 22+, browsers) | [`mobs-ws`](https://www.npmjs.com/package/mobs-ws) | `npm install mobs-ws` | [`js/`](js/) |

The client speaks **protocol 4** (snapshot, resume, `awc_confirmed`,
`station_late` / `station_recovered`, change-only `filter`, parsed `delta`,
the `usage` frame, US `state` / `bbox` region grants, `polymarket_com` /
`polymarket_us` platform grants, and — from 0.19.0 — named channels
`mobs.{metar|hf|datis}.{icao|polymarket|polymarket-us}` and the
single-station REST helpers; from 0.20.0 also `mobs.cli.*`, the kalshi
platform channels, HF frames, the opt-in trader fields and Direct feeds
(experimental)). A grant counts as one subscription; a
socket may hold at most 10. Snapshot frames are marked `cached`. On
reconnect, held channels are restored in the first subscribe, along
with `since_seq` / `boot_id`. The first state, first bounding box, and
first platform are resumed so their stations can be replayed; any extra
grants of the same kind are restored by snapshot, not replay. Unknown
frame types are ignored, so newer servers stay compatible. Your API key
is never embedded: pass it in or set `MOBS_TOKEN`.

The JavaScript package [`mobs-ws`](https://www.npmjs.com/package/mobs-ws)
on npm (source under [`js/`](js/)) is at 0.20.0 once released. It covers Direct feeds
(experimental), the merge rule, `onRevision`, plan state and lag, and stopping on a refused handshake. Named
channels, CLI, HF METAR and the trader fields are Python only. You can also use the WebSocket API directly (examples
below, and https://docs.mobs.ws/websocket).

## Python

See [`python/README.md`](python/README.md). Named channels need `mobs-ws` 0.19.0
and server v0.79.0+.

```bash
pip install "mobs-ws>=0.19.0"
export MOBS_TOKEN=$MOBS_TOKEN
```

```python
import asyncio
import os

from mobs_ws import MetarClient

async def main():
    client = MetarClient(
        [],
        token=os.environ["MOBS_TOKEN"],
        snapshot=True,
        resume=True,
        on_record=lambda rec: print(rec["icao"], rec["raw_metar"]),
    )
    await client.subscribe_channels(["mobs.metar.ksea"])
    await client.run_forever()

asyncio.run(main())
```

## Raw WebSocket (Node and the browser)

Channels go in a `subscribe` message after the socket opens. They are not
accepted in the handshake query. Non-browser clients send the API key in
the `Authorization: Bearer` header. Browsers cannot set WebSocket headers,
so they use `?token=` — that query parameter is for browsers only.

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

setInterval(() => {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify({ action: "ping" }));
  }
}, 20_000);
```

The same header form works with the [`ws`](https://www.npmjs.com/package/ws) package.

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

setInterval(() => {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify({ action: "ping" }));
  }
}, 20_000);
```

## Releases

The Python package is released from GitHub Actions with no stored registry
tokens. After this branch is merged to `main`, push an annotated tag
`python-vX.Y.Z` (for 0.20.0: `python-v0.20.0`). That runs
`.github/workflows/publish-python.yml` (PyPI Trusted Publishing). The tag
version must match `python/pyproject.toml`, or the workflow stops before
publishing.

Tag the merge commit on `main`, not a branch, and push no other tag.

The JavaScript package is released the same way: push an annotated tag
`js-vX.Y.Z` (for 0.20.0: `js-v0.20.0`) on the merge commit on `main`. That runs
`.github/workflows/publish-js.yml`: the tests, then `npm publish --provenance` through npm trusted
publishing (OIDC, environment `npm`, no stored token). The tag version must match `js/package.json`, or the
workflow stops before publishing; a version already on npm is skipped.

## License

[MIT](LICENSE)
