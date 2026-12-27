# MOBS client SDK

Official Python client for MOBS: the `/v2/ws` WebSocket, the snapshot and history files and the REST API, plus the
legacy `/v1/ws/metar` socket for existing integrations.
Full documentation: https://docs.mobs.ws/websocket

| Language | Package | Install | Source |
| --- | --- | --- | --- |
| Python 3.11+ | [`mobs-ws`](https://pypi.org/project/mobs-ws/) | `pip install mobs-ws` | [`python/`](python/) |

From 0.23.0 the default client is `MobsClient` (`wss://mobs.ws/v2/ws`, protocol 2): subscribe with stations
(`"us"`, `"all"` or ICAO codes), products (`metar`, `hf`, `datis`, `cli`, `dsm`, `forecast`, `direct`) or rules;
snapshots; events and notices; resume after a reconnect from the highest event `seq` (replay, or fallback snapshots);
an application heartbeat; and reconnects with capped, jittered backoff that honors `Retry-After`. Refusals that
retrying cannot fix (a bad key, a plan without the WebSocket, access ended) stop it with `MobsRefusedError`.
`MobsREST` reads the snapshot files, the history files and the REST routes. `MetarClient`, the `/v1/ws/metar`
client, is unchanged. Your API key is never embedded: pass it in or set `MOBS_TOKEN`.

The SDK is Python only. There is no JavaScript package: the npm package was removed.
For JavaScript, use the WebSocket API directly (examples below, and
https://docs.mobs.ws/websocket).

## Python

See [`python/README.md`](python/README.md), including the migration guide from `MetarClient`.

```bash
pip install "mobs-ws>=0.23.0"
export MOBS_TOKEN=YOUR_API_KEY
```

```python
import asyncio

from mobs_ws import MobsClient


async def main():
    client = MobsClient(
        stations=["KSEA", "KNYC"],
        products=["metar"],
        on_event=lambda frame: print(frame["station"], frame["data"]["raw_metar"]),
    )
    await client.run_forever()


asyncio.run(main())
```

```bash
mobs-ws --stations KSEA,KNYC --products metar     # JSON lines on stdout
```

### Existing `/v1/ws/metar` users

`MetarClient` keeps working unchanged, and grandfathered Sandbox keys can only use `/v1/ws/metar`: on `/v2/ws` they
are refused with `403 websocket_not_in_plan` and a body that names `legacy_ws: "/v1/ws/metar"`
(`MobsRefusedError.is_legacy_key`; its message names `MetarClient`). The SDK never switches sockets on its own.
`/v1/ws/metar` and `/v2/ws` share one connection pool per account, so close the v1 socket before you open v2. The
command line keeps the legacy client behind a flag: `mobs-ws --v1 --airports KNYC,KLGA`.

## Raw WebSocket (Node and the browser)

Subscriptions go in a `subscribe` message after `hello`. Non-browser clients send the API key in the
`Authorization: Bearer` header. Browsers cannot set WebSocket headers, so they use `?token=`; that query parameter
is for browsers only. Send `{"op":"ping"}` periodically (for example every 20 seconds) as an application heartbeat.

### Node 22+ (global `WebSocket`)

```javascript
const key = process.env.MOBS_API_KEY;
const ws = new WebSocket("wss://mobs.ws/v2/ws", {
  headers: { Authorization: `Bearer ${key}` },
});

ws.addEventListener("message", (event) => {
  const frame = JSON.parse(event.data);
  if (frame.type === "hello") {
    ws.send(JSON.stringify({ op: "subscribe", id: 1, stations: ["KSEA"], products: ["metar"], snapshot: true }));
  } else if (frame.type === "event" || frame.type === "snapshot") {
    console.log(frame.product, frame.station, frame.data);
  }
});

setInterval(() => {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify({ op: "ping" }));
  }
}, 20_000);
```

The same header form works with the [`ws`](https://www.npmjs.com/package/ws) package.

### Browser

```javascript
// Browsers cannot set socket headers; use ?token= here only.
const ws = new WebSocket(
  `wss://mobs.ws/v2/ws?token=${encodeURIComponent("YOUR_API_KEY")}`
);

ws.addEventListener("message", (event) => {
  const frame = JSON.parse(event.data);
  if (frame.type === "hello") {
    ws.send(JSON.stringify({ op: "subscribe", id: 1, stations: ["KSEA"], products: ["metar"] }));
  } else if (frame.type === "event") {
    console.log(frame.product, frame.station, frame.data);
  }
});

setInterval(() => {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify({ op: "ping" }));
  }
}, 20_000);
```

## Releases

The Python package is released from GitHub Actions with no stored registry
tokens. After this branch is merged to `main`, push an annotated tag
`python-vX.Y.Z` (for 0.23.0: `python-v0.23.0`). That runs
`.github/workflows/publish-python.yml` (PyPI Trusted Publishing). The tag
version must match `python/pyproject.toml`, or the workflow stops before
publishing.

Tag the merge commit on `main`, not a branch, and push no other tag.

There is no JS package; the npm package was removed.

## License

[MIT](LICENSE)
