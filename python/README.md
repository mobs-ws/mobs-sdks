# mobs-ws

Official Python client for MOBS: the `/v2/ws` WebSocket (`MobsClient`, the default from 0.23.0), the snapshot and
history files and the REST API (`MobsREST`), and the legacy `/v1/ws/metar` socket (`MetarClient`) for existing
integrations.

Requires Python 3.11+. The only runtime dependency is `websockets`; the REST and file calls use urllib from the
standard library. The API key is never embedded: pass it in, or set `MOBS_TOKEN`. The client sends it in the
`Authorization: Bearer` header and never logs it: both WebSocket clients (`MobsClient` and `MetarClient`) give
`websockets` the `mobs_ws.wire` logger, whose DEBUG handshake lines show `Bearer [redacted]` and `token=[redacted]`.

```bash
pip install "mobs-ws>=0.23.0"
export MOBS_TOKEN=YOUR_API_KEY
```

## Quickstart: `/v2/ws`

```python
import asyncio

from mobs_ws import MobsClient


def show(frame):
    data = frame["data"]
    print(frame["type"], frame["product"], frame["station"], data.get("raw_metar") or data)


async def main():
    client = MobsClient(stations="us", products=["metar"], on_event=show, on_snapshot=show)
    await client.run_forever()  # connects, subscribes, reconnects and resumes until client.stop()


asyncio.run(main())
```

Core keys cover US stations (`"us"` or US ICAO codes); Core+ keys cover every station (`"all"`). Trial keys use
the [snapshot and history files](#snapshot-files-history-files-and-rest-mobsrest) instead of the WebSocket.

The `mobs-ws` command prints frames as JSON lines:

```bash
mobs-ws --stations us --products metar
mobs-ws --stations KNYC,KLGA --products metar,cli,dsm --no-snapshot
mobs-ws --rules '[{"stations": "us", "products": ["metar"]}, {"stations": ["CYYZ"], "products": ["metar", "direct"]}]'
mobs-ws --v1 --airports KNYC,KLGA   # the legacy /v1/ws/metar socket
```

`--url` (or `MOBS_V2_URL`) points it at another server; with `--v1`, `--url` or `MOBS_WS_URL`. A bare `mobs-ws`
streams `/v2/ws` (`us`, `metar`). The command never switches sockets on its own: without `--v1`, `--airports` is an
error, and so is `MOBS_WS_URL` unless `--url` or `MOBS_V2_URL` is set; with `--v1`, the `/v2/ws` options
(`--stations`, `--products`, `--rules`, `--no-snapshot`) are an error.

## Subscriptions

A subscription is a set of (product, station) pairs.

- `stations` is `"us"`, `"all"` or a list of ICAO codes; `products` is `"all"` or a list of `metar`, `hf`, `datis`,
  `cli`, `dsm`, `forecast` and `direct`. Every station gets every product named. For different products on
  different stations, use rules: `rules=[{"stations": "us", "products": ["metar"]}, {"stations": ["CYYZ"],
  "products": ["metar", "direct"]}]`.
- The constructor's `stations`/`products` (or `rules`) are the first subscribe; `snapshot=True` (the default) asks
  for the current record of each pair with it.
- `await client.subscribe(...)` and `await client.unsubscribe(...)` change it at any time, connected or not (requests
  wait in a queue until the socket is open). `unsubscribe(all=True)` removes everything; removing a station from a
  `"us"` or `"all"` group excludes it from the group.
- `subscribe(..., snapshot=True)` sends `snapshot` frames for the added pairs, then one `snapshot_end`.
- `id=` sets your own request id (a string of 1 to 64 characters or an integer); the server echoes it on the answer
  and on the snapshot frames. The client numbers its own requests `sdk-1`, `sdk-2`, ...
- `wait=True` waits for the answer: the `subscribed` or `unsubscribed` frame, or `SubscriptionError` with the
  server's `code` (`bad_request`, `too_many_stations`, `invalid_stations`, `not_in_plan`, `unavailable`), `rule`,
  `stations` and `product`. Without `wait`, a refusal reaches `on_error` and `client.last_error`. A refused message
  changes nothing.
- A request over 32 rules or 200 listed stations is split into messages the server accepts.
- `client.active` is the server's view of the subscription, from every `subscribed`, `unsubscribed`,
  `plan_changed` and `subscription_trimmed`.

```python
ack = await client.subscribe(["KNYC", "KLGA"], ["metar", "cli", "dsm"], snapshot=True, wait=True)
print(ack["active"])
await client.unsubscribe(["KLGA"], "all")
```

## Frames and callbacks

Each callback gets the frame as a dict. Callbacks may be plain functions or coroutines. An exception in a callback
is logged (logger `mobs_ws`) and counted in `client.callback_errors`; the socket keeps going.

| Callback | Frame | Notes |
| --- | --- | --- |
| `on_hello` | `hello` | Sets `client.plan`, `station_scope`, `limits`, `products` and `boot_id` |
| `on_subscribed`, `on_unsubscribed` | `subscribed`, `unsubscribed` | Sets `client.active`; `subscribed` also has `replay` and `coverage` |
| `on_event` | `event` | `product`, `station`, `seq`, `data`; `replay: true` on a replayed event |
| `on_snapshot`, `on_snapshot_end` | `snapshot`, `snapshot_end` | A snapshot's `seq` is the record's own (or null): it never moves the resume cursor |
| `on_notice` | `notice` | `awc_confirmed`, `station_late`, `station_recovered`, `forecast_run_ready`, `feed`, `replay_truncated`, `plan_changed`, `subscription_trimmed`, `backpressure`, `max_age`, `server_restarting` |
| `on_error` | `error` | `code`, `message`, and `id`, `rule`, `stations`, `product`, `plan` when they apply |
| `on_frame` | every frame | Includes frame types this version does not know, which are otherwise ignored, as are unknown keys |
| `on_close` | after each socket | `{"code", "reason", "status", "error"}` |

The client also keeps the newest record per key in `client.latest` (turn it off with `keep_latest=False`):
`latest["metar"][icao]`, `latest["hf"][icao]`, `latest["direct"][icao]`, `latest["datis"][(icao, type)]`,
`latest["cli"][(icao, climate_date)]`, `latest["dsm"][(icao, lst_date, report_kind, through_lst)]` and
`latest["forecast"][(station, model)]`. An older report never replaces a newer one, an `awc_confirmed` notice marks
the held METAR, and the official METAR retires a Direct print (`direct`, experimental) for the same report.
`client.late` holds open `station_late` notices, `client.feed` the last `feed` notice's list and
`client.forecast_runs` the last `forecast_run_ready` per model.

DSM (the ASOS Daily Summary Message) is a preliminary automated report. It is not the CLI climate report and not a
settlement source. Forecast records carry an `attribution` line: show it wherever you show the values.

## Reconnecting and resuming

- `client.cursor` is `(boot_id, seq)`: the highest `seq` of the `event` frames received, never a snapshot's.
- On every reconnect the client rebuilds `client.active` (group rules, then station lists, then an unsubscribe for
  stations excluded from a group) and sends `since_seq` and `boot_id` on the first subscribe of the new socket.
  Nothing else is sent until that subscribe is answered; requests that were not answered on the old socket are sent
  again after it.
- `client.last_replay` is the `replay` object of that answer. `full`: the missed events follow (`replay: true`),
  then live ones. `partial` (`reason: "gap"`) or `none` (`boot_id_mismatch` after a server restart, `seq_ahead`): a
  `replay_truncated` notice (`client.replay_truncated`) and snapshots of every pair follow, ending in `snapshot_end`
  with `reason: "replay_fallback"`. For the records in between, read that day's history file (same envelope).
- A replayed event the client already has is skipped (`client.duplicates_skipped`).
- Persist `client.cursor` and pass `resume_from=(boot_id, seq)` to resume after your own process restarts.
- A rebuild request the server refuses (the plan or the station catalog changed while disconnected) is trimmed and
  sent again; what was dropped is on `client.restore_dropped`.
- Heartbeat: while connected the client sends an application heartbeat (`{"op":"ping"}`) every 20 seconds and
  reconnects when the socket goes silent: no `pong` and no other frame for 15 seconds. The server answers a `ping`
  once it has finished the request ahead of it, so a `pong` can come after a long replay or many snapshots; the
  client keeps waiting while those frames keep arriving. `await client.ping()` returns a round trip in seconds.
- Backoff: 1, 2, 4, ... seconds with jitter, capped at 60, reset once a socket stays up 10 seconds. A `429` or `503`
  handshake refusal waits at least its `Retry-After`; a `4429` close waits at least 15 seconds. The client keeps
  its own messages under the server's per-minute limit.

### Refusals and close codes

`run_forever` raises `MobsRefusedError` when retrying cannot help, and retries everything else.

| The server says | The client |
| --- | --- |
| `401 unauthorized` | Stops |
| `403 websocket_not_in_plan` (Trial: the body names the snapshot files; a grandfathered Sandbox key: the body has `legacy_ws: "/v1/ws/metar"`), `plan_required`, `access_expired`, `access_pending`, `key_limit`, `forbidden` | Stops |
| `404` | Stops when this client never got a `hello` (the server has no `/v2/ws`); retried once a socket has worked (a rollout) |
| `410`, `422` | Stops |
| `429` (connection cap, or the 15-second cooldown after `4429`), `503` (restarting, feed not live yet, server cap) | Retried, never sooner than `Retry-After` |
| Close `4403` (access ended) | Stops; the `error` frame sent before it is on the exception |
| Close `4429` (over 600 messages a minute) | Retried after at least 15 seconds |
| Close `1000`, `1001`, `1006`, `1008`, `1009`, `1011`, `1013`, `4000`, `4008` | Retried with backoff, then resumed |

`MobsRefusedError` has `status` (HTTP), `close_code`, `code`, `message`, `body`, `plan`, `upgrade_url`,
`legacy_ws` and `is_legacy_key`. `client.last_refusal` keeps the last handshake refusal and `client.legacy_ws` is
`"/v1/ws/metar"` when it said the key only has the legacy socket. For a grandfathered Sandbox key, `message` names
`MetarClient` (command line: `mobs-ws --v1 --airports <ICAO,...>`) and then quotes the server's text, which
`body["message"]` keeps as sent.

```python
from mobs_ws import MobsClient, MobsRefusedError

try:
    await MobsClient(stations="us", products=["metar"]).run_forever()
except MobsRefusedError as exc:
    if exc.is_legacy_key:  # a grandfathered Sandbox key: only /v1/ws/metar
        print("use MetarClient for this key")
    else:
        print(exc.code, exc.message, exc.upgrade_url)
```

## Snapshot files, history files and REST (`MobsREST`)

`MobsREST` is synchronous (urllib); in async code call it with `await asyncio.to_thread(...)`. The key comes from
`token=` or `MOBS_TOKEN`; it is sent as an `Authorization` header that a redirect never carries, and public routes
send none.

```python
from mobs_ws import MobsREST, PlanError, RateLimitedError

rest = MobsREST()  # base_url="https://mobs.ws"

snap = rest.snapshot_observations()                      # every station's latest metar, hf, cli and dsm
later = rest.snapshot_observations(etag=snap.etag)       # later.not_modified is True while nothing changed
day = rest.history_day("metar", "2026-12-20", stations=["KNYC"])
for record in day.records:                               # arrival order: never sort by seq
    print(record["seq"], record["boot_id"], record["data"]["raw_metar"])

try:
    rows = rest.metar_latest(["KNYC", "KLGA"])["data"]
except PlanError as exc:                                 # Trial: snapshot_only
    print(exc.code, exc.snapshots, exc.upgrade_url)
except RateLimitedError as exc:
    print("retry in", exc.retry_after_s)
```

| Call | Route | Who |
| --- | --- | --- |
| `snapshot_observations(etag=)`, `snapshot_forecasts(etag=)` | `GET /v1/snapshots/observations.json`, `/v1/snapshots/forecasts.json` | Trial, Core, Core+ |
| `history_index(etag=)` | `GET /v1/history` | Trial (7 days), Core and Core+ (30 days) |
| `history_day(product, day, stations=, models=, etag=)`, `iter_history_day(...)` | `GET /v1/history/{product}/{YYYY-MM-DD}.ndjson` (gzip) | Trial, Core, Core+ |
| `metar(airports)`, `metar_latest(airports)`, `metar_latency(airports=None)` | `GET /v1/metar`, `/v1/metar/latest`, `/v1/metar/latency` | Core (US), Core+ |
| `station(product, icao)`, `station_latency(icao)` | `GET /v1/{metar,hf,datis,cli,dsm}/{icao}`, `/v1/metar/{icao}/latency` | Core (US), Core+ |
| `datis(airports, types=)`, `datis_latest(airports, types=)`, `datis_history(airport, type=, hours=)` | `GET /v1/datis`, `/v1/datis/latest`, `/v1/datis/history` | Core (US), Core+ |
| `forecast_latest(airports or platform=, models=, detail=)`, `forecast_station(icao)`, `forecast_history(icao, model=, limit=, before=)` | `GET /v1/forecast/latest`, `/v1/forecast/{icao}`, `/v1/forecast/{icao}/runs` | Core (US), Core+ |
| `forecast_runs(etag=)`, `platforms(name=None)`, `health(etag=)`, `health_history(days=)`, `status()`, `stations()` | `GET /v1/forecast/runs`, `/v1/platforms[/{name}]`, `/v1/health`, `/v1/health/history`, `/v1/status`, `/v1/stations` | Public |
| `request(path, params, etag=, head=)` | Any other `GET` or `HEAD` on `base_url` (`path` starts with a single `/`, for example `/v1/status`; anything else raises `ValueError`) | |

Files come back as `Document` (`status`, `data`, `etag`, `not_modified`, `generated_at`, `snapshot_age_s`,
`headers`) or `HistoryDay` (`records`, `etag`, `not_modified`); a history line is the `/v2/ws` event envelope plus
`boot_id`. The REST data routes return the decoded body.

Every non-2xx answer raises `MobsHTTPError` (`status`, `code`, `body`, `retry_after_s`):

| Class | Codes |
| --- | --- |
| `PlanError` (`plan`, `upgrade_url`, `snapshots`, `history`, `days`, `oldest`) | `plan_required` (no plan), `snapshot_only` (Trial on a REST data route), `not_in_plan` (a product, model, station or file outside the plan; a legacy key on the files), `history_not_in_plan` (a day outside the plan's window), `key_limit`, `websocket_not_in_plan`, `access_expired`, `access_pending` |
| `RateLimitedError` | `429 rate_limited` (`retry_after_s` from `Retry-After`) |
| `RetiredError` | `410` |
| `MobsHTTPError` | Everything else, for example `503 snapshot_not_ready` or `history_unavailable` (with `retry_after_s`), `422 bad_request` |

Retired routes (`RETIRED_ROUTES`) answer `410`: `/v1/ws` (use `/v2/ws`, or `/v1/ws/metar` for existing
integrations), `/v1/latest` (use `/v1/metar/latest`), `/v1/latency` (use `/v1/metar/latency`) and
`POST /v1/account/trial` (Trial is a plan; its data is the snapshot and history files). The 0.19 to 0.22 helpers
(`fetch_latest`, `fetch_station`, `fetch_platforms`, `fetch_datis_latest`, `forecast`, `forecast_history`,
`forecast_runs`) keep working against the routes the server still serves.

## Migrating from `MetarClient`

`/v1/ws/metar` keeps running for existing integrations, and `MetarClient` is unchanged in 0.23.0. Nothing moves
until you change your code: `MobsClient` never falls back to `/v1/ws/metar` and `MetarClient` never opens `/v2/ws`.

1. **Stop the v1 socket first.** `/v1/ws/metar` and `/v2/ws` share one connection pool per account (Core 2, Core+
   3, up to 10 with add-ons). Close your `MetarClient` before you start `MobsClient`, or the new socket is refused
   with `429` once you are at your limit. Do not run both for the same account at once.
2. **Grandfathered Sandbox keys stay on `MetarClient`.** `/v2/ws` refuses them with `403 websocket_not_in_plan`,
   the same code as Trial, but the body says `"plan": "sandbox"` and `"legacy_ws": "/v1/ws/metar"`:
   `MobsRefusedError.is_legacy_key` is then True and its message names `MetarClient` (Trial's body names the
   snapshot files instead).
3. **Map the calls:**

| `MetarClient` (`/v1/ws/metar`) | `MobsClient` (`/v2/ws`) |
| --- | --- |
| `MetarClient(["KNYC"], token=...)` | `MobsClient(stations=["KNYC"], products=["metar"], token=...)` |
| `subscribe_channels(["mobs.metar.ksea"])` | `await client.subscribe(["KSEA"], ["metar"])` |
| Platform channels (`mobs.metar.kalshi`), `state`, `bbox`, `platform` grants | `"us"`, `"all"` or ICAO lists; the platform station lists are on `MobsREST().platforms(name)` |
| `on_record`, `on_hf`, `on_cli`, `on_datis`, `on_early`, `on_forecast` | `on_event`, with `frame["product"]` (`metar`, `hf`, `cli`, `datis`, `direct`, `forecast`, and now `dsm`) |
| `latest[icao]`, `hf_latest`, `cli_latest`, `datis_latest`, `early_latest`, `forecast_latest` | `latest["metar"]`, `latest["hf"]`, `latest["cli"]`, `latest["datis"]`, `latest["direct"]`, `latest["forecast"]` |
| `cached: true` snapshot frames | `on_snapshot` and `on_snapshot_end` |
| `seq` and `boot_id`, the `resume` frame, `fetch_latest` on a fallback | `client.cursor`, `client.last_replay`, the `replay_truncated` notice and fallback snapshots |
| `notices` and `on_feed_notice` | `client.feed` and `on_notice` (`code: "feed"`) |
| `on_forecast_run` | `on_notice` (`code: "forecast_run_ready"`), `client.forecast_runs` |
| `fields="trader"`, `early=True`, `filter`, `delta` | Not on v2: every record has the same fields, `direct` is a product, and you filter in your code |
| `last_refusal`, `last_error`, `run_forever` returning on a refusal | `last_refusal`, `last_error`, and `run_forever` raising `MobsRefusedError` |
| `python -m mobs_ws --airports KNYC,KLGA` | `mobs-ws --stations KNYC,KLGA` (or `mobs-ws --v1 --airports KNYC,KLGA`) |

Why no automatic fallback: v1 and v2 send different frames, cover different plans and share one connection pool, so
silently switching sockets would change what your code receives. Catch `MobsRefusedError`, check `is_legacy_key`
and start `MetarClient` yourself if that is what you want.

## Legacy `/v1/ws/metar` (`MetarClient`)

Everything below is the 0.22.0 client, unchanged. Use it for existing integrations and grandfathered Sandbox keys.

Requires `mobs-ws` 0.17.0+ for region and platform
subscriptions, 0.18.0 for D-ATIS and feed notices (server v0.44.0+), 0.18.1 for the `amended` D-ATIS flag (server v0.46.0+), 0.19.0 for named channels and the single-station REST helpers (server v0.79.0+), and 0.20.0 for Plans v2 (refusals, `kalshi`, `cli`, HF and trader fields, print classification, Direct feeds (experimental)). Snapshot and resume are opt-in.
The client applies `awc_confirmed` frames last-wins per (`icao`,
`versions`), handles `station_late`, `station_recovered`, and `usage`
(use `request_usage()`), and ignores unknown frame types. Late alerts
are kept as the latest frame per `outage_id` and cleared on
`station_recovered`. More than one `station_late` can arrive in the
same outage. Snapshot frames are marked `cached`; they are merged into
`latest` and do not advance `seq`.

A change-only `filter`, parsed `delta`, a US `state`, a `bbox`, and a
`platform` (`polymarket_com` or `polymarket_us`) are opt-in on a
mid-session `subscribe`, not on the handshake query. From 0.19.0, named
channels such as `mobs.metar.ksea` or `mobs.hf.kord` are also mid-session
only: call `subscribe_channels` / `unsubscribe_channels` (they can be
queued before `run_forever`). A region or platform grant counts as one
subscription; a socket may hold at most 10 grants. `invalid_region`,
`unknown_platform`, `unknown_channel`, `not_in_plan`, `airport_limit`,
and `too_many_grants` are stored on `last_error`. On reconnect, the
client passes `since_seq` and `boot_id` as before, and re-subscribes held
grants and held channels. The first state, first bounding box, and first
platform can be replayed; any extra grants of the same kind are restored
by snapshot, not replay.

```python
import asyncio
import os

from mobs_ws import MetarClient

async def main():
    client = MetarClient(
        airports=["KNYC", "KLGA"],
        token=os.environ["MOBS_TOKEN"],  # or token="YOUR_API_KEY"
        snapshot=True,
        resume=True,
        platform="polymarket_com",
        on_record=lambda rec: print(rec["icao"], rec["raw_metar"], rec.get("awc_confirmed")),
    )
    # Mid-session: await client.subscribe(state="NY")
    # or await client.subscribe(bbox={"south":40.0,"west":-75.0,"north":41.5,"east":-73.0})
    # Named channels (0.19.0): await client.subscribe_channels(["mobs.metar.ksea"])
    await client.run_forever()

asyncio.run(main())
```

```bash
mobs-ws --v1 --airports KNYC,KLGA   # before 0.23.0: python -m mobs_ws --airports KNYC,KLGA
```

### Forecasts (0.21.0, server with forecasts)

Model guidance for a station and day, from three global models (`gfs`, `ecmwf`, `icon`) and, on Platform and Pro, HRRR (`hrrr`, 28 stations in the U.S. and Toronto, a run every hour). It is not an observation, not an official forecast and not an official settlement source, and MOBS is not affiliated with any platform. Every record carries an `attribution` line: show it wherever you show the values. Needs a plan with forecasts; ask the server, not the SDK, which models are live (`forecast_runs()`).

```python
import asyncio
from mobs_ws import MetarClient, forecast


def show(rec):  # a callback that raises ends run_forever: keep it small
    day = rec["days"][0] if rec["days"] else None
    print(rec["station"], rec["model"], day["tmax_c"] if day else None, "|", rec["attribution"])


client = MetarClient(
    ["KNYC"],
    token="...",
    forecasts=["KLAX", "KSEA"],            # ICAO codes or kalshi / polymarket / polymarket-us (a platform is many stations)
    fcst_models=["gfs", "ecmwf"],          # default: every model the server serves
    fcst_detail="daily",                   # "hourly" adds the hourly list
    on_forecast=show,
    on_forecast_run=lambda m: print("run ready", m["model"], m["run_time"]),
)

# later, on a running client: its own frame, the METAR subscriptions are untouched.
# Note: fcst_models and fcst_detail apply to every forecast station on the socket.
await client.subscribe(forecasts=["KDEN"], fcst_models=["icon"])

records = await asyncio.to_thread(forecast, "https://mobs.ws", token, ["KLAX", "KSEA"], models=["gfs"])  # REST
```

- `forecast_latest[(station, model)]` is the newest run held; use `ForecastRecord.from_dict(record)` for a typed view (`record.day("2026-12-11")`, `record.key`, `record.grid`). Temperatures are strings, as sent.
- `new_forecast_arrived` does not advance `seq`, is never replayed and is not in `latest` or `on_record`; a repeat or older run is ignored. After a reconnect the stations are subscribed again in their own frames, after the METAR resume, and the server sends the newest run.
- A refusal that names forecast channels (`not_in_plan`, `airport_limit`, `invalid_airports`) or says `unavailable` with `reason: forecasts_not_live` is on `client.last_forecast_error` (any error is also on `last_error`; a bad `fcst_models` / `fcst_detail` is `bad_request` and only on `last_error`). The error stays until the next forecast error or forecast data. A refused frame applies nothing, options included; the client sends the other names of that frame again by itself. After a reconnect an `invalid_airports` name is not sent again (see `client.forecast_dropped`) and a `not_in_plan` or `airport_limit` name is sent again after the others. METAR keeps working.
- `forecast_history(url, token, "KLAX", model="gfs", limit=10)` lists earlier runs; `forecast_runs(url)` tells which models are live (no key needed for the state).
- **HRRR (0.22.0, a server with HRRR on).** `hrrr` is a default model for Platform and Pro keys (and v1 Pro, file tokens, comped and legacy paid grants): with no `fcst_models` their sockets get it with the others. Sandbox never gets it: naming `hrrr` there is refused with `not_in_plan` ("HRRR forecasts are on Platform and Pro."), on the socket (`last_forecast_error`) and as a 403 `MobsHTTPError` over REST. `hrrr` alone on stations outside its grid is `invalid_airports` ("no hrrr forecast for these stations"); mixed with another model or station it is silent (those stations get no `hrrr` record). Each `hrrr` day has `valid_from` / `valid_through` (`ForecastDay`), the first and last forecast hour inside the day: a run reaches 18 or 48 hours ahead, so its first and last days are partial. `forecast_runs(url, token)` lists the stations HRRR covers in `models.hrrr.icaos` (Platform and Pro). `forecast_history(..., model="hrrr", before=run_time)` pages back through the plan's window.
- How far back `forecast_history` goes depends on the plan: Sandbox and Platform 7 days, Pro and plain file tokens 30 days, other grants 7 days. Each run in it has `run_time`, `receipt_time`, `revision` and `days` with the daily highs and lows only (`ForecastDay.from_dict(day)` reads them; the sampled values and `step_h` are None).
- REST errors raise `MobsHTTPError` with `status`, `code` and `body`: 401 `unauthorized`, 403 `not_in_plan` (on plans v2 the body also names your `plan` and `platforms`), 403 `forbidden` (a key without the latest scope), 409 `platform_not_selected`, 422 `bad_request`, `invalid_airports`, `airport_limit`, `unknown_platform` or `response_too_large`, 429 `rate_limited`, and 503 `unavailable` with `reason: forecasts_not_live` (try again later: `retry_after_s`). A server with forecasts switched off answers 404 with a plain-text body, so `code` is None.
- `fcst_models` must name models the server serves. While the server serves fewer models (before it knows a model's runs, only `gfs` can be named), a list with a model it does not serve is refused with `bad_request`, which is only on `last_error`. The SDK passes the server's message through as sent; it ends "this build serves" followed by the models the server accepts at that moment (for example "gfs, ecmwf, icon", or "gfs" alone while only `gfs` can be named). What happens to the stations depends on the frame. When the list went out in its own options frame (after a reconnect, or when options set earlier go out before the first stations), the refusal changes nothing else and the station frames that follow still apply, with the models the socket already had (every model the server serves when none was set). When the stations and `fcst_models` went out in one frame (`subscribe(forecasts=[...], fcst_models=[...])` or `subscribe_forecasts(targets, models=...)`), the server refuses the whole frame: nothing in it applies, nothing is resent, and those stations stay unsubscribed on this socket until the next reconnect or until you subscribe them again. Either way, `on_forecast` can fire for a model that is not in `client.fcst_models`: ignore frames whose `model` is not in your list.
- The REST helpers block (urllib): call them with `await asyncio.to_thread(...)` inside async code.

### Plans v2, print classification and Direct feeds (0.20.0)

Needs a server with Plans v2 (the Sandbox, Platform and Pro plans). Everything from 0.19.x keeps working except the behavior changes in the CHANGELOG (a 409 ends `run_forever`, `latest` never goes back to an older `obs_time`, a repeated `versions` can call `on_record` again).

- **Handshake refusals.** A `409` (`platform_not_selected`: the account has not picked a platform yet) stops
  `run_forever`: retrying cannot fix it. The reason is on `client.last_refusal` (`status`, `code`, `message`,
  `retry_after_s`, `body`) and `client.last_error` (with `account_url`), and `mobs-ws --v1` exits with it. A
  `429` (`rate_limited`) or `503` (`unavailable`, `lag_unavailable`) retries with the usual backoff but never
  sooner than the server's `Retry-After` (plus a little jitter). `401` and `403` still stop, and so does a server
  close with code 4403 (key revoked, access ended). Every refusal sets `last_refusal` and `last_error`.
- **`kalshi` and `cli`.** `kalshi` is a platform (`platform_slug`, `platform_name`, `KNOWN_PLATFORMS`,
  `CHANNEL_PLATFORMS`) and `cli` a channel product (`mobs.cli.knyc`, `mobs.cli.kalshi`, `mobs.cli.polymarket-us`; there is no `mobs.cli.polymarket`).
  `ERROR_CODES` adds `lag_unavailable` and `platform_not_selected`.
- **Sandbox, Platform and Pro on the socket.** `client.plan_state` mirrors the server's `plan_state` (`tier`,
  `platforms`, `rt_station`, `lag_s`) and `client.lag` its per-channel Sandbox `lag` object, both from the latest
  `subscription_updated` (None until the server sends them).
- **Same `versions`, later frame.** For one `icao` and `versions`, a copy with `awc_confirmed: true` replaces one
  without it (never the other way round), then the later frame wins, and a cached frame never replaces a live
  one from the same socket (held records are marked cached when a socket opens, so the new socket's snapshot or
  replay can update them). A second `new_metar_arrived` after `awc_confirmed` (the report as AWC shows it, live or
  replayed) therefore updates the stored record, and `on_record` fires again for the same `versions`. Until that
  copy arrives, a confirmed record can still say `awaiting_awc` in `platforms_class`; the server sends no AWC copy
  when it has no text for it. With the trader fields on, `awc_confirmed` also sets `type_confirmed` on the held record.
- **Print classification** (only while the server has it on for your key; fields are absent until then).
  Records carry `print_class` and `platforms_class`; `DatisRecord` gains `print_class` and `platforms_class`.
  `is_settlement_print(record, "polymarket")` returns the platform entry's `settlement_print`
  (True, False, or None when the record has no entry) and `qualifier(record, "polymarket")` returns the reason
  on a false entry (`speci`, `no_temp`, `after_cutoff`, `awaiting_awc`; the last is Polymarket only) or None. A SPECI is
  labeled on the stream like any other print (`print_class` `speci`, `qualifier` `speci`). These are guidance only: MOBS is
  not a platform's source and is unaffiliated with Kalshi, Polymarket and Polymarket US. Each platform's own
  resolution is final.
- **Direct feeds (experimental)** (Platform and Pro; off on the server until MOBS turns them on, and an opt-in then gets
  an `unavailable` error). Where a country's own weather service publishes a METAR or SPECI before AWC, MOBS sends that
  text as a separate `early_metar_arrived` frame. It is not the AWC print and not a resolution value: show its `label`
  and treat the official report as the one that counts. `MetarClient(..., early=True)` adds `early=experimental` to the
  handshake (kept on reconnect); `await client.set_early(True/False)` sends `"early": "experimental"` (or `null`)
  mid-session. The names on the wire are the same as ever (`early`, `early_metar_arrived`, `early_versions`,
  `supersedes_early`); the Python names keep `early` too. Frames go to `client.early_latest` (newest per station) and
  `on_early`, never to `latest` or `on_record`. A print with `supersedes_early` replaces the one it names. An early
  print is dropped when an official record for that station and `obs_time` (or a later METAR) arrives; the server sends
  no frame that confirms, rejects or expires one. A refused opt-in (`not_in_plan` or `unavailable`) arrives as an
  `error` frame and is kept on `client.last_early_error` (and `last_error`; the match is on the server's message, which begins "Direct feeds (experimental)", so `last_error` is the reliable copy); the server then drops the opt-in and
  `client.early_on` turns False. Direct feeds are WebSocket only.

### CLI, kalshi, HF and trader fields (0.20.0)

- `mobs.cli.{icao|kalshi|polymarket-us}` (Platform and Pro, for Kalshi and Polymarket US stations; there is no `mobs.cli.polymarket`; CLI frames are not replayed after a resume, so take `fetch_station(..., "cli", icao)` for a snapshot) and the
  kalshi platform channels (`mobs.metar.kalshi`, …). `new_cli_arrived` records are kept per
  (icao, `climate_date`) in `cli_latest` and passed to `on_cli`. `issuance_type` is
  `preliminary`, `final`, or `corrected` (the values changed from the first final for that
  date; a same-value re-issue stays `final`).
- `new_hfmetar_arrived` readings (Platform and Pro) are kept per icao in `hf_latest` and passed to `on_hf`. HF is live only: no `seq`, no snapshot, not replayed after a resume. The client keeps the newest reading per station, so an older reading in the same batch reaches `on_frame` only.
- `MetarClient(..., fields="trader")` (or `await client.set_fields("trader")`) asks the
  server for the trader fields on every record: `revision`, `supersedes`, `change`, `cor`,
  `type_confirmed`, `temp_src`, `temp_c_x10`, `temp_f`, `max_6h_c`, `min_6h_c`, `max_24h_c`,
  `min_24h_c`. A revision is not always a correction: only `change == "cor"` is a COR.
- `latest` never goes back to an older `obs_time`: a late revision of an earlier report, a
  snapshot or a backfill does not replace a newer report and does not call `on_record`. Such a report (a late COR,
  or AWC's copy of an earlier routine METAR after a SPECI) goes to `on_revision` and `client.older` (newest 12
  `obs_time` per station, keyed by `obs_time`; it also holds each report a later one replaced) when it is new to the
  client or changes. After a partial resume, a missed report older than the `GET /v1/metar/latest` row reaches
  `on_revision`, not `on_record`.
- `on_record` fires for a second frame with the same `versions` only when it adds something (the AWC copy after
  `awc_confirmed`, a confirmed snapshot); a reconnect snapshot that repeats the held report does not.

### Named channels (0.19.0, server v0.79.0+)

Channels go in a `subscribe` message, not in the handshake query. From
0.20.0 the plans are Sandbox (`mobs.metar.*` on its platform), Platform
(adds `mobs.hf.*` and `mobs.cli.*` on its platform) and Pro (every product and
platform; D-ATIS is Pro only); platform channels are `mobs.metar.polymarket`,
`mobs.hf.polymarket-us`, `mobs.cli.kalshi`, and so on. Servers of the 0.19.0
era had Free and Pro plans. `channel_name("metar", "KSEA")` builds
`mobs.metar.ksea`. `fetch_station` calls `GET /v1/{metar|hf|datis|cli}/{icao}`;
`fetch_platforms` calls the public `GET /v1/platforms[/{name}]` and sends
no key.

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

### D-ATIS and feed notices (0.18.0, server v0.44.0+)

Pass `datis=["KLGA"]` (handshake) or call `await client.subscribe_datis(["KJFK"], types=["combined"])`
mid-session; `await client.unsubscribe_datis([...])` drops them without touching METAR. The key
needs the `datis` scope. Each `new_datis_arrived` record is kept in `datis_latest` per
`(icao, type)`: a later `issued_at` wins, then a higher `revision`. `on_datis(record)` fires when
it changes. Snapshot frames (`cached: true`) do not advance `seq`. `backlog: true` marks a newer copy
that arrived late. `datis_types` (`combined`, `arr`, `dep`) are sent with a subscribe once the
socket opens. On a resume fallback with `datis_fallback`, the client refetches
`GET /v1/datis/latest`. `DatisRecord.from_dict()` gives a typed view, and `to_dict()` gives back the
server's shape.

Record times end in `+00:00`: `issued_at` is the broadcast's HHMMZ (`YYYY-MM-DDTHH:MM:00+00:00`, no
milliseconds), and `arrived_at` and `source_time` carry milliseconds. Feed notice times end in `Z`.
Measure latency as `arrived_at` minus `source_time`. From 0.18.1 (server v0.46.0+), `amended: true` marks
a new letter issued under the same `issued_at` (a real amendment, `revision` 0). The server leaves the
field out otherwise, and `DatisRecord.amended` is then `False`.

A server without D-ATIS answers with no `datis_icaos`. The client then sets `datis_supported = False`
and `last_error` to `{"code": "unsupported", "message": "server does not support D-ATIS"}`, and
`subscribe_datis()` raises `RuntimeError("server does not support D-ATIS")`. METAR keeps working.
A key without the scope gets `forbidden`, and a server with the product off gets `unavailable`;
both land on `last_error`.

`feed_notice` frames replace `client.notices` (whole state) and call `on_feed_notice(notices)`.
Opt out with `notices=False`, or later with `await client.set_notices(False)`.

D-ATIS from mobs-ws is not for operational or flight-safety use; it is best effort with no guarantee.

```python
client = MetarClient(
    ["KLGA"], datis=["KLGA"], datis_types=["combined"],
    on_datis=lambda rec: print(rec["icao"], rec["type"], rec["letter"], rec["text"][:60]),
    on_feed_notice=lambda notices: print([n["message"] for n in notices]),
)
```

MIT licensed. See [LICENSE](https://github.com/Mobs-ws/mobs-sdks/blob/main/LICENSE).
