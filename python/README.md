# mobs-ws

Official Python client for the MOBS `/v1/ws/metar` WebSocket (protocol 4).

Requires Python 3.11+. `mobs-ws` 0.17.0+ for region and platform
subscriptions, 0.18.0 for D-ATIS and feed notices (server v0.44.0+), 0.18.1 for the `amended` D-ATIS flag (server v0.46.0+), 0.19.0 for named channels and the single-station REST helpers (server v0.79.0+), and 0.20.0 for Plans v2 (refusals, `kalshi`, `cli`, HF and trader fields, print classification, Direct feeds (experimental)). The only runtime dependency is `websockets`. HTTP backfill
uses urllib from the standard library. Snapshot and resume are opt-in.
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

The API key is never embedded. Pass it to the constructor, or set
`MOBS_TOKEN`.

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
python -m mobs_ws --airports KNYC,KLGA
```

## Forecasts (0.21.0, server with forecasts)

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

## Plans v2, print classification and Direct feeds (0.20.0)

Needs a server with Plans v2 (the Sandbox, Platform and Pro plans). Everything from 0.19.x keeps working except the behavior changes in the CHANGELOG (a 409 ends `run_forever`, `latest` never goes back to an older `obs_time`, a repeated `versions` can call `on_record` again).

- **Handshake refusals.** A `409` (`platform_not_selected`: the account has not picked a platform yet) stops
  `run_forever`: retrying cannot fix it. The reason is on `client.last_refusal` (`status`, `code`, `message`,
  `retry_after_s`, `body`) and `client.last_error` (with `account_url`), and `python -m mobs_ws` exits with it. A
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

## CLI, kalshi, HF and trader fields (0.20.0)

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

## Named channels (0.19.0, server v0.79.0+)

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

## D-ATIS and feed notices (0.18.0, server v0.44.0+)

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
