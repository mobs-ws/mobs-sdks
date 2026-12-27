# Changelog

The official client is the Python package `mobs-ws` on PyPI. There is no JS package; the npm package was removed.

## 0.23.0 (Python only)

`/v2/ws` is the default. `MetarClient` (`/v1/ws/metar`) is unchanged, so code that uses it stays on
`/v1/ws/metar`. The `mobs-ws` command changed: a bare `mobs-ws` now uses `/v2/ws` (see "Command line" below).

- **New: `MobsClient`** (`mobs_ws.v2`, `wss://mobs.ws/v2/ws`, protocol 2). `hello`; `subscribe` and `unsubscribe`
  with `stations` (`"us"`, `"all"`, ICAO codes), `products` (`"all"` or `metar`, `hf`, `datis`, `cli`, `dsm`,
  `forecast`, `direct`) or `rules`, plus `snapshot` and your own `id`; `unsubscribe(all=True)`; `wait=True` returns
  the answer or raises `SubscriptionError`. Requests over 32 rules or 200 listed stations are split. Callbacks for
  `hello`, `subscribed`, `unsubscribed`, `event`, `snapshot`, `snapshot_end`, `notice`, `error`, every frame and each
  close; unknown frame types and keys are ignored. `client.active` mirrors the server; `client.latest` keeps the newest
  record per product and key.
- **Resume:** `client.cursor` is (`boot_id`, highest event `seq`), never a snapshot `seq`. After a reconnect the client
  rebuilds the subscription from the server's last `active` view and sends `since_seq` and `boot_id` on the first
  subscribe, waits for its answer, then sends the rest (including requests the old socket never answered). `full`,
  `partial` and `none` replays and `replay_truncated` with its fallback snapshots are handled; a replayed event the
  client already has is skipped. `resume_from=(boot_id, seq)` resumes across process restarts.
- **Heartbeat:** the client sends an application heartbeat (`{"op":"ping"}`) every 20 seconds and reconnects when the
  socket goes silent: no `pong` and no other frame for 15 seconds. A `pong` that comes after a long replay or many
  snapshots is waited for while those frames keep arriving, and an `error` frame with the ping's `id` also counts
  as an answer. `await client.ping()` measures a round trip.
- **Reconnects and refusals:** backoff 1, 2, 4 ... seconds with jitter, capped at 60; `Retry-After` is honored on
  `429` and `503`, and a `4429` close waits at least 15 seconds. `run_forever` raises `MobsRefusedError` and does not
  retry on `401`, any `403` (`websocket_not_in_plan`, `plan_required`, `access_expired`, `access_pending`,
  `key_limit`, `forbidden`), `410`, `422`, a `4403` close, or a `404` from a server that never sent `hello` (no
  `/v2/ws` there). A grandfathered Sandbox key is refused with the same `websocket_not_in_plan` code as Trial, but its
  body carries `legacy_ws: "/v1/ws/metar"`: `MobsRefusedError.is_legacy_key` and `is_legacy_refusal()` tell them
  apart, and the error's message names `MetarClient` (`mobs-ws --v1 --airports <ICAO,...>`) before the server's
  text (handshake refusal or `4403` close). There is no automatic fallback to `/v1/ws/metar`, and the SDK never
  holds both sockets.
- **The key:** sent only in the `Authorization: Bearer` header. `MobsClient` and now `MetarClient` give
  `websockets` the same logger (`mobs_ws.wire`, where `MetarClient` used the library's default `websockets.client`)
  with a filter that replaces the header value and any `token=` value in the logged request line with `[redacted]`,
  so DEBUG handshake logs never show the key. `MetarClient` is otherwise unchanged.
- **New: `MobsREST`** (`mobs_ws.rest`): the snapshot files (`/v1/snapshots/observations.json`,
  `/v1/snapshots/forecasts.json`, with `ETag` / `304`), the history index and day files (`/v1/history`,
  `/v1/history/{product}/{day}.ndjson`, gzip, `stations=` and `models=` filters, streamed with `iter_history_day`;
  each line is the v2 event envelope plus `boot_id`), and the current REST routes (`/v1/metar`, `/v1/metar/latest`,
  `/v1/metar/latency`, `/v1/{metar,hf,datis,cli,dsm}/{icao}`, `/v1/metar/{icao}/latency`, `/v1/datis`,
  `/v1/datis/latest`, `/v1/datis/history`, `/v1/forecast/latest`, `/v1/forecast/{icao}`, `/v1/forecast/{icao}/runs`,
  `/v1/forecast/runs`, `/v1/platforms`, `/v1/health`, `/v1/health/history`, `/v1/status`, `/v1/stations`). Plan
  refusals raise `PlanError` (`plan_required`, `snapshot_only`, `not_in_plan`, `history_not_in_plan` with `days` and
  `oldest`, `key_limit`, ...), `429` raises `RateLimitedError` with `retry_after_s`, `410` raises `RetiredError`;
  all are `MobsHTTPError`. `RETIRED_ROUTES` lists `/v1/ws`, `/v1/latest`, `/v1/latency` and
  `POST /v1/account/trial`. `request(path)` only takes a path on `base_url` (a single leading `/`): `.host/x`,
  `@host/x`, `//host/x`, a backslash or a control character raise `ValueError` before anything is sent, so the key
  never goes to another host. The 0.19 to 0.22 REST helpers are unchanged.
- **Command line:** `mobs-ws` streams `/v2/ws` frames as JSON lines (`--stations`, `--products`, `--rules`,
  `--no-snapshot`, `--url` or `MOBS_V2_URL`). `mobs-ws --v1 --airports ...` runs `MetarClient` (`--url` or
  `MOBS_WS_URL`) and now prints its records. **Changed:** a bare `mobs-ws` now uses `/v2/ws` (`us` stations,
  `metar`); in 0.22 it streamed KNYC and KLGA from `/v1/ws/metar`. Add `--v1` to keep the legacy socket. Two 0.22
  command lines stop with a message that names `--v1` instead of moving to `/v2/ws`: `--airports` without `--v1`,
  and `MOBS_WS_URL` set without `--v1` when neither `--url` nor `MOBS_V2_URL` is set (so a key set up for that
  address is not sent to `wss://mobs.ws/v2/ws`). With `--v1`, the `/v2/ws` options (`--stations`, `--products`,
  `--rules`, `--no-snapshot`) are an error instead of being ignored. A refused key exits with the server's reason;
  a Sandbox key is pointed at `mobs-ws --v1 --airports <ICAO,...>`.
- **Docs:** the README is organized around `/v2/ws`, with a migration guide from `MetarClient` and the legacy
  client's documentation unchanged under "Legacy". `MobsHTTPError` gains `retry_after_s` (None from the older
  helpers).
- **Not in this release:** no JS change (there is no JS package), no tag, no PyPI publish.

## 0.22.0 (Python only)

For the HRRR model (High-Resolution Rapid Refresh), which a server turns on separately. Against a server without it nothing changes: every existing call, field and default is the same.

- **Types:** `ForecastDay.valid_from` / `ForecastDay.valid_through` (str or None): on `hrrr` days, the first and last forecast hour inside the day (UTC). None for every other model. `to_dict` includes them only when set, so other models' days keep the server's shape.
- **REST:** `forecast_history(..., before="2026-12-13T18:00:00Z")` asks only for runs older than that run time (paging back through the plan's history window). A malformed value raises ValueError before anything is sent; a server without HRRR answers 422.
- **Docs:** `hrrr` in the README: Platform and Pro (plus v1 Pro, file tokens, comped and legacy paid), a default model for those plans, never Sandbox; the `not_in_plan` and `invalid_airports` refusals; 28 stations in the U.S. and Toronto (`models.hrrr.icaos` on `forecast_runs`); 24 runs a day. No SDK change is needed to subscribe: model ids are checked for shape only.
- **Not in this release:** no JS change (there is no JS package), no tag, no PyPI publish.

## 0.21.1 (Python only)

Docs, comments and tests only: no SDK behaviour changed, and no frame, call, field or default changed.

- **README:** the unknown-model `bad_request` is the server's message, passed through as sent. It ends "this build serves" followed by the models the server accepts at that moment ("gfs, ecmwf, icon", or "gfs" alone while only `gfs` can be named). The text itself comes from the server, not the SDK.
- **Comment:** `FORECAST_CHUNK` is also used when the client sends the rest of a partly refused frame again, not only after a reconnect.
- **Tests:** a forecast name the strict check refuses (`LAX`, `coinbase`) raises `ValueError` and sends and stores nothing at every subscribe entry point and in the constructor; the REST error mocks in `test_v021.py` use the bodies the server sends (503 `unavailable` with `reason: forecasts_not_live`, a 404 with no `error`); the fixture/docs banned-word test also checks for dollar amounts and agency names; a comment says `history_depth_runs` is a hand-written summary.
- **Not in this release:** no JS change, no tag, no PyPI publish by this pull request.

## 0.21.0 (Python only)

Needs a server with forecasts turned on for the new calls. A server without them answers a forecast subscribe with an error (the forecast subscribe is a frame of its own, so nothing else changes) and the REST calls with 404 or 503. Everything from 0.20.x keeps working unchanged: no existing call, field or default changed, except the two small points under "Changed" below. This release is not published by this pull request.

- **Types:** `ForecastRecord` (one station, one model, one run) with `ForecastDay`, `ForecastHour` and `ForecastGrid`; `from_dict` and `to_dict` in the server's shape, hashable, `ForecastRecord.key` is the server's dedupe key (station, model, run_time, revision) and `ForecastRecord.day(date, basis)` finds a day. Temperatures are strings as sent. Show `attribution` wherever you show the values.
- **Subscribe:** `subscribe(forecasts=["KLAX", "polymarket"], fcst_models=["gfs", "ecmwf", "icon"], fcst_detail="daily")`, `subscribe_forecasts` / `unsubscribe_forecasts`, and the same keys on the constructor. The forecast subscribe is always its own frame: never in the handshake, never in a frame with METAR icaos, grants or channels, and never in `reconnect_subscribe_bodies`. `subscribe`, `unsubscribe`, `subscribe_channels` and `unsubscribe_channels` split a `mobs.fcst.*` name out of a `channels` list and send it after the METAR frame. After a reconnect the forecast subscriptions are sent again, after the METAR resume, once the first `subscription_updated` arrives: `fcst_models` / `fcst_detail` in one frame, then the stations in frames of at most 50 channels, so one refused name cannot cost the others. After a refusal that names `mobs.fcst.*` channels, an `invalid_airports` name is not sent again (it is listed in `forecast_dropped`) and a `not_in_plan` or `airport_limit` name is sent again after the others, in frames of its own (it can pass later). When a refusal names only some of the names in a frame, the others (the frame applied nothing) are sent again at once. `fcst_models` / `fcst_detail` given at construction go out in a frame of their own before the first station frame of each socket.
- **Frames:** `new_forecast_arrived` keeps the newest run per (station, model) in `forecast_latest` and calls `on_forecast` once per new run or revision (a repeat, an older run or a snapshot copy is ignored; the same run with `hourly` replaces a daily copy; run times compare as instants). `forecast_run_ready` is kept per model in `forecast_runs` and passed to `on_forecast_run` once per run. Neither touches `seq`, `latest`, `older` or `on_record`. `held_forecast`, `held_fcst_models` and `held_fcst_detail` mirror `subscription_updated`. A forecast refusal (its `channels` are all `mobs.fcst.*`: `not_in_plan`, `airport_limit`, `invalid_airports` from a server with phase 5; or `unavailable` with `reason: forecasts_not_live`) is on `last_forecast_error` and `last_error` and does not change D-ATIS or Direct feeds state; `last_forecast_error` stays until the next forecast error or forecast data. A refused `fcst_models` or `fcst_detail` (`bad_request`) has no channels: it is only on `last_error`. A refused frame applies nothing, options included.
- **REST:** `forecast(url, token, airports=[...] | platform=..., models=, detail=)` returns `list[ForecastRecord]`; `forecast_history(url, token, icao, model=, limit=)` and `forecast_runs(url, token=None)` return the body. `forecast_url` builds the address. All raise `MobsHTTPError` on a non-200 answer. They block (urllib, 15 s timeout): in async code call them with `await asyncio.to_thread(forecast, ...)`. History depth follows the plan: Sandbox and Platform 7 days, Pro and plain file tokens 30 days, other grants 7 days. A forecast target must be a four-character ICAO code or `kalshi` / `polymarket` / `polymarket-us` (anything else raises ValueError before it is sent, so one malformed name cannot get a whole frame refused); `forecast_history` takes an ICAO only. The SDK is checked against frames and bodies captured from the server's own code (`python/tests/fixtures/forecast_server.json`, mobs v0.55.138) for `gfs`, `ecmwf` and `icon`.
- **Changed:** the new forecast REST helpers send the API key as an unredirected header, so a redirect never carries it to another address; the older helpers are unchanged. `subscribe_channels` and `unsubscribe_channels` with a `mobs.fcst.*` name no longer put it in the METAR frame (nothing is sent if a forecast name is malformed).
- **Known limit:** if a refused grant resume leaves the socket without its grants, the next reply may report none and the client's remembered grants shrink; re-send the grant (the METAR resume is unchanged from 0.20.x). **Old clients:** an unknown frame type is still ignored (and still reaches `on_frame`); a 0.20.0 client given a server's forecast frames ignores them. 0.20.x had no forecast handling: do not pass `mobs.fcst.*` names to its `subscribe_channels` (it sends them in the METAR frame); use 0.21.0.
- **Not in this release:** no JS change (there is no JS package), no tag, no PyPI publish.

## 0.20.0

Needs a server with Plans v2 (the Sandbox, Platform and Pro plans) for the new behaviour. CLI channels need a server with `mobs.cli.*`; `fields="trader"` needs the server's trader fields (an older server answers the handshake with HTTP 422); Direct feeds (experimental) need the server to have them switched on. Everything from 0.19.x keeps working except for the behavior changes listed next.

**Behavior changes from 0.19.x (read before upgrading):**

- `run_forever` returns on a 409 `platform_not_selected` (below); it never returned on a refusal before.
- `latest` no longer moves backwards: a report with an older `obs_time` than the held one is not stored in `latest` and does not call `on_record`. It goes to `older` and `on_revision` (new) instead, so a late COR, or AWC's copy of an earlier routine METAR after a SPECI, is not lost.
- `on_record` fires again for a second frame with the same `versions` when it adds something (the AWC copy after `awc_confirmed`, a confirmed snapshot after a reconnect). It does not fire for a snapshot that only repeats what is held, and the held `ingest_age_s` is kept (a snapshot sends null).
- `last_error` is now also set by handshake refusals, including a 429 or 503 the client retries, and has a `status` key.
- `CHANNEL_PRODUCTS`, `CHANNEL_PLATFORMS` and `KNOWN_PLATFORMS` grew (`cli`, `kalshi`), and `channel_name("cli", "polymarket")` raises.
- A cached row of the same report keeps fields it lacks (for example trader keys after `set_fields(None)` and a reconnect, until the report changes).

- **`run_forever` now stops on a 409.** Up to 0.19.x it retried every handshake refusal, a 409 included. From 0.20.0 a 409 `platform_not_selected` (the account has no platform picked yet) ends `run_forever` with no retry: pick a platform for the account, then start the client again. Read `last_refusal` / `last_error`, or close code 4409, to tell this stop from a normal one. Code that relied on `run_forever` never returning should handle it.
- **Handshake refusals:** a 409 (`platform_not_selected`) stops `run_forever` (close code 4409 from `connect_failure_code`, `should_retry` is false) and sets `last_refusal` and `last_error` (with `account_url`). 429 and 503 retry with the jittered backoff but never sooner than `Retry-After` (header, else the body's `retry_after_s`; clamped to 300 s, plus up to a quarter of it as jitter). Every refusal sets `last_refusal` and `last_error`, and `python -m mobs_ws` exits with the reason on 401, 403 and 409. New: `refusal_info`, `retry_wait`, `parse_retry_after`, `CLOSE_AUTH`, `CLOSE_PLATFORM_NOT_SELECTED`, `MAX_RETRY_AFTER_S`, `last_refusal`.
- **Direct feeds (experimental):** `MetarClient(early=True, on_early=...)`, `set_early()`, `early_latest`, `early_on`, `last_early_error`, `merge_early`, `drop_early_for`. The opt-in is `early=experimental` on the handshake, or `"early": "experimental"` (`null` to turn off) on a subscribe, exactly as the server expects; wire names are unchanged (`early`, `early_metar_arrived`, `early_versions`, `supersedes_early` and the frame fields, `not_in_plan` and `unavailable` for a refusal), and so are the Python names. Frames never enter `latest` or `on_record`; each is a labeled copy that is not the AWC print and never a resolution value (show its `label`). A SPECI arrives labeled like the official stream (`print_class` `speci`, `qualifier` `speci`). A print with `supersedes_early` replaces the one it names; the official record for the same `obs_time` (or a later METAR) retires the early copy, and an early print for a report already held (as `latest` or in `older`) is ignored. A refused opt-in lands on `last_early_error` (matched on the server's message, which begins "Direct feeds (experimental)"; `last_error` always holds the frame whatever the wording, and a refusal with other wording is not recognised) and the server drops the opt-in (`early_on` turns False and the book is cleared).
- **Plans v2:** `plan_state` and `lag` mirror the last `subscription_updated` (tier, platforms, Sandbox real-time station and lag). `kalshi` joins `KNOWN_PLATFORMS` and is appended to `CHANNEL_PLATFORMS`; `cli` is appended to `CHANNEL_PRODUCTS`. `platform_slug()` and `platform_name()` map channel names and grant slugs. `ERROR_CODES` adds `lag_unavailable` and `platform_not_selected`.
- **Merge rule (`newer_than`):** `obs_time` first. An older report never replaces a newer one, live or not (a late COR or a national revision of an earlier report, a snapshot, a replay, or a `GET /v1/metar/latest` backfill); `on_record` is not called for it. New: `MetarClient(on_revision=...)` is called when a report older than `latest` is new to the client or changes (including `awc_confirmed` applied to it), and `client.older` holds them per station and `obs_time` (the newest 12 per station; it also holds each report a later one replaced, so its `awc_confirmed` and later copies are tracked; a revision older than the 12 kept is delivered once and not kept). After a partial resume, reports the client missed that are older than the `GET /v1/metar/latest` row reach `on_revision`, not `on_record`. `on_frame` still sees every frame. A later `obs_time` always wins. For the same `obs_time` a different `versions` wins (with the trader fields, a lower `revision` never replaces a higher one). For the same `icao` and `versions`, `awc_confirmed: true` beats an unconfirmed copy (never the reverse), then the later frame wins; a cached frame never replaces a live one from the same socket, and a replayed frame counts as live. Records held from an earlier socket are marked cached when a socket opens, so the new socket's snapshot or resume rows can update them, and `on_record` now fires again for a second frame with the same `versions` (the AWC copy that follows `awc_confirmed`). A cached row of the same report keeps fields it lacks. With the trader fields, `awc_confirmed` also sets `type_confirmed` on the held record.
- **Print classification:** `DatisRecord.print_class` and `DatisRecord.platforms_class` (read and written by `to_dict` only when present; the record stays hashable); `is_settlement_print(record, platform)` and `qualifier(record, platform)` read a record's `platforms_class` defensively (guidance only; the platform's own resolution is final; MOBS is not a platform's source and is unaffiliated with any of them).
- **CLI and kalshi channels:** `CLI_PLATFORMS` is `("kalshi", "polymarket-us")` and `channel_name("cli", "polymarket")` raises (there is no `mobs.cli.polymarket`). A `mobs.metar.kalshi` channel echoed in `platforms` is not re-sent as a `platform` grant. `fetch_station(url, token, "cli", icao)` reads `GET /v1/cli/{icao}`. CLI is on the Platform and Pro plans.
- **`new_cli_arrived`:** kept per (icao, `climate_date`) in `cli_latest` (`merge_cli`: a full-day report beats a preliminary one, then the later `issuance_time`; an identical snapshot copy is ignored) and passed to `on_cli`. CLI frames do not advance `seq` (they are never replayed). `held_cli` mirrors `subscription_updated.cli_icaos`. `issuance_type` `corrected` means the values changed from the first final for that date; a same-value re-issue stays `final`.
- **`new_hfmetar_arrived`:** kept per icao in `hf_latest` (`merge_hf`, later `obs_time` wins) and passed to `on_hf`. Live only, no `seq`. `held_hf` mirrors `hfmetar_icaos`.
- **Trader fields (opt-in):** `MetarClient(fields="trader")` adds `fields=trader` to the handshake (and to the resume backfill URL), so records carry `revision`, `supersedes`, `change`, `cor`, `type_confirmed`, `temp_src`, `temp_c_x10`, `temp_f`, `max_6h_c`, `min_6h_c`, `max_24h_c` and `min_24h_c`. `set_fields("trader" | None)` changes it mid-session; `held_fields` mirrors the server's echo. `handshake_url` and `latest_url` take `fields=`; anything other than `"trader"` or `None` raises `ValueError`. A revision is not always a correction: only `change == "cor"` is a COR. Without `fields`, the client sends exactly what 0.19.0 sent.
- **JS:** there is no JS package; the npm package was removed.

## 0.19.0 (Python only)

Needs server v0.79.0+ (the Free and Pro plans) for channels and the single-station paths. Everything from 0.18.x keeps working unchanged. This release is not published to npm; `js/package.json` stays at 0.18.1.

- **Channels:** `subscribe_channels` and `unsubscribe_channels` send `{"action": "subscribe"|"unsubscribe", "channels": [...]}` with names `mobs.{metar|hf|datis}.{icao|polymarket|polymarket-us}`. `channel_name` builds one. Held channels are restored on reconnect in the first subscribe (with `since_seq` / `boot_id`); `held_channels` mirrors the server's `subscription_updated.channels`. A platform the server echoes in `platforms` because of a metar platform channel is not re-sent as an old `platform` grant.
- **Plans:** Free takes `mobs.hf.{icao}` (US stations, 5 per account) on 1 connection; Pro takes every product and the platform channels. Kalshi is not a channel (`unknown_platform`).
- **REST:** `fetch_station` (`GET /v1/{metar|hf|datis}/{icao}`, the whole body; `data` is null when there is no report yet) and `fetch_platforms` (`GET /v1/platforms[/{name}]`, public). Non-200 answers raise `MobsHTTPError` with `status` and `code` (the body's `error`). `station_url` and `platforms_url` build the URLs.
- **Error codes:** `ERROR_CODES` adds `unknown_channel`, `not_in_plan` and `airport_limit`. `CHANNEL_PRODUCTS` and `CHANNEL_PLATFORMS` are exported.

## 0.18.1

Works with any 0.18.0-compatible server; `amended` needs server v0.46.0+. Nothing else changes.

- **`amended` on D-ATIS records:** `DatisRecord.amended` (Python, `bool = False`, after `versions`) is read by `from_dict` (only a real `true` counts). The new `DatisRecord.to_dict()` gives back the server's shape and field order, with `amended` only when true. JS: the `DatisRecord` JSDoc typedef gains the optional `amended`. The server sends `amended: true` when the letter changed under the same `issued_at` as the held bulletin for that icao and type (a real amendment, `revision` 0), and leaves it out otherwise. Both clients already passed it through on `on_datis` / `onDatis` and in `datis_latest` / `datisLatest`.
- **Time notes fixed:** record times end in `+00:00`. `issued_at` is `YYYY-MM-DDTHH:MM:00+00:00` (the broadcast's HHMMZ, no milliseconds), and `arrived_at` / `source_time` are `YYYY-MM-DDTHH:MM:SS.mmm+00:00`. `datis_time` is SWIM's `DATISTime` (ddhhmm), null when the source has none. Feed notice times and `/v1/status` `last_published_at` end in `Z`. Measure latency as `arrived_at` minus `source_time`, never from `issued_at`.

## 0.18.0

Needs server v0.44.0+ for D-ATIS and feed notices. METAR use is unchanged, and 0.17.0 keeps working against v0.44.0.

- **D-ATIS on `/v1/ws/metar`:**
  - The `datis` handshake option (`datis=` query).
  - `subscribe_datis` / `subscribeDatis` with `types`, and `unsubscribe_datis` / `unsubscribeDatis`.
  - `datis_types` / `datisTypes` are sent with a subscribe once the socket opens.
- **D-ATIS records:**
  - `new_datis_arrived` handling: kept per (icao, type), newest `issued_at` then `revision`.
  - The `on_datis` / `onDatis` callback.
  - Snapshots do not advance `seq`.
- **Resume:** a fallback with `datis_fallback` refetches `GET /v1/datis/latest`.
- **Types:** `DatisRecord` (Python dataclass, JS JSDoc typedef); JS also gets a `FeedNotice` typedef. `DATIS_TYPES`, `merge_datis` / `mergeDatis` and `fetch_datis_latest` / `fetchDatisLatest` are exported.
- **Feed notices:** `feed_notice` frames go to `notices` (whole state) and call `on_feed_notice` / `onFeedNotice`. Opt out with `notices=False` / `notices: false` (handshake `notices=false`), or toggle with `set_notices` / `setNotices`.
- **Old servers:** a server that predates D-ATIS (no `datis_icaos` on `subscription_updated`) is reported as "server does not support D-ATIS": `last_error` / `lastError` code `unsupported`, `datis_supported` / `datisSupported` false, and `subscribe_datis` raises or throws.
- **Error codes:** `ERROR_CODES` adds `forbidden` (no `datis` scope) and `unavailable` (D-ATIS off on the server).

## 0.17.0

- US `state` / `bbox` region grants and `polymarket_com` / `polymarket_us` platform grants.
