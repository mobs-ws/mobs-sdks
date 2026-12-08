# Changelog

The official client is the Python package `mobs-ws` on PyPI. The JavaScript package of the same name on npm is frozen at 0.18.1 and is no longer maintained.

## 0.20.0 (unreleased, Python only; the SDK release is on hold)

Needs a server with Plans v2 for the new behaviour; everything from 0.19.x keeps working. Not published to PyPI or npm: no `python-v0.20.0` tag exists, and `js/package.json` stays at 0.18.1.

- **Behavior change: `run_forever` now stops on a 409.** Up to 0.19.x it retried every handshake refusal, a 409 included. From 0.20.0 a 409 `platform_not_selected` (the account has no platform picked yet) ends `run_forever` with no retry: pick a platform for the account, then start the client again. Read `last_refusal` / `last_error`, or close code 4409, to tell this stop from a normal one. Code that relied on `run_forever` never returning should handle it.
- **Handshake refusals:** a 409 (`platform_not_selected`) stops `run_forever` (close code 4409 from `connect_failure_code`, `should_retry` is false) and sets `last_refusal` and `last_error`. 429 and 503 retry with the jittered backoff but never sooner than `Retry-After` (header, else the body's `retry_after_s`; clamped to 300 s, plus up to a quarter of it as jitter). Every refusal sets `last_refusal` and `last_error`, and `python -m mobs_ws` exits with the reason on 401, 403 and 409. New: `refusal_info`, `retry_wait`, `parse_retry_after`, `CLOSE_AUTH`, `CLOSE_PLATFORM_NOT_SELECTED`, `MAX_RETRY_AFTER_S`, `last_refusal`.
- **Platforms and products:** `kalshi` joins `KNOWN_PLATFORMS` and is appended to `CHANNEL_PLATFORMS`; `cli` is appended to `CHANNEL_PRODUCTS` (there is no `mobs.cli.polymarket`). `platform_slug()` and `platform_name()` map channel names and grant slugs. `ERROR_CODES` adds `lag_unavailable` and `platform_not_selected`.
- **Merge rule (`newer_than`):** for the same `icao` and `versions`, `awc_confirmed: true` beats an unconfirmed copy (never the reverse), then the later frame wins; a cached frame never replaces a live one from the same socket, and a replayed frame counts as live. Records held from an earlier socket are marked cached when a socket opens, so the new socket's snapshot or resume rows can update them, and `on_record` now fires again for a second frame with the same `versions` (the AWC copy). A cached row of the same report keeps fields it lacks.
- **Print classification:** `DatisRecord.print_class` and `DatisRecord.platforms_class` (read and written by `to_dict` only when present); `is_settlement_print(record, platform)` and `qualifier(record, platform)` read a record's `platforms_class` defensively (guidance only; the platform's own resolution is final).
- **Early book:** `MetarClient(early=True, on_early=...)`, `set_early()`, `early_latest`, `early_on`, `merge_early`, `drop_early_for`. Early prints never enter `latest`; an official record for the station at the same `obs_time` (or a later METAR) retires the early copy, and an early print for a report already held is ignored. `DatisRecord` stays hashable (`platforms_class` is excluded from the hash).
- **JS:** README deprecation note only (the frozen 0.18.1 client retries on every refusal, including 409).

## 0.19.0 (unreleased, Python only)

Needs server v0.79.0+ (the Free and Pro plans) for channels and the single-station paths. Everything from 0.18.x keeps working unchanged. This release is not published to npm; `js/package.json` stays at 0.18.1.

- **Channels:** `subscribe_channels` and `unsubscribe_channels` send `{"action": "subscribe"|"unsubscribe", "channels": [...]}` with names `mobs.{metar|hf|datis}.{icao|polymarket|polymarket-us}`. `channel_name` builds one. Held channels are restored on reconnect in the first subscribe (with `since_seq` / `boot_id`); `held_channels` mirrors the server's `subscription_updated.channels`. A platform the server echoes in `platforms` because of a metar platform channel is not re-sent as an old `platform` grant.
- **Plans:** Free takes `mobs.hf.{icao}` (US stations, 5 per account) on 1 connection; Pro takes every product and the platform channels. Kalshi is not a channel (`unknown_platform`).
- **REST:** `fetch_station` (`GET /v1/{metar|hf|datis}/{icao}`, the whole body; `data` is null when there is no report yet) and `fetch_platforms` (`GET /v1/platforms[/{name}]`, public). Non-200 answers raise `MobsHTTPError` with `status` and `code` (the body's `error`). `station_url` and `platforms_url` build the URLs.
- **Error codes:** `ERROR_CODES` adds `unknown_channel`, `not_in_plan` and `airport_limit`. `CHANNEL_PRODUCTS` and `CHANNEL_PLATFORMS` are exported.

## 0.18.1 (unreleased)

Works with any 0.18.0-compatible server; `amended` needs server v0.46.0+. Nothing else changes.

- **`amended` on D-ATIS records:** `DatisRecord.amended` (Python, `bool = False`, after `versions`) is read by `from_dict` (only a real `true` counts). The new `DatisRecord.to_dict()` gives back the server's shape and field order, with `amended` only when true. JS: the `DatisRecord` JSDoc typedef gains the optional `amended`. The server sends `amended: true` when the letter changed under the same `issued_at` as the held bulletin for that icao and type (a real amendment, `revision` 0), and leaves it out otherwise. Both clients already passed it through on `on_datis` / `onDatis` and in `datis_latest` / `datisLatest`.
- **Time notes fixed:** record times end in `+00:00`. `issued_at` is `YYYY-MM-DDTHH:MM:00+00:00` (the broadcast's HHMMZ, no milliseconds), and `arrived_at` / `source_time` are `YYYY-MM-DDTHH:MM:SS.mmm+00:00`. `datis_time` is SWIM's `DATISTime` (ddhhmm), null from atis.info. Feed notice times and `/v1/status` `last_published_at` end in `Z`. Measure latency as `arrived_at` minus `source_time`, never from `issued_at`.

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
