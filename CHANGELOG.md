# Changelog

The official client is the Python package `mobs-ws` on PyPI. The JavaScript package of the same name on npm is frozen at 0.18.1 and is no longer maintained.

## 0.20.0 (unreleased, Python; JS 0.18.2 has the merge fix only)

Works with any server 0.19.0 works with. CLI channels need a server with `mobs.cli.*` (v0.80.0+); `fields="trader"` needs the server's trader fields build (a server without it answers the handshake with HTTP 422).

- **`latest` never goes back in time (fix):** `merge_record` / `newer_than` (and JS `mergeRecord`) compare `obs_time` first. A record with an older `obs_time` no longer replaces a newer one, live or not (a late COR or a national revision of an earlier report, a snapshot, a replay, or a `GET /v1/metar/latest` backfill); `on_record` is not called for it (`on_frame` still sees the frame). A later `obs_time` always wins. For the same `obs_time` the old rules hold (a different `versions` wins, then a different body, then live over cached), except that when both records carry an integer `revision` (trader fields) the higher one wins.
- **CLI and kalshi channels:** `CHANNEL_PRODUCTS` adds `cli`; `CHANNEL_PLATFORMS` adds `kalshi`; `CLI_PLATFORMS` is `("kalshi", "polymarket-us")` and `channel_name("cli", "polymarket")` raises (there is no `mobs.cli.polymarket`). `KNOWN_PLATFORMS` adds `kalshi`, and a `mobs.metar.kalshi` channel echoed in `platforms` is not re-sent as a `platform` grant. `fetch_station(url, token, "cli", icao)` reads `GET /v1/cli/{icao}`.
- **`new_cli_arrived`:** kept per (icao, `climate_date`) in `cli_latest` (`merge_cli`: a full-day report beats a preliminary one, then the later `issuance_time`; an identical snapshot copy is ignored) and passed to `on_cli`. CLI frames do not advance `seq` (they are never replayed). `held_cli` mirrors `subscription_updated.cli_icaos`. `issuance_type` `corrected` means the values changed from the first final for that date; a same-value re-issue stays `final`.
- **`new_hfmetar_arrived`:** kept per icao in `hf_latest` (`merge_hf`, later `obs_time` wins) and passed to `on_hf`. Live only, no `seq`. `held_hf` mirrors `hfmetar_icaos`.
- **Trader fields (opt-in):** `MetarClient(fields="trader")` adds `fields=trader` to the handshake (and to the resume backfill URL), so records carry `revision`, `supersedes`, `change`, `cor`, `type_confirmed`, `temp_src`, `temp_c_x10`, `temp_f`, `max_6h_c`, `min_6h_c`, `max_24h_c` and `min_24h_c`. `set_fields("trader" | None)` changes it mid-session; `held_fields` mirrors the server's echo. `handshake_url` and `latest_url` take `fields=`; anything other than `"trader"` or `None` raises `ValueError`. A revision is not always a correction: only `change == "cor"` is a COR. Without `fields`, the client sends exactly what 0.19.0 sent.

## 0.19.0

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
