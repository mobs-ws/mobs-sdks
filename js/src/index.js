// Official client for MOBS /v1/ws/metar (protocol 4).
// Promoted from examples/ws_client.js and the WebSocket API page sample.
// No runtime dependencies: uses the global WebSocket (browser and Node 22+).
// The token comes only from the caller or the MOBS_TOKEN environment
// variable. It is never embedded.
// 0.20.0: Direct feeds (experimental) opt-in (early: true, onEarly, earlyLatest), run stops on a refused handshake
// (409 platform_not_selected, 401, 403), Retry-After on 429/503, obs_time-first merge, onRevision / older for reports
// older than latest, planState and lag from subscription_updated. Channels, CLI, HF and trader fields are Python only.
// 0.18.1: the optional `amended` field on DatisRecord (server v0.46.0+) and
// corrected record time notes.
// 0.18.0 (server v0.44.0+): per-station D-ATIS (`datis` option or
// subscribeDatis(); the key needs the `datis` scope), new_datis_arrived kept
// per (icao, type) newest issued_at then revision, onDatis, datis_fallback
// resync from GET /v1/datis/latest, and feed_notice (`notices`,
// onFeedNotice; opt out with `notices: false`).

export const DEFAULT_URL = "wss://mobs.ws/v1/ws/metar";
export const MAX_GRANTS = 10;
export const KNOWN_PLATFORMS = Object.freeze(["polymarket_com", "polymarket_us"]);
export const ERROR_CODES = Object.freeze([
  "invalid_airports",
  "bad_request",
  "unknown_action",
  "too_many_airports",
  "invalid_region",
  "unknown_platform",
  "too_many_grants",
  "forbidden",
  "unavailable",
  // 0.20.0 (Plans v2): plan and channel refusals the server can send on the socket.
  "unknown_channel",
  "not_in_plan",
  "airport_limit",
  "lag_unavailable",
  "platform_not_selected",
]);
export const DATIS_TYPES = Object.freeze(["combined", "arr", "dep"]);
export const DATIS_UNSUPPORTED = "server does not support D-ATIS";
export const PING_EVERY_MS = 20000;
export const PONG_TIMEOUT_MS = 15000;
export const BACKOFF_START_MS = 1000;
export const BACKOFF_CAP_MS = 30000;
export const QUIET_OPEN_MS = 10000;

export function resolveToken(token) {
  const env =
    typeof process !== "undefined" && process.env && process.env.MOBS_TOKEN
      ? process.env.MOBS_TOKEN
      : "";
  const value = token == null || token === "" ? env : token;
  if (!value) {
    throw new Error("pass a token or set MOBS_TOKEN");
  }
  return value;
}

export function shouldRetry(code) {
  return code !== 4403 && code !== 4409;
}

export function nextBackoff(delay, rand = Math.random) {
  const grown = Math.min(delay * 2, BACKOFF_CAP_MS);
  return grown * (0.5 + rand());
}

// ---- 0.20.0 merge rules, Direct feeds (experimental) book and refusal helpers --------------------------

export const FETCH_TIMEOUT_MS = 15000; // REST backfill and probe timeout
export const MAX_OLDER_PER_STATION = 12; // superseded reports kept per station (see MetarClient#older)
export const MAX_RETRY_AFTER_S = 300; // a server's Retry-After above this is clamped (seconds)
export const CLOSE_AUTH = 4403; // 401/403: the key is not accepted. Stop.
export const CLOSE_PLATFORM_NOT_SELECTED = 4409; // 409: the account has no platform yet. Stop.

function obsTime(record) {
  const value = record && record.obs_time;
  return typeof value === "string" && value ? value : null;
}

function revisionOf(record) {
  const value = record && record.revision;
  return Number.isInteger(value) ? value : null;
}

// A record without the client's private _live mark, with keys in a stable order: what counts as a change.
function stable(value) {
  if (Array.isArray(value)) return value.map(stable);
  if (value && typeof value === "object") {
    const out = {};
    for (const key of Object.keys(value).sort()) if (key !== "_live") out[key] = stable(value[key]);
    return out;
  }
  return value;
}

function sameRecord(a, b) {
  return JSON.stringify(stable(a)) === JSON.stringify(stable(b));
}

/**
 * Whether `incoming` replaces `held` (0.20.0). `obs_time` first: an older report never replaces a newer one,
 * live or not (a late COR or national revision of an earlier report, a snapshot, a replay, an HTTP backfill);
 * a later report always does. For the same `obs_time` a different `versions` is a new record (a lower
 * `revision` never replaces a higher one when both carry it). For the same `versions`: a copy with
 * `awc_confirmed: true` beats one without it (never the reverse), then the later frame wins, except that a
 * cached frame (snapshot, resume refetch) never replaces a live one from the same socket.
 */
export function newerThan(incoming, held) {
  const mine = obsTime(incoming);
  const theirs = obsTime(held);
  if (mine !== null && theirs !== null && mine !== theirs) return mine > theirs;
  if (incoming.versions !== held.versions) {
    const revIn = revisionOf(incoming);
    const revHeld = revisionOf(held);
    if (revIn !== null && revHeld !== null && revIn !== revHeld) return revIn > revHeld;
    return true;
  }
  const inConfirmed = incoming.awc_confirmed === true;
  const heldConfirmed = held.awc_confirmed === true;
  if (heldConfirmed && !inConfirmed) return false;
  if (inConfirmed && !heldConfirmed) return true;
  return Boolean(incoming._live) || !held._live;
}

export function mergeRecord(latest, record, live = false) {
  let item = Object.assign({}, record, {_live: live});
  const icao = item.icao;
  if (!icao) return latest;
  const held = latest[icao];
  if (!held || newerThan(item, held)) {
    if (held && !live && held.versions === item.versions) {
      // A cached copy of the same report: keep fields it lacks and the held ingest_age_s (a snapshot sends null).
      item = Object.assign({}, held, item);
      if (item.ingest_age_s == null && held.ingest_age_s != null) item.ingest_age_s = held.ingest_age_s;
    }
    latest[icao] = item;
  }
  return latest;
}

export function applyAwcConfirmed(latest, message) {
  const icao = message.icao;
  const versions = message.versions;
  if (!icao || versions == null) return latest;
  const held = latest[icao];
  if (!held || held.versions !== versions) return latest;
  held.awc_confirmed = true;
  held.awc_confirmed_at = message.awc_confirmed_at;
  return latest;
}

/** Seconds from a Retry-After header or retry_after_s body value; null when absent or unusable. */
export function parseRetryAfter(value) {
  if (value == null) return null;
  const text = String(value).trim();
  if (!/^\d+(\.\d+)?$/.test(text)) return null;
  return Math.min(Number(text), MAX_RETRY_AFTER_S);
}

/**
 * The wait (ms) before the next attempt: the jittered backoff `baseMs`, but never less than the server's
 * Retry-After after a 429 or 503 refusal, plus jitter (up to a quarter of it, at least 1 s).
 */
export function retryWait(baseMs, refusal, rand = Math.random) {
  if (refusal && (refusal.status === 429 || refusal.status === 503) && refusal.retry_after_s) {
    const wait = Number(refusal.retry_after_s) * 1000;
    return Math.max(baseMs, wait + rand() * Math.max(1000, 0.25 * wait));
  }
  return baseMs;
}

/** The close code this client makes up for a refused handshake (not a real WebSocket close code), or 1006. */
export function refusalCode(status) {
  if (status === 401 || status === 403) return CLOSE_AUTH;
  if (status === 409) return CLOSE_PLATFORM_NOT_SELECTED;
  return 1006;
}

/**
 * True when `official` is the report `earlyRec` was an early copy of: the same `obs_time`, or a later METAR
 * (a later SPECI does not retire an early METAR that AWC has not shown yet).
 */
export function officialCoversEarly(official, earlyRec) {
  const mine = obsTime(official);
  const theirs = obsTime(earlyRec);
  if (!mine || !theirs) return false;
  if (mine === theirs) return true;
  return mine > theirs && String(official.report_type || "METAR").toUpperCase() !== "SPECI";
}

/**
 * Keep the newest Direct feeds (experimental) print per icao. Returns true when `early` changed. An early print
 * never goes into `latest` and is never an official record. A print without `obs_time`, for an older
 * `obs_time` than the held one, with the held `early_versions`, or with the `early_versions` the held print
 * superseded, is ignored; otherwise the later frame wins (including one with `supersedes_early`).
 */
export function mergeEarly(early, record) {
  const icao = String((record && record.icao) || "").toUpperCase();
  if (!icao || !record.obs_time) return false;
  const held = early[icao];
  if (held) {
    if (record.early_versions === held.early_versions) return false;
    if (held.supersedes_early && record.early_versions === held.supersedes_early) return false;
    if (String(record.obs_time) < String(held.obs_time || "")) return false;
  }
  early[icao] = Object.assign({}, record);
  return true;
}

/** Remove the held early print the `official` record replaces. Returns true when one was removed. */
export function dropEarlyFor(early, official) {
  const icao = String((official && official.icao) || "").toUpperCase();
  const held = early[icao];
  if (!held || !officialCoversEarly(official, held)) return false;
  delete early[icao];
  return true;
}

/**
 * One D-ATIS bulletin (`data[]` of new_datis_arrived, and GET /v1/datis rows).
 * Records are the server's plain objects, passed through unchanged (unknown fields kept).
 * Record times end in `+00:00`; feed notice times and /v1/status `last_published_at` end in `Z`.
 * Measure latency as `arrived_at` minus `source_time`, never from `issued_at`.
 * @typedef {Object} DatisRecord
 * @property {string} icao
 * @property {"combined"|"arr"|"dep"} type
 * @property {string} letter
 * @property {string} issued_at      The broadcast's HHMMZ, "YYYY-MM-DDTHH:MM:00+00:00" (no milliseconds)
 * @property {string|null} datis_time SWIM DATISTime (ddhhmm) as sent; null from atis.info
 * @property {string} text
 * @property {string} arrived_at     "YYYY-MM-DDTHH:MM:SS.mmm+00:00"
 * @property {"swim"|"atis.info"} source
 * @property {string|null} source_time "YYYY-MM-DDTHH:MM:SS.mmm+00:00" (SWIM sender stamp or atis.info updatedAt), or null
 * @property {number} revision
 * @property {string} versions       e.g. "KLGA/combined/U/2026-11-19T11:51Z/0"
 * @property {boolean} [amended]     0.18.1 (server v0.46.0+): true when the letter changed under the same
 *                                   issued_at as the held bulletin for this icao/type (a real amendment,
 *                                   revision 0); absent otherwise, never false
 */

/**
 * One feed notice (`feed_notice.notices[]` and /v1/status `notices[]`).
 * @typedef {Object} FeedNotice
 * @property {string} id
 * @property {"metar"|"datis"} feed
 * @property {string|null} source
 * @property {string[]|null} icaos
 * @property {string} kind
 * @property {string} message
 * @property {string} starts_at    "YYYY-MM-DDTHH:MM:SS.mmmZ"
 * @property {string|null} ends_at "YYYY-MM-DDTHH:MM:SS.mmmZ", or null
 * @property {string} posted_at    "YYYY-MM-DDTHH:MM:SS.mmmZ"
 * @property {string} posted_by
 */

export function datisKey(record) {
  return String((record && record.icao) || "").toUpperCase() + "/" + String((record && record.type) || "");
}

/** Keep the newest bulletin per icao/type: later issued_at, then higher revision. True when it changed. */
export function mergeDatis(latest, record) {
  if (!record || !record.icao || !record.type) return false;
  const key = datisKey(record);
  const held = latest[key];
  if (held) {
    if (record.versions === held.versions) return false;
    const mine = String(record.issued_at || "");
    const theirs = String(held.issued_at || "");
    if (mine < theirs) return false;
    if (mine === theirs && Number(record.revision || 0) < Number(held.revision || 0)) return false;
  }
  latest[key] = Object.assign({}, record);
  return true;
}

export function handshakeUrl(base, airports, {snapshot = true, sinceSeq = null, bootId = null, datis = null, notices = true, early = false} = {}) {
  const url = new URL(base);
  url.searchParams.set("airports", airports.join(","));
  if (datis && datis.length) url.searchParams.set("datis", datis.join(","));
  if (!notices) url.searchParams.set("notices", "false");
  if (early) url.searchParams.set("early", "experimental");
  if (snapshot) url.searchParams.set("snapshot", "true");
  if (sinceSeq != null && bootId) {
    url.searchParams.set("since_seq", String(sinceSeq));
    url.searchParams.set("boot_id", bootId);
  }
  return url.toString();
}

export function latestUrl(wsUrl, airports, path = "/v1/metar/latest") {
  const url = new URL(wsUrl);
  url.protocol = url.protocol === "wss:" || url.protocol === "https:" ? "https:" : "http:";
  url.pathname = path;
  url.search = new URLSearchParams({airports: airports.join(",")}).toString();
  return url.toString();
}

export async function fetchLatest(wsUrl, token, airports) {
  try {
    const headers = token ? {Authorization: "Bearer " + token} : {};
    const response = await fetch(latestUrl(wsUrl, airports), {headers, signal: AbortSignal.timeout(FETCH_TIMEOUT_MS)});
    if (!response.ok) return [];
    const body = await response.json();
    return body.data || [];
  } catch {
    return [];
  }
}

export function datisLatestUrl(wsUrl, icaos) {
  return latestUrl(wsUrl, icaos, "/v1/datis/latest");
}

export async function fetchDatisLatest(wsUrl, token, icaos) {
  if (!icaos || !icaos.length) return [];
  try {
    const headers = token ? {Authorization: "Bearer " + token} : {};
    const response = await fetch(datisLatestUrl(wsUrl, icaos), {headers, signal: AbortSignal.timeout(FETCH_TIMEOUT_MS)});
    if (!response.ok) return [];
    const body = await response.json();
    return body.data || [];
  } catch {
    return [];
  }
}

function isBrowser() {
  return typeof window !== "undefined" && typeof window.document !== "undefined";
}

function openWebSocket(url, token) {
  if (!isBrowser() && token) {
    try {
      return new WebSocket(url, {headers: {Authorization: "Bearer " + token}});
    } catch {
      // Fall through to the query form used in browsers.
    }
  }
  const target = new URL(url);
  if (token && !target.searchParams.has("token")) {
    target.searchParams.set("token", token);
  }
  return new WebSocket(target.toString());
}

function outageKey(message) {
  return (message && (message.outage_id || message.icao)) || "";
}

export class MetarClient {
  constructor({
    airports,
    token,
    url = DEFAULT_URL,
    snapshot = true,
    resume = true,
    state = null,
    bbox = null,
    platform = null,
    onRecord = null,
    onFrame = null,
    datis = null,
    datisTypes = null,
    onDatis = null,
    notices = true,
    onFeedNotice = null,
    early = false,
    onEarly = null,
    onRevision = null,
  } = {}) {
    this.url = url;
    this.token = resolveToken(token);
    this.airports = (airports || []).map((name) => String(name).toUpperCase());
    this.snapshot = snapshot;
    this.resume = resume;
    this.onRecord = onRecord;
    this.onFrame = onFrame;
    this.latest = {};
    this.bootId = null;
    this.seq = null;
    this._delay = BACKOFF_START_MS;
    this._stopped = false;
    this._ws = null;
    this._sessionDone = null;
    this.lastUsage = null;
    this.lastLate = null;
    this.lastRecovered = null;
    this.lates = {};
    this.lastError = null;
    this.heldIcaos = this.airports.slice();
    this.states = [];
    this.bboxes = [];
    this.platforms = [];
    this._sessionOpen = false;
    this._grantResumePending = false;
    // 0.18.0: D-ATIS and feed notices.
    this.datis = (datis || []).map((name) => String(name).toUpperCase());
    this.datisTypes = datisTypes && datisTypes.length ? datisTypes.slice() : null;
    this.onDatis = onDatis;
    this.datisLatest = {};
    this.heldDatis = this.datis.slice();
    this.heldDatisTypes = [];
    this.datisSupported = null; // null until the first subscription_updated
    this.noticesEnabled = Boolean(notices);
    this.notices = [];
    this.onFeedNotice = onFeedNotice;
    this._datisTypesPending = false;
    // 0.20.0: Direct feeds (experimental), refusals, plan state, and reports older than latest.
    this.earlyEnabled = Boolean(early);
    this.earlyOn = false; // what the server last echoed on subscription_updated
    this.earlyLatest = {};
    this.onEarly = onEarly;
    this.lastEarlyError = null; // the last refused Direct feeds opt-in (also on lastError)
    this.lastRefusal = null; // {status, code, message, retry_after_s, body} of the last refused handshake
    this.lastCallbackError = null; // last error thrown by a callback while a frame was handled
    this.planState = null; // the server's plan_state from the last subscription_updated
    this.lag = null; // the server's per-channel Sandbox lag from the last subscription_updated
    // Reports older than latest (a report a later one superseded, a late COR of an earlier report, AWC's copy of an
    // earlier routine METAR after a SPECI): latest never goes back to them and onRecord is not called for them;
    // onRevision is, when one is new or changes. icao -> obs_time -> record, newest MAX_OLDER_PER_STATION kept.
    this.onRevision = onRevision;
    this.older = {};
    this.fetchLatest = fetchLatest;
    this.fetchDatisLatest = fetchDatisLatest;
    if (state) this.states.push(String(state).toUpperCase());
    if (bbox) this.bboxes.push(Object.assign({}, bbox));
    if (platform) this.platforms.push(String(platform).toLowerCase());
  }

  handshakeUrl() {
    const useResume = this.resume && !this.hasGrants();
    return handshakeUrl(this.url, this.airports, {
      snapshot: this.hasGrants() ? false : this.snapshot,
      sinceSeq: useResume ? this.seq : null,
      bootId: useResume ? this.bootId : null,
      datis: this.datis,
      notices: this.noticesEnabled,
      early: this.earlyEnabled,
    });
  }

  hasGrants() {
    return this.states.length > 0 || this.bboxes.length > 0 || this.platforms.length > 0;
  }

  handleFrame(message) {
    const kind = message && message.type;
    if (kind === "subscription_updated") {
      if (message.boot_id) this.bootId = message.boot_id;
      if (Array.isArray(message.icaos)) {
        this.heldIcaos = message.icaos.map((item) => String(item).toUpperCase());
      }
      this.earlyOn = message.early === "experimental";
      if (this.earlyOn) this.lastEarlyError = null;
      else this._clearEarly();
      this.planState = message.plan_state && typeof message.plan_state === "object" ? message.plan_state : null;
      this.lag = message.lag && typeof message.lag === "object" ? message.lag : null;
      this._noteDatis(message);
      if (this._sessionOpen) this._rememberGrantsFrom(message);
      else if (this.hasGrants()) this._grantResumePending = true;
      this._sessionOpen = true;
      // Do not take seq from subscription_updated: it is the server's
      // current seq, and would skip replay frames not yet received.
    } else if (kind === "error") {
      this.lastError = message;
      if (
        (message.code === "not_in_plan" || message.code === "unavailable") &&
        String(message.message || "").startsWith("Direct feeds (experimental)")
      ) {
        // The Direct feeds opt-in was refused (and dropped). Matched on the server's message prefix, which the
        // public docs do not promise: lastError always has the frame whatever the wording.
        this.lastEarlyError = message;
      } else if ((message.code === "forbidden" || message.code === "unavailable") && this.datisSupported !== true) {
        // A server that knows D-ATIS but refused it (no datis scope, or the product is off).
        this.datisSupported = null;
      }
    } else if (kind === "resume") {
      const metar = this.fetchLatest(this.url, this.token, this.heldIcaos.length ? this.heldIcaos : this.airports);
      const datis = message.datis_fallback && this.heldDatis.length
        ? this.fetchDatisLatest(this.url, this.token, this.heldDatis)
        : Promise.resolve([]);
      return Promise.all([metar, datis]).then(([rows, datisRows]) => {
        for (const rec of rows) this._ingestMetar(rec, false);
        this._applyDatis(datisRows);
        if (this.onFrame) this.onFrame(message);
      });
    } else if (kind === "new_datis_arrived") {
      this._applyDatis(message.data || []);
      if (message.cached !== true && message.seq != null) this._advanceSeq(message.seq);
    } else if (kind === "feed_notice") {
      this.notices = Array.isArray(message.notices) ? message.notices.slice() : [];
      if (this.onFeedNotice) this.onFeedNotice(this.notices);
    } else if (kind === "new_metar_arrived") {
      const replayed = message.replay === true;
      const live = message.cached === false; // a replayed frame is a live frame the client missed
      for (const rec of message.data || []) this._ingestMetar(rec, live);
      if ((live || replayed) && message.seq != null) this._advanceSeq(message.seq);
    } else if (kind === "early_metar_arrived") {
      const rec = message.early;
      const key = rec && typeof rec === "object" ? String(rec.icao || "").toUpperCase() : "";
      const official = key ? this.latest[key] : null;
      const superseded = key ? (this.older[key] || {})[String(rec.obs_time || "")] : null;
      if (!this.earlyEnabled) {
        // Not opted in (or just opted out and the server's echo is still in flight): ignore the print.
      } else if ((official && officialCoversEarly(official, rec)) || (superseded && officialCoversEarly(superseded, rec))) {
        // The official report is already held (as latest, or superseded by a later one): an early copy is stale.
      } else if (key && mergeEarly(this.earlyLatest, rec) && this.onEarly) {
        this.onEarly(this.earlyLatest[key]);
      }
      if (message.cached !== true && message.seq != null) this._advanceSeq(message.seq);
    } else if (kind === "awc_confirmed") {
      if (message.seq != null) this._advanceSeq(message.seq);
      const before = message.icao && this.latest[message.icao]
        ? Object.assign({}, this.latest[message.icao])
        : null;
      applyAwcConfirmed(this.latest, message);
      this._emit(message.icao, before);
      this._confirmOlder(message);
    } else if (kind === "station_late" || kind === "station_recovered" || kind === "usage") {
      if (message.seq != null) this._advanceSeq(message.seq);
      if (kind === "usage") this.lastUsage = message;
      else if (kind === "station_late") {
        this.lastLate = message;
        this.lates[outageKey(message)] = message;
      } else {
        this.lastRecovered = message;
        const key = outageKey(message);
        delete this.lates[key];
        if (this.lastLate && outageKey(this.lastLate) === key) this.lastLate = null;
      }
    }
    if (this.onFrame) this.onFrame(message);
  }

  _noteDatis(message) {
    const first = !this._sessionOpen;
    if (Array.isArray(message.datis_icaos)) {
      this.datisSupported = true;
      this.heldDatis = message.datis_icaos.map((item) => String(item).toUpperCase());
      if (Array.isArray(message.datis_types)) this.heldDatisTypes = message.datis_types.map(String);
      // datis_types are subscribe-only: send the wanted types once per socket.
      if (first && this.datisTypes) {
        const want = [...this.datisTypes].sort().join(",");
        const have = [...this.heldDatisTypes].sort().join(",");
        if (want !== have) this._datisTypesPending = true;
      }
    } else if (this.datisSupported === true) {
      this.heldDatis = [];
      this.heldDatisTypes = [];
    } else if (this.datis.length && first) {
      // Asked for D-ATIS and the first answer has no datis_icaos: the server predates v0.44.0.
      // A v0.44.0 server that refuses it follows with forbidden or unavailable, which resets this.
      this.datisSupported = false;
      this.lastError = {type: "error", code: "unsupported", message: DATIS_UNSUPPORTED};
    }
  }

  _applyDatis(rows) {
    for (const rec of rows || []) {
      if (mergeDatis(this.datisLatest, rec) && this.onDatis) this.onDatis(this.datisLatest[datisKey(rec)]);
    }
  }

  _requireDatis() {
    if (this.datisSupported === false) throw new Error(DATIS_UNSUPPORTED);
  }

  /** Add D-ATIS stations mid-session. Throws "server does not support D-ATIS" on an old server. */
  subscribeDatis(icaos, {types = null, snapshot = null} = {}) {
    this._requireDatis();
    const codes = icaos.map((item) => String(item).toUpperCase());
    for (const code of codes) if (!this.datis.includes(code)) this.datis.push(code);
    const fields = {datis: codes};
    if (types != null) {
      fields.datis_types = types.slice();
      this.datisTypes = types.slice();
    }
    if (snapshot != null) fields.snapshot = snapshot;
    const ws = this._ws;
    if (!ws || ws.readyState !== 1) return;
    ws.send(JSON.stringify(this.subscribeBody(null, fields)));
  }

  /** Drop D-ATIS stations mid-session; METAR stations are untouched. */
  unsubscribeDatis(icaos) {
    this._requireDatis();
    const codes = [...new Set(icaos.map((item) => String(item).toUpperCase()))].sort();
    this.datis = this.datis.filter((code) => !codes.includes(code));
    for (const key of Object.keys(this.datisLatest)) {
      if (codes.includes(key.split("/")[0])) delete this.datisLatest[key];
    }
    const ws = this._ws;
    if (!ws || ws.readyState !== 1) return;
    ws.send(JSON.stringify({action: "unsubscribe", datis: codes}));
  }

  /** Turn feed_notice frames on or off for this socket (and later reconnects). */
  setNotices(enabled) {
    this.noticesEnabled = Boolean(enabled);
    const ws = this._ws;
    if (ws && ws.readyState === 1) ws.send(JSON.stringify({action: "subscribe", notices: this.noticesEnabled}));
  }

  _advanceSeq(seq) {
    if (this.seq == null || seq > this.seq) this.seq = seq;
  }

  _emit(icao, before) {
    if (!icao || !this.onRecord) return;
    const held = this.latest[icao];
    if (held && held !== before && !(before && sameRecord(held, before))) this.onRecord(held);
  }

  _ingestMetar(rec, live) {
    const icao = rec && rec.icao;
    if (!icao) return;
    const before = this.latest[icao];
    mergeRecord(this.latest, rec, live);
    const now = this.latest[icao];
    if (before && now !== before && obsTime(before) !== obsTime(now)) this._keepOlder(icao, before);
    dropEarlyFor(this.earlyLatest, rec);
    this._emit(icao, before);
    const obs = obsTime(rec);
    const top = now ? obsTime(now) : null;
    if (obs !== null && top !== null && obs < top) this._mergeOlder(icao, rec, live);
  }

  _trimOlder(bucket) {
    const keys = Object.keys(bucket).sort();
    for (const stale of keys.slice(0, Math.max(0, keys.length - MAX_OLDER_PER_STATION))) delete bucket[stale];
  }

  _keepOlder(icao, record) {
    const obs = obsTime(record);
    if (obs === null) return;
    const bucket = this.older[icao] || (this.older[icao] = {});
    if (!(obs in bucket) || newerThan(record, bucket[obs])) bucket[obs] = record;
    this._trimOlder(bucket);
  }

  _mergeOlder(icao, rec, live) {
    const obs = obsTime(rec);
    if (obs === null) return;
    const bucket = this.older[icao] || (this.older[icao] = {});
    let item = Object.assign({}, rec, {_live: live});
    const held = bucket[obs];
    if (held && !newerThan(item, held)) return;
    if (held && !live && held.versions === item.versions) {
      item = Object.assign({}, held, item);
      if (item.ingest_age_s == null && held.ingest_age_s != null) item.ingest_age_s = held.ingest_age_s;
    }
    bucket[obs] = item;
    this._trimOlder(bucket);
    if (this.onRevision && (!held || !sameRecord(held, item))) this.onRevision(item);
  }

  _confirmOlder(message) {
    const bucket = message.icao ? this.older[message.icao] : null;
    if (!bucket) return;
    for (const held of Object.values(bucket)) {
      if (held.versions !== message.versions || held.awc_confirmed === true) continue;
      const before = Object.assign({}, held);
      applyAwcConfirmed({[message.icao]: held}, message);
      if (this.onRevision && !sameRecord(held, before)) this.onRevision(held);
    }
  }

  /**
   * Opt the socket in or out of Direct feeds (experimental), the early prints (Platform and Pro, and only while the
   * server has them on; a refusal arrives as an error frame on lastError / lastEarlyError). Kept for reconnects.
   */
  setEarly(enabled) {
    this.earlyEnabled = Boolean(enabled);
    if (!this.earlyEnabled) this._clearEarly();
    const ws = this._ws;
    if (ws && ws.readyState === 1) {
      ws.send(JSON.stringify({action: "subscribe", early: enabled ? "experimental" : null}));
    }
  }

  _clearEarly() {
    for (const key of Object.keys(this.earlyLatest)) delete this.earlyLatest[key];
  }

  requestUsage() {
    const ws = this._ws;
    if (ws && ws.readyState === 1) {
      ws.send(JSON.stringify({action: "usage"}));
    }
  }

  subscribeBody(icaos, fields = {}) {
    const body = {action: "subscribe"};
    if (icaos != null) body.icaos = icaos.map((item) => String(item).toUpperCase());
    if (fields.state != null) body.state = String(fields.state).toUpperCase();
    if (fields.bbox != null) body.bbox = Object.assign({}, fields.bbox);
    if (fields.platform != null) body.platform = String(fields.platform).toLowerCase();
    if (fields.since_seq != null && fields.boot_id) {
      body.since_seq = fields.since_seq;
      body.boot_id = fields.boot_id;
    }
    if (fields.snapshot != null) body.snapshot = Boolean(fields.snapshot);
    for (const [key, value] of Object.entries(fields)) {
      if (!["state", "bbox", "platform", "since_seq", "boot_id", "snapshot"].includes(key)) {
        body[key] = value;
      }
    }
    return body;
  }

  reconnectSubscribeBodies() {
    const states = this.states.slice();
    const bboxes = this.bboxes.slice();
    const platforms = this.platforms.slice();
    const first = this.subscribeBody(this.airports.length ? this.airports : null, {
      state: states.length ? states.shift() : null,
      bbox: bboxes.length ? bboxes.shift() : null,
      platform: platforms.length ? platforms.shift() : null,
      since_seq: this.resume ? this.seq : null,
      boot_id: this.resume ? this.bootId : null,
      snapshot: this.snapshot ? true : null,
    });
    const bodies = [first];
    while (states.length || bboxes.length || platforms.length) {
      bodies.push(this.subscribeBody(null, {
        state: states.length ? states.shift() : null,
        bbox: bboxes.length ? bboxes.shift() : null,
        platform: platforms.length ? platforms.shift() : null,
        snapshot: true,
      }));
    }
    return bodies;
  }

  _rememberGrantsFrom(message) {
    const regions = message.regions || [];
    const platforms = message.platforms || [];
    const states = [];
    const bboxes = [];
    for (const item of regions) {
      const raw = String(item);
      if (raw.toLowerCase().startsWith("state:")) states.push(raw.split(":").slice(1).join(":").toUpperCase());
      else if (raw.toLowerCase().startsWith("bbox:")) {
        const parts = raw.split(":").slice(1).join(":").split(",");
        if (parts.length === 4) {
          const nums = parts.map(Number);
          if (nums.every((n) => Number.isFinite(n))) {
            bboxes.push({south: nums[0], west: nums[1], north: nums[2], east: nums[3]});
          }
        }
      }
    }
    this.states = states;
    this.bboxes = bboxes;
    this.platforms = platforms.map((name) => String(name).toLowerCase());
  }

  _rememberOutgoingGrants(body) {
    if (body.state && !this.states.includes(body.state)) this.states.push(body.state);
    if (body.bbox) this.bboxes.push(Object.assign({}, body.bbox));
    if (body.platform && !this.platforms.includes(body.platform)) this.platforms.push(body.platform);
    if (Array.isArray(body.icaos)) {
      for (const item of body.icaos) {
        const code = String(item).toUpperCase();
        if (!this.airports.includes(code)) this.airports.push(code);
      }
    }
  }

  subscribe(icaos = [], fields = {}) {
    const ws = this._ws;
    if (!ws || ws.readyState !== 1) return;
    const body = this.subscribeBody(icaos, fields);
    this._rememberOutgoingGrants(body);
    ws.send(JSON.stringify(body));
  }

  unsubscribe(icaos = null, fields = {}) {
    const ws = this._ws;
    if (!ws || ws.readyState !== 1) return;
    const body = {action: "unsubscribe"};
    if (icaos != null) body.icaos = icaos.map((item) => String(item).toUpperCase());
    if (fields.state != null) body.state = String(fields.state).toUpperCase();
    if (fields.bbox != null) body.bbox = Object.assign({}, fields.bbox);
    if (fields.platform != null) body.platform = String(fields.platform).toLowerCase();
    for (const [key, value] of Object.entries(fields)) {
      if (!["state", "bbox", "platform"].includes(key)) body[key] = value;
    }
    ws.send(JSON.stringify(body));
  }

  _flushGrantResume() {
    const ws = this._ws;
    if (this._datisTypesPending && ws && ws.readyState === 1) {
      this._datisTypesPending = false;
      ws.send(JSON.stringify({action: "subscribe", datis: this.datis.slice(), datis_types: (this.datisTypes || []).slice()}));
    }
    if (!this._grantResumePending || !ws || ws.readyState !== 1) return;
    this._grantResumePending = false;
    for (const body of this.reconnectSubscribeBodies()) {
      ws.send(JSON.stringify(body));
    }
  }

  /**
   * After a connection that never opened: GET the handshake URL and read the refusal (status, error, message,
   * Retry-After). Returns the close code to stop on (4403 for 401/403, 4409 for 409) or null to retry. Sets
   * lastRefusal and lastError. Never throws. In a browser the request can be blocked by CORS; then it returns null
   * and the client retries as before.
   */
  async _probeRefusal() {
    let ctl = null;
    let timer = null;
    try {
      const target = new URL(this.handshakeUrl());
      target.protocol = target.protocol === "wss:" || target.protocol === "https:" ? "https:" : "http:";
      const headers = {};
      if (!isBrowser() && this.token) headers.Authorization = "Bearer " + this.token;
      else if (this.token) target.searchParams.set("token", this.token);
      ctl = new AbortController();
      this._probeCtl = ctl;
      timer = setTimeout(() => ctl.abort(), FETCH_TIMEOUT_MS);
      const response = await fetch(target.toString(), {headers, redirect: "manual", signal: ctl.signal});
      if (this._stopped) return null;
      const status = response.status;
      if (status < 400 || status === 426) {
        try { await response.body?.cancel(); } catch {}
        return null;
      }
      let body = {};
      try {
        const parsed = await response.json();
        if (parsed && typeof parsed === "object") body = parsed;
      } catch {
        // not JSON: keep the status only
      }
      let retry = parseRetryAfter(response.headers.get("retry-after"));
      if (retry == null) retry = parseRetryAfter(body.retry_after_s);
      this.lastRefusal = {
        status,
        code: typeof body.error === "string" ? body.error : null,
        message: typeof body.message === "string" ? body.message : null,
        retry_after_s: retry,
        body,
      };
      this.lastError = {
        type: "error",
        code: this.lastRefusal.code || "http_" + status,
        message: this.lastRefusal.message || "handshake refused",
        status,
      };
      if (body.account_url) this.lastError.account_url = body.account_url;
      const stop = refusalCode(status);
      // Stop only on the server's own JSON refusal. A proxy or bot-check page (HTML, or JSON with no error code)
      // that answers a plain GET differently from the upgrade is not a reason to give up: record it and retry.
      if (typeof body.error !== "string") return null;
      return stop === 1006 ? null : stop;
    } catch {
      return null;
    } finally {
      // The timeout and stop() cover the body read too.
      if (timer) clearTimeout(timer);
      if (ctl && this._probeCtl === ctl) this._probeCtl = null;
    }
  }

  stop() {
    this._stopped = true;
    if (this._stopTimer) this._stopTimer();
    if (this._probeCtl) this._probeCtl.abort();
    const ws = this._ws;
    if (ws && (ws.readyState === 0 || ws.readyState === 1)) {
      ws.close(1000, "client stop");
    }
  }

  _session() {
    return new Promise((resolve) => {
      if (this._stopped) {
        resolve(null);
        return;
      }
      let openedAt = null;
      let opened = false;
      let sawMessage = false;
      let pingTimer = null;
      let pongTimer = null;
      let settled = false;
      let chain = Promise.resolve();
      this.lastRefusal = null;
      const finish = (code) => {
        if (settled) return;
        settled = true;
        if (pingTimer) clearInterval(pingTimer);
        if (pongTimer) clearTimeout(pongTimer);
        this._ws = null;
        if (sawMessage || (openedAt != null && Date.now() - openedAt >= QUIET_OPEN_MS)) {
          this._delay = BACKOFF_START_MS;
        }
        if (!opened && !this._stopped) {
          // The WebSocket API hides the HTTP status of a refused handshake (it only reports 1006). Ask the same
          // URL with a plain GET: the server answers it with the same JSON refusal.
          this._probeRefusal().then((stop) => resolve(stop == null ? (code == null ? null : code) : stop));
          return;
        }
        // A socket that opened returns only after the frames it already received are applied, so they cannot land
        // after the next socket's data.
        chain.then(() => resolve(code == null ? null : code));
      };

      let ws;
      try {
        ws = openWebSocket(this.handshakeUrl(), this.token);
      } catch (err) {
        finish(1006);
        return;
      }
      this._ws = ws;
      // Records held from an earlier socket are no longer "live": this socket's snapshot or replay may update them
      // (a cached frame still never replaces a live one from this socket).
      for (const held of Object.values(this.latest)) held._live = false;
      for (const bucket of Object.values(this.older)) for (const held of Object.values(bucket)) held._live = false;
      this._sessionOpen = false;
      this._grantResumePending = false;
      this._datisTypesPending = false;

      ws.addEventListener("open", () => {
        opened = true;
        openedAt = Date.now();
        pingTimer = setInterval(() => {
          if (ws.readyState !== 1) return;
          ws.send(JSON.stringify({action: "ping"}));
          if (pongTimer) clearTimeout(pongTimer);
          pongTimer = setTimeout(() => {
            try { ws.close(1001, "pong timeout"); } catch {}
          }, PONG_TIMEOUT_MS);
        }, PING_EVERY_MS);
      });

      ws.addEventListener("message", (event) => {
        if (!sawMessage) {
          sawMessage = true;
          this._delay = BACKOFF_START_MS;
        }
        let message;
        try {
          message = JSON.parse(event.data);
        } catch {
          return;
        }
        if (message.type === "pong" && pongTimer) {
          clearTimeout(pongTimer);
          pongTimer = null;
        }
        // One frame at a time, in arrival order: a resume waits for its REST rows before the next frame is applied,
        // so the (older) rows cannot overwrite a live frame that arrived while they were in flight.
        chain = chain
          .then(() => (this._stopped ? null : this.handleFrame(message)))
          .catch((err) => {
            // A throwing callback must not stall the queue; keep the error where the caller can see it.
            this.lastCallbackError = err;
          })
          .then(() => this._flushGrantResume())
          .catch(() => {});
      });

      ws.addEventListener("close", (event) => {
        finish(event && event.code != null ? event.code : 1006);
      });

      ws.addEventListener("error", () => {
        // close follows; finish there so the code is accurate
      });
    });
  }

  async runForever() {
    this._stopped = false;
    while (!this._stopped) {
      const code = await this._session();
      if (this._stopped) return;
      if (!shouldRetry(code)) return;
      const wait = retryWait(this._delay * (0.5 + Math.random()), this.lastRefusal);
      this._delay = Math.min(this._delay * 2, BACKOFF_CAP_MS);
      await new Promise((resolve) => {
        const timer = setTimeout(resolve, wait);
        this._stopTimer = () => {
          clearTimeout(timer);
          resolve();
        };
      });
      this._stopTimer = null;
    }
  }
}

export { MetarClient as MetarExample };
