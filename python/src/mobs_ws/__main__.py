"""``mobs-ws``: stream MOBS frames as JSON lines. ``/v2/ws`` by default; ``--v1`` runs the legacy socket instead."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys

from mobs_ws.client import DEFAULT_URL, MetarClient, resolve_token
from mobs_ws.v2 import DEFAULT_V2_URL, MobsClient, MobsRefusedError, normalize_products, normalize_stations

LEGACY_HINT = ("This key uses the legacy WebSocket at /v1/ws/metar: run mobs-ws --v1 --airports <ICAO,...> "
               "(MetarClient in code).")
V2_ONLY_OPTIONS = ("--stations", "--products", "--rules", "--no-snapshot")


def _print(frame: dict) -> None:
    sys.stdout.write(json.dumps(frame, separators=(",", ":")) + "\n")
    sys.stdout.flush()


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="mobs-ws",
        description="MOBS official client: streams /v2/ws frames (events, snapshots, notices, errors) as JSON lines. "
                    "The key comes from MOBS_TOKEN.")
    parser.add_argument("--stations", default=None,  # None: not given (us); --v1 refuses it when given
                        help='"us", "all" or comma-separated ICAO codes (default: us)')
    parser.add_argument("--products", default=None,  # None: not given (metar); --v1 refuses it when given
                        help='"all" or comma-separated products: metar, hf, datis, cli, dsm, forecast, direct '
                             "(default: metar)")
    parser.add_argument("--rules", default=None,
                        help='a JSON list of {"stations": ..., "products": ...} rules (instead of --stations/--products)')
    parser.add_argument("--no-snapshot", action="store_true", help="skip the current records on subscribe")
    parser.add_argument("--url", default=None,
                        help=f"WebSocket URL (default: MOBS_V2_URL or {DEFAULT_V2_URL}; with --v1: MOBS_WS_URL or "
                             f"{DEFAULT_URL})")
    parser.add_argument("--token", default=None, help="API key (prefer the MOBS_TOKEN environment variable)")
    parser.add_argument("--v1", action="store_true",
                        help="use the legacy /v1/ws/metar socket (grandfathered Sandbox keys and existing integrations)")
    parser.add_argument("--airports", default=None,
                        help="--v1 only: comma-separated ICAO codes (default: KNYC,KLGA); /v2/ws uses --stations")
    return parser


def _run_v1(args: argparse.Namespace, token: str) -> None:
    given = [name for name, value in zip(V2_ONLY_OPTIONS, (args.stations, args.products, args.rules, args.no_snapshot))
             if value not in (None, False)]
    if given:  # never drop them silently and stream other stations
        sys.exit(f"mobs-ws: {', '.join(given)} {'is a /v2/ws option' if len(given) == 1 else 'are /v2/ws options'}: "
                 "the legacy socket takes mobs-ws --v1 --airports <ICAO,...>, or drop --v1 for /v2/ws")
    airports = [part.strip() for part in (args.airports or "KNYC,KLGA").split(",") if part.strip()]
    url = args.url or os.environ.get("MOBS_WS_URL", DEFAULT_URL)
    client = MetarClient(airports, token=token, url=url, on_record=_print)
    try:
        asyncio.run(client.run_forever())
    except KeyboardInterrupt:
        return
    if client.last_refusal and client.last_refusal["status"] in (401, 403, 409) and client.last_error:
        sys.exit(f"refused ({client.last_error['status']} {client.last_error['code']}): {client.last_error['message']}")


def _run_v2(args: argparse.Namespace, token: str) -> None:
    if args.airports is not None:  # a pre-0.23.0 command line: never switch sockets behind the user's back
        sys.exit("mobs-ws: --airports is for the legacy socket: add --v1 to keep /v1/ws/metar, or use --stations "
                 "for /v2/ws (the default from 0.23.0)")
    if args.url is None and not os.environ.get("MOBS_V2_URL") and os.environ.get("MOBS_WS_URL"):
        # MOBS_WS_URL names a legacy socket: never send its key to wss://mobs.ws/v2/ws instead
        sys.exit("mobs-ws: MOBS_WS_URL is for the legacy socket: add --v1 to keep /v1/ws/metar, or set MOBS_V2_URL "
                 "(or --url) for /v2/ws (the default from 0.23.0)")
    url = args.url or os.environ.get("MOBS_V2_URL", DEFAULT_V2_URL)
    snapshot = not args.no_snapshot
    try:
        if args.rules is not None:
            rules = json.loads(args.rules)
            subscription: dict = {"rules": rules}
        else:
            subscription = {"stations": normalize_stations("us" if args.stations is None else args.stations),
                            "products": normalize_products("metar" if args.products is None else args.products)}
        client = MobsClient(**subscription, token=token, url=url, snapshot=snapshot,
                            on_event=_print, on_snapshot=_print, on_snapshot_end=_print, on_notice=_print,
                            on_error=_print, on_subscribed=_print, on_unsubscribed=_print)
    except (ValueError, TypeError) as exc:
        sys.exit(f"mobs-ws: {exc}")

    def hello(frame: dict) -> None:
        sys.stderr.write(f"connected: plan {frame.get('plan')}, station scope {frame.get('station_scope')}, "
                         f"products {', '.join(frame.get('products') or [])}\n")

    client.on_hello = hello
    try:
        asyncio.run(client.run_forever())
    except KeyboardInterrupt:
        return
    except MobsRefusedError as exc:
        where = f"HTTP {exc.status}" if exc.status else f"close {exc.close_code}"
        message = f"refused ({where} {exc.code or ''}): {exc.message}".replace("  ", " ")
        if exc.is_legacy_key:
            if "--v1" not in exc.message:  # MobsClient's own Sandbox message already names --v1 and MetarClient
                message += "\n" + LEGACY_HINT
        elif exc.upgrade_url:
            message += f"\nPlans: {exc.upgrade_url}"
        sys.exit(message)


def main(argv: list[str] | None = None) -> None:
    args = _parser().parse_args(argv)
    try:
        token = resolve_token(args.token)
    except ValueError:
        sys.exit("set MOBS_TOKEN or pass --token; use the placeholder YOUR_API_KEY in examples only")
    if args.v1:
        _run_v1(args, token)
    else:
        _run_v2(args, token)


if __name__ == "__main__":
    main()
