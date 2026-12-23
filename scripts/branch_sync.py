#!/usr/bin/env python3
"""
Helpers for workflows that publish data to PKScreener's ``actions-data-download``
branch.

Sub-commands
------------
window
    Exit 0 only while publishing is allowed: an NSE trading day between market
    open (09:15 IST) and ``--grace-minutes`` (default 10) after close (15:30 IST).
    Otherwise exit 1.

merge-ticks SRC DST
    Merge ticks.json SRC into the one already on the branch (DST). Instruments are
    unioned; for an instrument present in both, the entry with the newer
    ``last_updated`` wins. Nothing already in DST is ever dropped.

merge-pkl SRC DST [--intraday]
    Merge a pkl ({symbol: DataFrame}) SRC into the one already on the branch (DST)
    with duplicate rows removed. If DST does not exist SRC is copied as-is. If DST
    exists but cannot be merged the command fails so the caller skips the file
    instead of overwriting it.
"""
import argparse
import json
import os
import pickle
import shutil
import sys
from datetime import datetime, time, timedelta
from typing import Optional

try:
    from zoneinfo import ZoneInfo

    IST = ZoneInfo("Asia/Kolkata")
except Exception:  # pragma: no cover
    import pytz

    IST = pytz.timezone("Asia/Kolkata")

MARKET_OPEN = time(9, 15)
MARKET_CLOSE = time(15, 30)
DEFAULT_GRACE_MINUTES = 10


def _is_holiday() -> bool:
    """Best effort holiday check; weekends are handled separately."""
    try:
        from PKDevTools.classes.PKDateUtilities import PKDateUtilities

        is_holiday, _ = PKDateUtilities.isTodayHoliday()
        return bool(is_holiday)
    except Exception:
        return False


def in_publish_window(
    now: Optional[datetime] = None,
    grace_minutes: int = DEFAULT_GRACE_MINUTES,
    is_holiday: Optional[bool] = None,
) -> bool:
    """True on a trading day from market open until grace_minutes after close."""
    now = now or datetime.now(IST)
    if now.weekday() >= 5:
        return False
    if is_holiday is None:
        is_holiday = _is_holiday()
    if is_holiday:
        return False
    end = (datetime.combine(now.date(), MARKET_CLOSE) + timedelta(minutes=grace_minutes)).time()
    return MARKET_OPEN <= now.timetz().replace(tzinfo=None) <= end


def _parse_ts(value) -> datetime:
    try:
        ts = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return datetime.min.replace(tzinfo=None)
    return ts.replace(tzinfo=None) if ts.tzinfo is None else ts.astimezone(IST).replace(tzinfo=None)


def merge_ticks_dicts(existing: dict, incoming: dict) -> dict:
    """Union of both dicts; newer ``last_updated`` wins per instrument."""
    merged = {str(k): v for k, v in existing.items()}
    for key, row in incoming.items():
        key = str(key)
        old = merged.get(key)
        if old is None:
            merged[key] = row
            continue
        old_ts = _parse_ts(old.get("last_updated")) if isinstance(old, dict) else datetime.min
        new_ts = _parse_ts(row.get("last_updated")) if isinstance(row, dict) else datetime.min
        if new_ts >= old_ts:
            merged[key] = row
    return merged


def merge_ticks_files(src: str, dst: str) -> int:
    with open(src, "r", encoding="utf-8") as f:
        incoming = json.load(f)
    existing = {}
    if os.path.exists(dst) and os.path.getsize(dst) > 0:
        with open(dst, "r", encoding="utf-8") as f:
            existing = json.load(f)  # raises on corrupt: never overwrite blindly
    if not isinstance(incoming, dict) or not isinstance(existing, dict):
        raise ValueError("ticks.json must be a JSON object")
    merged = merge_ticks_dicts(existing, incoming)
    os.makedirs(os.path.dirname(os.path.abspath(dst)), exist_ok=True)
    tmp = dst + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(merged, f)
    os.replace(tmp, dst)
    return len(merged)


def merge_pkl_files(src: str, dst: str, intraday: bool) -> int:
    if not os.path.exists(dst) or os.path.getsize(dst) == 0:
        os.makedirs(os.path.dirname(os.path.abspath(dst)), exist_ok=True)
        shutil.copyfile(src, dst)
        return -1
    from pkbrokers.bot.dataSharingManager import DataSharingManager

    with open(dst, "rb") as f:
        remote = pickle.load(f)
    with open(src, "rb") as f:
        local = pickle.load(f)
    if not isinstance(remote, dict) or not isinstance(local, dict):
        raise ValueError("pkl payload is not a dict")
    mgr = DataSharingManager.__new__(DataSharingManager)  # avoid creating data dirs
    merged = DataSharingManager.merge_pkl_dicts(mgr, remote, local, intraday)
    if not merged:
        raise ValueError("merge produced no data")
    tmp = dst + ".tmp"
    with open(tmp, "wb") as f:
        pickle.dump(merged, f, protocol=pickle.HIGHEST_PROTOCOL)
    os.replace(tmp, dst)
    return len(merged)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="cmd", required=True)
    w = sub.add_parser("window")
    w.add_argument("--grace-minutes", type=int, default=DEFAULT_GRACE_MINUTES)
    t = sub.add_parser("merge-ticks")
    t.add_argument("src")
    t.add_argument("dst")
    p = sub.add_parser("merge-pkl")
    p.add_argument("src")
    p.add_argument("dst")
    p.add_argument("--intraday", action="store_true")
    args = parser.parse_args(argv)

    if args.cmd == "window":
        ok = in_publish_window(grace_minutes=args.grace_minutes)
        print(f"Publish window open: {ok} (IST now: {datetime.now(IST):%Y-%m-%d %H:%M %a})")
        return 0 if ok else 1
    try:
        if args.cmd == "merge-ticks":
            n = merge_ticks_files(args.src, args.dst)
        else:
            n = merge_pkl_files(args.src, args.dst, args.intraday)
        print(f"Merged {args.src} into {args.dst}: {n} entries")
        return 0
    except Exception as e:
        print(f"Merge failed for {args.dst}: {e}; leaving existing branch file untouched")
        return 2


if __name__ == "__main__":
    sys.exit(main())
