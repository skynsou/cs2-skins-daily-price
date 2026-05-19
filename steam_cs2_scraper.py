"""
Steam CS2 Skin Scraper
======================
Scrapes ALL CS2 skin listings from the Steam Community Market
and their full price history, saving to a unified Parquet + CSV dataset.

Usage:
    python steam_cs2_scraper.py [options]

Options:
    --output-dir    Output directory (default: ./cs2_data)
    --format        Output format: parquet, csv, both (default: parquet)
    --resume        Resume from last checkpoint (default: True)
    --max-items     Max items to scrape (default: unlimited)
    --delay         Delay between requests in seconds (default: 3.0)
    --workers       Parallel workers for listing fetch (default: 1)
    --no-history    Only fetch item list, skip price history
"""

import os
import sys
import time
import json
import logging
import argparse
import signal
import random
from pathlib import Path
from datetime import datetime
from typing import Optional
from urllib.parse import quote

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# ── optional fast serialization ──────────────────────────────────────────────
try:
    import pandas as pd
    HAS_PANDAS = True
except ImportError:
    HAS_PANDAS = False

try:
    import pyarrow as pa
    import pyarrow.parquet as pq
    HAS_PARQUET = True
except ImportError:
    HAS_PARQUET = False

# ── constants ─────────────────────────────────────────────────────────────────
APP_ID          = 730                        # CS2 / CS:GO
MARKET_SEARCH   = "https://steamcommunity.com/market/search/render/"
PRICE_HISTORY   = "https://steamcommunity.com/market/pricehistory/"
PAGE_SIZE       = 100                        # max items per search page
MAX_RETRIES     = 5
BASE_BACKOFF    = 10                         # seconds, doubles on each 429
CHECKPOINT_FILE = "checkpoint.json"
LOG_FORMAT      = "%(asctime)s  %(levelname)-8s  %(message)s"

# ── logging ───────────────────────────────────────────────────────────────────
logging.basicConfig(level=logging.INFO, format=LOG_FORMAT,
                    handlers=[logging.StreamHandler(sys.stdout)])
log = logging.getLogger("cs2_scraper")


# ─────────────────────────────────────────────────────────────────────────────
# HTTP session with retry logic
# ─────────────────────────────────────────────────────────────────────────────
def build_session(delay: float) -> requests.Session:
    """Persistent session with exponential-backoff retries."""
    session = requests.Session()
    retry = Retry(
        total=MAX_RETRIES,
        backoff_factor=2,
        status_forcelist=[500, 502, 503, 504],
        allowed_methods=["GET"],
    )
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    session.headers.update({
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/124.0.0.0 Safari/537.36"
        ),
        "Accept-Language": "en-US,en;q=0.9",
    })
    return session


def safe_get(session: requests.Session, url: str, params: dict,
             delay: float) -> Optional[dict]:
    """
    GET with:
    - polite delay before every request
    - jitter (±20 % of delay)
    - exponential backoff on 429 / connection errors
    Returns parsed JSON dict or None on permanent failure.
    """
    backoff = BASE_BACKOFF
    for attempt in range(1, MAX_RETRIES + 1):
        # polite pause with jitter
        sleep_time = delay * random.uniform(0.8, 1.2)
        time.sleep(sleep_time)

        try:
            resp = session.get(url, params=params, timeout=20)

            if resp.status_code == 200:
                return resp.json()

            elif resp.status_code == 429:
                log.warning(f"  429 rate-limit hit — waiting {backoff}s "
                            f"(attempt {attempt}/{MAX_RETRIES})")
                time.sleep(backoff)
                backoff = min(backoff * 2, 300)   # cap at 5 min

            elif resp.status_code == 403:
                log.warning("  403 Forbidden — Steam may require login for "
                            "price history. Skipping.")
                return None

            elif resp.status_code == 404:
                log.debug("  404 Not Found — item may have been delisted.")
                return None

            else:
                log.warning(f"  HTTP {resp.status_code} on attempt {attempt}")
                time.sleep(backoff)
                backoff = min(backoff * 2, 120)

        except requests.exceptions.ConnectionError as e:
            log.warning(f"  Connection error (attempt {attempt}): {e}")
            time.sleep(backoff)
            backoff = min(backoff * 2, 120)

        except requests.exceptions.Timeout:
            log.warning(f"  Timeout (attempt {attempt})")
            time.sleep(backoff)

        except json.JSONDecodeError:
            log.warning("  Bad JSON response — skipping item")
            return None

    log.error(f"  Gave up after {MAX_RETRIES} attempts: {url}")
    return None


# ─────────────────────────────────────────────────────────────────────────────
# Item listing
# ─────────────────────────────────────────────────────────────────────────────
def fetch_all_items(session: requests.Session, delay: float,
                    max_items: Optional[int] = None) -> list[dict]:
    """
    Page through the Steam Market search to get ALL CS2 items.
    Returns a list of dicts: {name, hash_name, sell_price, sell_listings}.
    """
    items = []
    start = 0
    total_reported = None

    log.info("📋  Fetching item listing from Steam Market…")

    while True:
        params = {
            "appid":       APP_ID,
            "norender":    1,
            "count":       PAGE_SIZE,
            "start":       start,
            "currency":    3,    # EUR
        }
        data = safe_get(session, MARKET_SEARCH, params, delay)

        if not data or not data.get("success"):
            log.error(f"  Listing page {start} failed — aborting listing fetch.")
            break

        results = data.get("results", [])
        if not results:
            break

        if total_reported is None:
            total_reported = data.get("total_count", "?")
            log.info(f"  Steam reports {total_reported} total CS2 listings")

        for r in results:
            items.append({
                "hash_name":     r.get("hash_name", ""),
                "name":          r.get("name", ""),
                "sell_listings": r.get("sell_listings", 0),
                "sell_price":    r.get("sell_price", 0) / 100,   # cents → €
            })

        start += PAGE_SIZE
        log.info(f"  Fetched {len(items)} / {total_reported} items…")

        if max_items and len(items) >= max_items:
            items = items[:max_items]
            break

        if len(results) < PAGE_SIZE:
            break

    log.info(f"✅  Item listing complete: {len(items)} items")
    return items


# ─────────────────────────────────────────────────────────────────────────────
# Price history
# ─────────────────────────────────────────────────────────────────────────────
def parse_price_history(raw: dict, hash_name: str) -> list[dict]:
    """
    Convert Steam's price history payload into a flat list of records.
    Each record: {hash_name, date, price_eur, volume}
    Steam timestamp format: "May 15 2021 01: +0"
    """
    records = []
    prices = raw.get("prices", [])

    for entry in prices:
        if len(entry) < 3:
            continue
        date_str, price, volume_str = entry[0], entry[1], entry[2]

        # Parse date — Steam format: "May 15 2021 01: +0"
        try:
            date_part = " ".join(date_str.split()[:3])   # "May 15 2021"
            dt = datetime.strptime(date_part, "%b %d %Y")
            date_iso = dt.strftime("%Y-%m-%d")
        except ValueError:
            date_iso = date_str   # keep raw on parse failure

        records.append({
            "hash_name": hash_name,
            "date":      date_iso,
            "price_eur": float(price),
            "volume":    int(volume_str),
        })

    return records


def fetch_price_history(session: requests.Session, hash_name: str,
                        delay: float) -> list[dict]:
    """Fetch and parse price history for a single item."""
    params = {
        "appid":            APP_ID,
        "market_hash_name": hash_name,
        "currency":         3,    # EUR
    }
    data = safe_get(session, PRICE_HISTORY, params, delay)
    if not data or not data.get("success"):
        return []
    return parse_price_history(data, hash_name)


# ─────────────────────────────────────────────────────────────────────────────
# Checkpoint helpers
# ─────────────────────────────────────────────────────────────────────────────
def load_checkpoint(output_dir: Path) -> set[str]:
    """Return set of hash_names already scraped."""
    path = output_dir / CHECKPOINT_FILE
    if path.exists():
        with open(path) as f:
            return set(json.load(f).get("done", []))
    return set()


def save_checkpoint(output_dir: Path, done: set[str]) -> None:
    path = output_dir / CHECKPOINT_FILE
    with open(path, "w") as f:
        json.dump({"done": list(done), "updated": datetime.utcnow().isoformat()}, f)


# ─────────────────────────────────────────────────────────────────────────────
# Output writers
# ─────────────────────────────────────────────────────────────────────────────
def append_records_csv(records: list[dict], path: Path) -> None:
    """Append a batch of price records to CSV (write header on first call)."""
    if not records:
        return
    write_header = not path.exists()
    with open(path, "a", encoding="utf-8") as f:
        if write_header:
            f.write("hash_name,date,price_eur,volume\n")
        for r in records:
            name_safe = r["hash_name"].replace('"', '""')
            f.write(f'"{name_safe}",{r["date"]},{r["price_eur"]},{r["volume"]}\n')


def append_items_csv(items: list[dict], path: Path) -> None:
    """Write the items catalogue to CSV."""
    with open(path, "w", encoding="utf-8") as f:
        f.write("hash_name,name,sell_listings,sell_price_eur\n")
        for item in items:
            hn  = item["hash_name"].replace('"', '""')
            nm  = item["name"].replace('"', '""')
            f.write(f'"{hn}","{nm}",{item["sell_listings"]},{item["sell_price"]}\n')


def convert_csv_to_parquet(csv_path: Path, parquet_path: Path) -> None:
    """Convert the final CSV to Parquet for fast columnar access."""
    if not HAS_PANDAS or not HAS_PARQUET:
        log.warning("pandas/pyarrow not installed — skipping Parquet conversion")
        return
    log.info(f"  Converting {csv_path.name} → Parquet…")
    df = pd.read_csv(csv_path, dtype={"hash_name": str, "date": str,
                                       "price_eur": float, "volume": int})
    df["date"] = pd.to_datetime(df["date"])
    df.to_parquet(parquet_path, index=False, compression="snappy",
                  engine="pyarrow")
    size_mb = parquet_path.stat().st_size / 1e6
    log.info(f"  Parquet saved: {parquet_path} ({size_mb:.1f} MB)")


# ─────────────────────────────────────────────────────────────────────────────
# Graceful shutdown
# ─────────────────────────────────────────────────────────────────────────────
_shutdown_requested = False

def _handle_signal(sig, frame):
    global _shutdown_requested
    log.warning("\n⚠️  Interrupt received — will finish current item then stop.")
    _shutdown_requested = True

signal.signal(signal.SIGINT,  _handle_signal)
signal.signal(signal.SIGTERM, _handle_signal)


# ─────────────────────────────────────────────────────────────────────────────
# Main orchestrator
# ─────────────────────────────────────────────────────────────────────────────
def run(args) -> None:
    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    session     = build_session(args.delay)
    items_csv   = output_dir / "items_catalogue.csv"
    history_csv = output_dir / "price_history.csv"
    parquet_out = output_dir / "price_history.parquet"
    items_parquet = output_dir / "items_catalogue.parquet"

    # ── 1. Fetch / load item list ─────────────────────────────────────────
    items_cache = output_dir / "items_cache.json"
    if items_cache.exists() and args.resume:
        log.info("📂  Loading cached item list…")
        with open(items_cache) as f:
            items = json.load(f)
        log.info(f"  Loaded {len(items)} items from cache")
    else:
        items = fetch_all_items(session, args.delay, args.max_items)
        with open(items_cache, "w") as f:
            json.dump(items, f)
        append_items_csv(items, items_csv)
        log.info(f"💾  Items catalogue saved → {items_csv}")

    if args.no_history:
        log.info("--no-history flag set — stopping after item list.")
        return

    # ── 2. Load checkpoint ────────────────────────────────────────────────
    done = load_checkpoint(output_dir) if args.resume else set()
    remaining = [i for i in items if i["hash_name"] not in done]
    log.info(f"📊  {len(done)} already done, {len(remaining)} remaining")

    # ── 3. Scrape price histories ─────────────────────────────────────────
    batch       = []
    BATCH_SIZE  = 50     # flush to disk every N items
    start_time  = time.time()
    scraped     = 0

    for idx, item in enumerate(remaining, 1):
        if _shutdown_requested:
            log.info("🛑  Graceful shutdown — saving progress…")
            break

        hash_name = item["hash_name"]
        log.info(f"[{idx:>5}/{len(remaining)}]  {hash_name[:70]}")

        records = fetch_price_history(session, hash_name, args.delay)

        if records:
            batch.extend(records)
            log.info(f"         ↳ {len(records)} price points")
        else:
            log.info(f"         ↳ no data / skipped")

        done.add(hash_name)
        scraped += 1

        # Flush batch to disk
        if len(batch) >= BATCH_SIZE * 10:   # ~500 records per flush
            append_records_csv(batch, history_csv)
            batch.clear()
            save_checkpoint(output_dir, done)

            elapsed  = time.time() - start_time
            rate     = scraped / elapsed * 3600   # items/hour
            eta_h    = (len(remaining) - idx) / rate if rate > 0 else 0
            log.info(f"  💾 Flushed | rate: {rate:.0f} items/hr | "
                     f"ETA: {eta_h:.1f}h")

    # Final flush
    if batch:
        append_records_csv(batch, history_csv)
    save_checkpoint(output_dir, done)

    # ── 4. Convert to Parquet ─────────────────────────────────────────────
    if args.format in ("parquet", "both") and history_csv.exists():
        convert_csv_to_parquet(history_csv, parquet_out)
    if args.format in ("parquet", "both") and items_csv.exists():
        convert_csv_to_parquet(items_csv, items_parquet)

    # ── 5. Summary ────────────────────────────────────────────────────────
    total_elapsed = time.time() - start_time
    log.info("\n" + "═" * 60)
    log.info("✅  SCRAPE COMPLETE")
    log.info(f"   Items scraped   : {scraped}")
    log.info(f"   Total done      : {len(done)}")
    log.info(f"   Time elapsed    : {total_elapsed/3600:.2f}h")
    log.info(f"   Output dir      : {output_dir.resolve()}")
    if history_csv.exists():
        mb = history_csv.stat().st_size / 1e6
        log.info(f"   price_history.csv: {mb:.1f} MB")
    if parquet_out.exists():
        mb = parquet_out.stat().st_size / 1e6
        log.info(f"   price_history.parquet: {mb:.1f} MB")
    log.info("═" * 60)


# ─────────────────────────────────────────────────────────────────────────────
# CLI
# ─────────────────────────────────────────────────────────────────────────────
def main():
    parser = argparse.ArgumentParser(
        description="Scrape ALL CS2 skin price histories from Steam Market",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--output-dir",  default="./cs2_data",
                        help="Directory for output files")
    parser.add_argument("--format",      default="parquet",
                        choices=["csv", "parquet", "both"],
                        help="Output file format")
    parser.add_argument("--resume",      action="store_true", default=True,
                        help="Resume from last checkpoint")
    parser.add_argument("--no-resume",   dest="resume", action="store_false",
                        help="Start fresh (ignore checkpoint)")
    parser.add_argument("--max-items",   type=int, default=None,
                        help="Limit number of items (for testing)")
    parser.add_argument("--delay",       type=float, default=3.0,
                        help="Base delay between requests (seconds)")
    parser.add_argument("--no-history",  action="store_true", default=False,
                        help="Only fetch item list, skip price history")
    parser.add_argument("--verbose",     action="store_true",
                        help="Enable DEBUG logging")
    args = parser.parse_args()

    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)

    log.info("╔══════════════════════════════════════════════╗")
    log.info("║     Steam CS2 Skin Scraper — v1.0            ║")
    log.info("╚══════════════════════════════════════════════╝")
    log.info(f"  Output dir  : {args.output_dir}")
    log.info(f"  Format      : {args.format}")
    log.info(f"  Delay       : {args.delay}s")
    log.info(f"  Resume      : {args.resume}")
    log.info(f"  Max items   : {args.max_items or 'unlimited'}")
    log.info("")

    run(args)


if __name__ == "__main__":
    main()
