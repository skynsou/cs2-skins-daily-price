"""
CS2 Data Analysis Helper
========================
Quick utilities to explore the scraped dataset.

Usage:
    python analyze.py --data-dir ./cs2_data
    python analyze.py --data-dir ./cs2_data --skin "AK-47 | Redline"
    python analyze.py --data-dir ./cs2_data --top 20
"""

import argparse
import sys
from pathlib import Path

try:
    import pandas as pd
    import numpy as np
except ImportError:
    print("❌  pandas and numpy are required: pip install pandas numpy")
    sys.exit(1)

try:
    import pyarrow.parquet as pq
    HAS_PARQUET = True
except ImportError:
    HAS_PARQUET = False


def load_data(data_dir: Path) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Load price history + catalogue. Prefers Parquet, falls back to CSV."""
    # Price history
    parquet_path = data_dir / "price_history.parquet"
    csv_path     = data_dir / "price_history.csv"

    if HAS_PARQUET and parquet_path.exists():
        print(f"📂  Loading from Parquet: {parquet_path}")
        history = pd.read_parquet(parquet_path)
    elif csv_path.exists():
        print(f"📂  Loading from CSV: {csv_path}")
        history = pd.read_csv(csv_path, parse_dates=["date"])
    else:
        raise FileNotFoundError(f"No price history found in {data_dir}")

    # Catalogue
    cat_parquet = data_dir / "items_catalogue.parquet"
    cat_csv     = data_dir / "items_catalogue.csv"
    if HAS_PARQUET and cat_parquet.exists():
        catalogue = pd.read_parquet(cat_parquet)
    elif cat_csv.exists():
        catalogue = pd.read_csv(cat_csv)
    else:
        catalogue = pd.DataFrame()

    print(f"   Rows: {len(history):,}  |  Unique items: {history['hash_name'].nunique():,}")
    return history, catalogue


def summary(history: pd.DataFrame, catalogue: pd.DataFrame) -> None:
    """Print global dataset summary."""
    print("\n" + "═"*55)
    print("  DATASET SUMMARY")
    print("═"*55)
    print(f"  Total price records : {len(history):>12,}")
    print(f"  Unique skins        : {history['hash_name'].nunique():>12,}")
    print(f"  Date range          : {history['date'].min().date()} → {history['date'].max().date()}")
    print(f"  Avg price (€)       : {history['price_eur'].mean():>12.3f}")
    print(f"  Median price (€)    : {history['price_eur'].median():>12.3f}")
    print(f"  Max price ever (€)  : {history['price_eur'].max():>12.3f}")
    print(f"  Total volume        : {history['volume'].sum():>12,}")

    if not catalogue.empty:
        print(f"\n  Catalogue items     : {len(catalogue):>12,}")
        print(f"  Live sell listings  : {catalogue['sell_listings'].sum():>12,}")


def top_items(history: pd.DataFrame, n: int = 20) -> None:
    """Show top N items by average price and by total volume."""
    print(f"\n{'═'*55}")
    print(f"  TOP {n} ITEMS BY AVERAGE PRICE (outliers excluded)")
    print("═"*55)

    # exclude extreme outliers per item (>3σ)
    clean = (
        history.groupby("hash_name")
        .apply(lambda df: df[df["price_eur"] < df["price_eur"].mean() + 3 * df["price_eur"].std()])
        .reset_index(drop=True)
    )

    avg = (
        clean.groupby("hash_name")["price_eur"]
        .agg(["mean", "median", "max", "count"])
        .rename(columns={"mean": "avg_eur", "median": "med_eur",
                         "max": "max_eur", "count": "n_days"})
        .sort_values("avg_eur", ascending=False)
        .head(n)
    )
    pd.set_option("display.max_colwidth", 55)
    pd.set_option("display.float_format", "{:.2f}".format)
    print(avg.to_string())

    print(f"\n{'═'*55}")
    print(f"  TOP {n} ITEMS BY TOTAL VOLUME")
    print("═"*55)
    vol = (
        history.groupby("hash_name")["volume"]
        .sum()
        .sort_values(ascending=False)
        .head(n)
        .rename("total_volume")
        .to_frame()
    )
    print(vol.to_string())


def skin_detail(history: pd.DataFrame, skin_name: str) -> None:
    """Print detailed stats for a single skin (fuzzy match)."""
    # fuzzy match
    mask = history["hash_name"].str.contains(skin_name, case=False, na=False)
    matches = history.loc[mask, "hash_name"].unique()

    if len(matches) == 0:
        print(f"❌  No item matching '{skin_name}' found.")
        return

    if len(matches) > 1:
        print(f"ℹ️   Multiple matches for '{skin_name}':")
        for m in matches[:10]:
            print(f"    {m}")
        print(f"  Using first match: {matches[0]}")

    name = matches[0]
    df   = history[history["hash_name"] == name].copy()
    df   = df.sort_values("date")

    # remove extreme outliers for stats
    q99 = df["price_eur"].quantile(0.99)
    clean = df[df["price_eur"] <= q99]

    print(f"\n{'═'*60}")
    print(f"  {name}")
    print("═"*60)
    print(f"  Date range  : {df['date'].min().date()} → {df['date'].max().date()}")
    print(f"  # data pts  : {len(df)}")
    print(f"  Avg price   : €{clean['price_eur'].mean():.3f}")
    print(f"  Median      : €{clean['price_eur'].median():.3f}")
    print(f"  Min price   : €{df['price_eur'].min():.3f}  ({df.loc[df['price_eur'].idxmin(), 'date'].date()})")
    print(f"  Max price   : €{df['price_eur'].max():.3f}  ({df.loc[df['price_eur'].idxmax(), 'date'].date()})")
    print(f"  Total vol   : {df['volume'].sum():,}")
    print(f"\n  Latest 10 entries:")
    print(df[["date", "price_eur", "volume"]].tail(10).to_string(index=False))


def export_skin(history: pd.DataFrame, skin_name: str, out_path: Path) -> None:
    """Export a single skin's history to CSV."""
    mask = history["hash_name"].str.contains(skin_name, case=False, na=False)
    df = history[mask].sort_values(["hash_name", "date"])
    df.to_csv(out_path, index=False)
    print(f"✅  Exported {len(df)} records → {out_path}")


# ─────────────────────────────────────────────────────────────────────────────
# CLI
# ─────────────────────────────────────────────────────────────────────────────
def main():
    parser = argparse.ArgumentParser(description="CS2 Skin Dataset Analyzer")
    parser.add_argument("--data-dir",  default="./cs2_data")
    parser.add_argument("--skin",      default=None,
                        help="Filter by skin name (fuzzy match)")
    parser.add_argument("--top",       type=int, default=None,
                        help="Show top N items by price / volume")
    parser.add_argument("--export",    default=None,
                        help="Export matching skin to CSV path")
    args = parser.parse_args()

    data_dir = Path(args.data_dir)
    history, catalogue = load_data(data_dir)

    summary(history, catalogue)

    if args.skin:
        skin_detail(history, args.skin)
        if args.export:
            export_skin(history, args.skin, Path(args.export))
    elif args.top:
        top_items(history, args.top)
    elif args.export:
        history.to_csv(args.export, index=False)
        print(f"✅  Full dataset exported → {args.export}")


if __name__ == "__main__":
    main()
