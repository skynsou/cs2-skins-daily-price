# Steam CS2 Skin Scraper

Scrape **all CS2 skins** listed on the Steam Community Market
and their **full price history**, into a single unified dataset.

---

## Setup

```bash
pip install -r requirements.txt
```

---

## Usage

### 1. Full scrape (everything)

```bash
python steam_cs2_scraper.py
```

This will:
1. Fetch all ~40 000–60 000 CS2 item names from Steam Market
2. For each item, fetch its full price history (from 2013 to today)
3. Append everything to `cs2_data/price_history.csv`
4. Convert to `cs2_data/price_history.parquet` at the end

**Expected runtime: 40–80 hours** (Steam rate-limits to ~1 req/3s)

---

### 2. Test on a small batch first

```bash
python steam_cs2_scraper.py --max-items 50 --output-dir ./test_run
```

---

### 3. Resume after interruption

The scraper saves a checkpoint after every 50 items.
Just re-run the same command — it will skip already-done items:

```bash
python steam_cs2_scraper.py --resume
```

To start fresh:
```bash
python steam_cs2_scraper.py --no-resume
```

---

### 4. Only fetch the item list (no history)

```bash
python steam_cs2_scraper.py --no-history
```

---

### 5. Output format

| Flag                | Result                                    |
|---------------------|-------------------------------------------|
| `--format parquet`  | Parquet only (default, fastest to query)  |
| `--format csv`      | CSV only                                  |
| `--format both`     | Both formats                              |

---

## Output Files

```
cs2_data/
├── items_catalogue.csv        # All CS2 items with name, listings, current price
├── items_catalogue.parquet    #   └─ Parquet version
├── price_history.csv          # Full price history: hash_name, date, price_eur, volume
├── price_history.parquet      #   └─ Parquet version (~500 MB–2 GB)
├── items_cache.json           # Cached item list (avoids re-fetching)
└── checkpoint.json            # Progress tracking for resume
```

### Schema: `price_history`

| Column      | Type    | Description                  |
|-------------|---------|------------------------------|
| `hash_name` | string  | Unique Steam item identifier  |
| `date`      | date    | YYYY-MM-DD                   |
| `price_eur` | float   | Median sale price that day (€)|
| `volume`    | int     | Number of sales that day      |

### Schema: `items_catalogue`

| Column           | Type   | Description                        |
|------------------|--------|------------------------------------|
| `hash_name`      | string | Unique Steam item identifier        |
| `name`           | string | Human-readable display name         |
| `sell_listings`  | int    | Current number of active listings   |
| `sell_price_eur` | float  | Current lowest asking price (€)     |

---

## Analyzing the Data

```bash
# Dataset summary
python analyze.py --data-dir ./cs2_data

# Top 20 most expensive skins
python analyze.py --data-dir ./cs2_data --top 20

# Detail on one skin
python analyze.py --data-dir ./cs2_data --skin "AK-47 | Redline"

# Export one skin's history to CSV
python analyze.py --data-dir ./cs2_data --skin "AWP | Dragon Lore" --export dragon_lore.csv
```

### In Python / Jupyter

```python
import pandas as pd

# Load
hist = pd.read_parquet("cs2_data/price_history.parquet")
cat  = pd.read_parquet("cs2_data/items_catalogue.parquet")

# Filter one skin
ak = hist[hist["hash_name"] == "AK-47 | Redline (Field-Tested)"]
ak.sort_values("date").plot(x="date", y="price_eur")

# Most liquid skins (highest total volume)
hist.groupby("hash_name")["volume"].sum().sort_values(ascending=False).head(20)

# Price distribution across all skins (latest price per skin)
latest = hist.sort_values("date").groupby("hash_name").last()["price_eur"]
latest.describe()

# Merge with catalogue
full = hist.merge(cat, on="hash_name", how="left")
```

---

## Important Notes

### Steam Rate Limits
Steam does not publish official limits, but in practice:
- **~1 request every 3 seconds** is safe for extended runs
- Going faster triggers **429 errors** and temporary IP bans
- The scraper automatically backs off exponentially on 429s

### Price History Availability
- Steam **requires a logged-in session** to access price history
  for some items. If you see many 403 errors, you may need to:
  1. Log into Steam in your browser
  2. Export your session cookie
  3. Add it to the session headers in `build_session()`

  ```python
  session.cookies.set("steamLoginSecure", "YOUR_COOKIE_VALUE",
                      domain="steamcommunity.com")
  ```

### Data Quality
- Prices with very low volume (1–2 sales) can be noisy
- Some dates show extreme outliers (likely wash trades or errors)
- Use `price_eur.quantile(0.99)` per item to filter spikes

---

## Architecture

```
steam_cs2_scraper.py
│
├── fetch_all_items()       Pages through /market/search/render/
│                           to get the full item catalogue
│
├── fetch_price_history()   Fetches /market/pricehistory/ per item
│
├── safe_get()              HTTP layer: retry, backoff, jitter
│
├── append_records_csv()    Streaming CSV append (memory-efficient)
│
├── save_checkpoint()       JSON checkpoint after every batch
│
└── convert_csv_to_parquet() Final conversion to columnar format
```

---

## License
MIT — use freely, respect Steam's Terms of Service.
Scraping for personal research/analysis is generally tolerated;
commercial redistribution of the raw data is not.
