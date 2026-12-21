# Nifty 500 analyst

A phone-first web app for swing trading India's Nifty 500 stocks: market overview, screener,
six swing setups with entry, stop and target levels, and a portfolio backtester.

Live site: https://mohanakumaran432-lgtm.github.io/nifty-analyst/

## Data

- History to 18 Dec 2026: Yahoo Finance daily prices (adjusted), stored in `pipeline/seed/yahoo.parquet`.
- Every trading day after that: NSE's official daily bhavcopy from nsearchives.nseindia.com.
- Names, sectors and fundamentals: `pipeline/base.json` (a snapshot, not updated daily).

## How it updates

`.github/workflows/update.yml` runs every weekday at 19:47 IST (and on demand from the Actions tab):

1. Restores the stored NSE prices from the `data` release (or the seed files on the first run).
2. `pipeline/fetch.py` downloads any new NSE sessions and saves them back to the release.
3. `pipeline/build.py site` builds `data.json`, chart files (`h/`) and daily bars (`b/`).
4. The `site/` folder is deployed to GitHub Pages.

Splits and bonus issues are adjusted from opening gaps; demergers and other large unexplained
gaps (over 30% down or 45% up at the open) are back-adjusted too.

For research only. Nothing here is investment advice.
