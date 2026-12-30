"""Intraday candles. Builds the app's files from i60/i15.parquet (filled by pipeline/kite.py).
The Yahoo fetch below is kept for reference: Yahoo refuses GitHub's servers, so the workflow does not run it.

Yahoo Finance chart API (unofficial, free, no account):

  python pipeline/intraday.py fetch          # add new 1-hour and 15-minute candles to i60/i15.parquet
  python pipeline/intraday.py build OUT_DIR  # write OUT_DIR/i/60/<letter>.json and OUT_DIR/i/15/<letter>.json

Yahoo keeps about 730 days of 1-hour candles and 60 days of 15-minute candles. Each run asks for
the whole window the first time and the last month afterwards, so the stored 15-minute history
keeps growing past Yahoo's 60 days. Prices are raw (not split adjusted); splits are stored
separately and applied at build time.
"""
import sys, os, json, math, time, random, concurrent.futures as cf
import pandas as pd, requests

D = os.path.dirname(os.path.abspath(__file__))
TF = {'60': ('60m', '730d'), '15': ('15m', '60d')}
UA = {'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Safari/605.1.15'}
S = requests.Session(); S.headers.update(UA)


def universe():
    return [s['t'] for s in json.load(open(f'{D}/base.json'))['stocks']]


CODES = {}
CRUMB = {'v': None}
DEADLINE = time.time() + 20 * 60          # never let the intraday step hold up the daily update for long


def crumb():
    """Yahoo wants a cookie plus a matching 'crumb' from some networks; get one the way browsers do."""
    try:
        S.get('https://fc.yahoo.com', timeout=20, allow_redirects=True)
        r = S.get('https://query1.finance.yahoo.com/v1/test/getcrumb', timeout=20)
        if r.ok and r.text and '<' not in r.text:
            CRUMB['v'] = r.text.strip()
    except Exception as e:
        print('crumb failed', e, flush=True)
    print('crumb', 'ok' if CRUMB['v'] else 'none', flush=True)


def get(t, interval, rng):
    url = f'https://query1.finance.yahoo.com/v8/finance/chart/{t}.NS'
    for a in range(4):
        if time.time() > DEADLINE:
            CODES['deadline'] = CODES.get('deadline', 0) + 1; return None
        try:
            prm = dict(interval=interval, range=rng, events='splits', includePrePost='false')
            if CRUMB['v']:
                prm['crumb'] = CRUMB['v']
            r = S.get(url, params=prm, timeout=30)
            CODES[r.status_code] = CODES.get(r.status_code, 0) + 1
            if r.status_code == 429 or r.status_code >= 500:
                time.sleep(3 * (a + 1) + random.random() * 2); continue
            if r.status_code != 200:
                return None                     # 401/403/404: retrying won't help
            res = (r.json().get('chart') or {}).get('result') or []
            if not res:
                return None
            x = res[0]; ts = x.get('timestamp') or []
            q = ((x.get('indicators') or {}).get('quote') or [{}])[0]
            df = pd.DataFrame(dict(t=ts, o=q.get('open'), h=q.get('high'), l=q.get('low'), c=q.get('close'), v=q.get('volume')))
            df = df.dropna(subset=['o', 'h', 'l', 'c'])
            df['s'] = t
            spl = [(int(e['date']), float(e['numerator']) / float(e['denominator']))
                   for e in ((x.get('events') or {}).get('splits') or {}).values() if e.get('denominator')]
            return df, spl
        except Exception as e:
            CODES[type(e).__name__] = CODES.get(type(e).__name__, 0) + 1
            time.sleep(2 * (a + 1))
    return None


def fetch():
    uni = universe()
    crumb()
    probe = get('RELIANCE', '60m', '5d')
    print('probe', 'ok' if probe else 'failed', CODES, flush=True)
    if probe is None:
        CRUMB['v'] = None; CODES.clear()
        probe = get('RELIANCE', '60m', '5d')
        print('probe without crumb', 'ok' if probe else 'failed', CODES, flush=True)
        if probe is None:
            print('Yahoo is not answering from here; skipping intraday this run'); return
    splits = json.load(open(f'{D}/isplits.json')) if os.path.exists(f'{D}/isplits.json') else {}
    for k, (interval, full) in TF.items():
        p = f'{D}/i{k}.parquet'
        old = pd.read_parquet(p) if os.path.exists(p) else None
        have = set(old.s.unique()) if old is not None else set()
        jobs = [(t, '1mo' if t in have else full) for t in uni]
        out, bad = [], 0
        with cf.ThreadPoolExecutor(4) as ex:
            for n, ((t, _), res) in enumerate(zip(jobs, ex.map(lambda j: get(j[0], interval, j[1]), jobs))):
                if n % 100 == 99:
                    print(f'{interval}: {n + 1}/{len(jobs)} stocks, responses {CODES}', flush=True)
                if res is None:
                    bad += 1; continue
                df, spl = res
                out.append(df)
                for d, r in spl:
                    if [d, r] not in splits.setdefault(t, []):
                        splits[t].append([d, r])
        if not out:
            print(f'{interval}: no data fetched ({bad} failed)'); continue
        new = pd.concat(out, ignore_index=True)
        allx = pd.concat(([old] if old is not None else []) + [new], ignore_index=True)
        allx = allx.drop_duplicates(['s', 't'], keep='last').sort_values(['s', 't'])
        for c in 'ohlc':
            allx[c] = allx[c].astype('float32')
        allx['v'] = allx.v.fillna(0).astype('int64')
        allx.to_parquet(p, index=False, compression='zstd')
        print(f'{interval}: {len(new)} new rows from {len(out)} stocks ({bad} failed), {len(allx)} stored, '
              f'{pd.to_datetime(allx.t.min(), unit="s").date()} to {pd.to_datetime(allx.t.max(), unit="s").date()}')
    json.dump(splits, open(f'{D}/isplits.json', 'w'))


def rp(x):
    if x is None or (isinstance(x, float) and (math.isnan(x) or math.isinf(x))):
        return None
    return round(x, 2) if x < 100 else round(x, 1) if x < 10000 else round(x)


def sk(t):
    c = t[0].upper(); return c if c.isalnum() else '_'


def build(out):
    """One file per stock and candle size: OUT/i/60/RELIANCE.json, OUT/i/15/RELIANCE.json."""
    splits = json.load(open(f'{D}/isplits.json')) if os.path.exists(f'{D}/isplits.json') else {}
    meta = {}
    for k in TF:
        p = f'{D}/i{k}.parquet'
        if not os.path.exists(p):
            continue
        df = pd.read_parquet(p)
        os.makedirs(f'{out}/i/{k}', exist_ok=True)
        names = []
        for t, g in df.groupby('s'):
            g = g.sort_values('t').reset_index(drop=True)
            f = pd.Series(1.0, index=g.index)
            for d, r in splits.get(t, []):          # 2-for-1 split: earlier prices / 2, volume * 2
                f[g.t < d] /= r
            # an opening gap beyond -30% / +45% is an unadjusted split, bonus or demerger: back-adjust it
            o, c = g.o * f, g.c * f
            gap = (o / c.shift(1)).fillna(1.0)
            ev = gap.where((gap < 0.7) | (gap > 1.45), 1.0)
            f = f * ev[::-1].cumprod()[::-1].shift(-1).fillna(1.0)
            ts = g.t.to_numpy() // 60               # minutes since 1970 UTC
            json.dump(dict(
                m=[int(ts[0])] + [int(b - a) for a, b in zip(ts[:-1], ts[1:])],   # first minute, then gaps
                o=[rp(x) for x in g.o * f], h=[rp(x) for x in g.h * f], l=[rp(x) for x in g.l * f],
                c=[rp(x) for x in g.c * f], v=[int(x) for x in g.v / f]),
                open(f'{out}/i/{k}/{t}.json', 'w'), separators=(',', ':'))
            names.append(t)
        meta[k] = dict(stocks=names,
                       start=str(pd.to_datetime(df.t.min(), unit='s').date()),
                       end=str(pd.to_datetime(df.t.max(), unit='s').date()))
    if meta:
        json.dump(meta, open(f'{out}/i/meta.json', 'w'))
    print('intraday built', {k: (len(v['stocks']), v['start'], v['end']) for k, v in meta.items()})


if __name__ == '__main__':
    if sys.argv[1] == 'fetch':
        fetch()
    else:
        build(sys.argv[2])
