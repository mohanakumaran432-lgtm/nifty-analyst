"""Intraday candles from Yahoo Finance's chart API (unofficial, free, no account).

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


def get(t, interval, rng):
    url = f'https://query1.finance.yahoo.com/v8/finance/chart/{t}.NS'
    for a in range(5):
        try:
            r = S.get(url, params=dict(interval=interval, range=rng, events='splits', includePrePost='false'), timeout=30)
            if r.status_code == 404:
                return None
            if r.status_code == 429 or r.status_code >= 500:
                time.sleep(3 * (a + 1) + random.random() * 2); continue
            r.raise_for_status()
            res = (r.json().get('chart') or {}).get('result') or []
            if not res:
                return None
            x = res[0]; ts = x.get('timestamp') or []
            q = (x.get('indicators') or {}).get('quote') or [{}]
            q = q[0]
            df = pd.DataFrame(dict(t=ts, o=q.get('open'), h=q.get('high'), l=q.get('low'), c=q.get('close'), v=q.get('volume')))
            df = df.dropna(subset=['o', 'h', 'l', 'c'])
            df['s'] = t
            spl = [(int(e['date']), float(e['numerator']) / float(e['denominator']))
                   for e in ((x.get('events') or {}).get('splits') or {}).values() if e.get('denominator')]
            return df, spl
        except Exception:
            time.sleep(2 * (a + 1))
    return None


def fetch():
    uni = universe()
    splits = json.load(open(f'{D}/isplits.json')) if os.path.exists(f'{D}/isplits.json') else {}
    for k, (interval, full) in TF.items():
        p = f'{D}/i{k}.parquet'
        old = pd.read_parquet(p) if os.path.exists(p) else None
        have = set(old.s.unique()) if old is not None else set()
        jobs = [(t, '1mo' if t in have else full) for t in uni]
        out, bad = [], 0
        with cf.ThreadPoolExecutor(4) as ex:
            for (t, _), res in zip(jobs, ex.map(lambda j: get(j[0], interval, j[1]), jobs)):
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
    splits = json.load(open(f'{D}/isplits.json')) if os.path.exists(f'{D}/isplits.json') else {}
    meta = {}
    for k in TF:
        p = f'{D}/i{k}.parquet'
        if not os.path.exists(p):
            continue
        df = pd.read_parquet(p)
        os.makedirs(f'{out}/i/{k}', exist_ok=True)
        sh = {}
        for t, g in df.groupby('s'):
            g = g.sort_values('t')
            f = pd.Series(1.0, index=g.index)
            for d, r in splits.get(t, []):          # 2-for-1 split: earlier prices / 2, volume * 2
                f[g.t < d] /= r
            ts = g.t.to_numpy() // 60               # minutes since 1970 UTC
            sh.setdefault(sk(t), {})[t] = dict(
                m=[int(ts[0])] + [int(b - a) for a, b in zip(ts[:-1], ts[1:])],   # first minute, then gaps
                o=[rp(x) for x in g.o * f], h=[rp(x) for x in g.h * f], l=[rp(x) for x in g.l * f],
                c=[rp(x) for x in g.c * f], v=[int(x) for x in g.v / f])
        for s, d in sh.items():
            json.dump(d, open(f'{out}/i/{k}/{s}.json', 'w'), separators=(',', ':'))
        meta[k] = dict(shards=sorted(sh), stocks=int(df.s.nunique()),
                       start=str(pd.to_datetime(df.t.min(), unit='s').date()),
                       end=str(pd.to_datetime(df.t.max(), unit='s').date()))
    json.dump(meta, open(f'{out}/i/meta.json', 'w') if meta else open(os.devnull, 'w'))
    print('intraday built', meta)


if __name__ == '__main__':
    if sys.argv[1] == 'fetch':
        fetch()
    else:
        build(sys.argv[2])
