"""1-hour and 15-minute candles from Zerodha Kite Connect (official, paid Kite Connect app).

  KITE_API_KEY=... KITE_API_SECRET=... python pipeline/kite.py REQUEST_TOKEN

A request token comes from logging in at https://kite.zerodha.com/connect/login?v=3&api_key=KEY;
Kite sends you back to the app's redirect page with ?request_token=... in the address. It works
once and only for a few minutes. Access tokens expire every morning, so each run needs a fresh
login. Missing days are filled on the next run, so logging in every few days is enough.

Writes pipeline/i60.parquet and pipeline/i15.parquet (columns t, o, h, l, c, v, s; t is Unix
seconds), the same files pipeline/intraday.py build turns into the app's intraday shards.
"""
import sys, os, io, json, time, hashlib, datetime as dt
import pandas as pd, requests

D = os.path.dirname(os.path.abspath(__file__))
API = 'https://api.kite.trade'
# interval: (Kite name, days per request (Kite's caps are 400 and 200), first date to fetch)
TF = {'60': ('60minute', 380, dt.date(2019, 1, 1)), '15': ('15minute', 190, None)}
FIFTEEN_YEARS_BACK = 2          # 15-minute history: this many years before today on the first run
IST = dt.timezone(dt.timedelta(hours=5, minutes=30))


def session(key, secret, request_token):
    chk = hashlib.sha256((key + request_token + secret).encode()).hexdigest()
    r = requests.post(f'{API}/session/token', data=dict(api_key=key, request_token=request_token, checksum=chk),
                      headers={'X-Kite-Version': '3'}, timeout=30)
    if not r.ok:
        sys.exit(f'Kite login failed ({r.status_code}): {r.text[:300]}. Log in again and use the new request token within a few minutes.')
    tok = r.json()['data']['access_token']
    print(f'::add-mask::{tok}')
    return tok


class Kite:
    def __init__(self, key, tok):
        self.s = requests.Session()
        self.s.headers.update({'X-Kite-Version': '3', 'Authorization': f'token {key}:{tok}'})
        self.last = 0.0

    def get(self, path, **params):
        for a in range(5):
            wait = 0.36 - (time.time() - self.last)          # Kite allows 3 historical requests a second
            if wait > 0:
                time.sleep(wait)
            self.last = time.time()
            r = self.s.get(API + path, params=params, timeout=60)
            if r.status_code == 429 or r.status_code >= 500:
                time.sleep(2 * (a + 1)); continue
            return r
        return r


def candles(k, token, interval, start, end, step):
    out, a = [], start
    while a <= end:
        b = min(end, a + dt.timedelta(days=step))
        r = k.get(f'/instruments/historical/{token}/{interval}', **{'from': f'{a} 09:00:00', 'to': f'{b} 15:45:00'})
        if r.status_code == 403:
            sys.exit(f'Kite refused the request (403): {r.text[:200]}. Is historical data enabled on your Kite Connect app?')
        if r.ok:
            out += r.json().get('data', {}).get('candles', [])
        a = b + dt.timedelta(days=1)
    return out


def main():
    key, secret = os.environ['KITE_API_KEY'].strip(), os.environ['KITE_API_SECRET'].strip()
    k = Kite(key, session(key, secret, sys.argv[1].strip()))
    ins = pd.read_csv(io.StringIO(k.get('/instruments/NSE').text))
    ins = ins[(ins.segment == 'NSE') & (ins.instrument_type == 'EQ')].drop_duplicates('tradingsymbol')
    tokmap = dict(zip(ins.tradingsymbol, ins.instrument_token))
    uni = [s['t'] for s in json.load(open(f'{D}/base.json'))['stocks']]
    missing = [t for t in uni if t not in tokmap]
    if missing:
        print('not on Kite:', ' '.join(missing))
    today = dt.datetime.now(IST).date()
    for tf, (interval, step, first) in TF.items():
        p = f'{D}/i{tf}.parquet'
        old = pd.read_parquet(p) if os.path.exists(p) else None
        last = old.groupby('s').t.max() if old is not None else pd.Series(dtype='int64')
        first = first or today.replace(year=today.year - FIFTEEN_YEARS_BACK)
        rows, n = [], 0
        for t in uni:
            if t not in tokmap:
                continue
            start = (pd.to_datetime(last[t], unit='s', utc=True).tz_convert(IST).date() if t in last.index else first)
            cs = candles(k, tokmap[t], interval, start, today, step)
            if cs:
                df = pd.DataFrame(cs).iloc[:, :6]
                df.columns = ['d', 'o', 'h', 'l', 'c', 'v']
                df['t'] = pd.to_datetime(df.d, utc=True).astype('int64') // 10**9
                df['s'] = t
                rows.append(df.drop(columns='d'))
            n += 1
            if n % 50 == 0:
                print(f'{interval}: {n} stocks done', flush=True)
        if not rows:
            print(f'{interval}: nothing new'); continue
        new = pd.concat(rows, ignore_index=True)
        allx = pd.concat(([old] if old is not None else []) + [new], ignore_index=True)
        allx = allx.drop_duplicates(['s', 't'], keep='last').sort_values(['s', 't'])
        for c in 'ohlc':
            allx[c] = allx[c].astype('float32')
        allx['v'] = allx.v.fillna(0).astype('int64')
        allx[['t', 'o', 'h', 'l', 'c', 'v', 's']].to_parquet(p, index=False, compression='zstd')
        rng = pd.to_datetime(allx.t, unit='s')
        print(f'{interval}: {len(new)} candles fetched, {len(allx)} stored, {rng.min().date()} to {rng.max().date()}')


if __name__ == '__main__':
    main()
