"""Independent check of Strategy A — Trend-Filtered Pullback.
Recomputes indicators, the market filter, every signal, entry, exit and the portfolio in pandas, straight
from the published daily bars, and compares the result with the app's own run (tests/strategy_a.mjs out.json).
Indicators here use the textbook seeds (Wilder RSI/ATR seeded with a simple average, EMA seeded with an SMA);
the app seeds them from the first value, so small differences early in a stock's history are expected.
Usage: python tests/strategy_a_ref.py SITE_DIR APP_DUMP.json [pipeline_dir]"""
import sys, os, json, math
import numpy as np, pandas as pd
SITE, DUMP = sys.argv[1], sys.argv[2]
PIPE = sys.argv[3] if len(sys.argv) > 3 else os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'pipeline')
data = json.load(open(f'{SITE}/data.json')); app = json.load(open(DUMP))
dates = pd.to_datetime(data['meta']['dates']); ND = len(dates)
COST = 0.2
fails = []
def check(name, cond, info=''):
    print(('PASS ' if cond else 'FAIL ') + name + ('' if cond else f'  {info}')); cond or fails.append(name)

# ---------- indicators (textbook definitions) ----------
def sma(x, n): return x.rolling(n).mean()
def ema(x, n):
    out = pd.Series(np.nan, index=x.index); v = x.values
    if len(v) < n: return out
    e = v[:n].mean(); out.iloc[n-1] = e; k = 2/(n+1)
    for i in range(n, len(v)): e = v[i]*k + e*(1-k); out.iloc[i] = e
    return out
def wilder(x, n):
    out = np.full(len(x), np.nan); v = x.values
    if len(v) <= n: return pd.Series(out, index=x.index)
    a = np.nanmean(v[1:n+1]); out[n] = a
    for i in range(n+1, len(v)): a = (a*(n-1) + v[i])/n; out[i] = a
    return pd.Series(out, index=x.index)
def rsi(c, n=14):
    d = c.diff(); u = wilder(d.clip(lower=0), n); w = wilder((-d).clip(lower=0), n)
    return pd.Series(np.where(w == 0, 100.0, 100 - 100/(1 + u/w.replace(0, np.nan))), index=c.index)
def atr(h, l, c, n=14):
    tr = pd.concat([h-l, (h-c.shift()).abs(), (l-c.shift()).abs()], axis=1).max(axis=1); tr.iloc[0] = h.iloc[0]-l.iloc[0]
    out = np.full(len(tr), np.nan); a = tr.iloc[:n].mean(); out[n-1] = a
    for i in range(n, len(tr)): a = (a*(n-1) + tr.iloc[i])/n; out[i] = a
    return pd.Series(out, index=c.index)

# ---------- market filter from the raw index files (not from data.json) ----------
ya = pd.read_parquet(f'{PIPE}/yahoo.parquet'); ix = pd.read_parquet(f'{PIPE}/idx.parquet')
ok_mk = np.ones(ND, bool)
for name, yt in (('Nifty 50', '^NSEI'), ('Nifty 500', '^CRSLDX')):
    y = ya[ya.s == yt][['d', 'c']]; n = ix[ix.s == name][['d', 'c']]; n = n[n.d > y.d.max()]
    c = pd.concat([y, n]).drop_duplicates('d').sort_values('d').set_index('d').c
    c = c[c.index.weekday < 5]; a = c.rolling(200).mean()
    # value on each app date = latest index session on or before it
    cc = c.reindex(dates, method='ffill'); aa = a.reindex(dates, method='ffill')
    ok_mk &= (cc > aa).fillna(False).values
app_mk = np.array(app['mk'])
check('market filter matches on every date', (ok_mk == app_mk).all(), f'{(ok_mk != app_mk).sum()} dates differ')
first = int(ok_mk.argmax()); print(f'      first date the market filter passes: {dates[first].date()}; passes on {ok_mk.mean()*100:.0f}% of dates')

# ---------- signals, entries, exits ----------
bars = {}
for k in data['meta']['shards']: bars.update(json.load(open(f'{SITE}/b/{k}.json')))
cands = []; ind_diff = []
for t, b in bars.items():
    g = pd.DataFrame({f: b[f] for f in 'ohlcv'}, dtype=float); n = len(g); s0 = b['s']
    if n < 210: continue
    o, h, l, c, v = g.o, g.h, g.l, g.c, g.v
    e20, e50, s50, s200, r14, at = ema(c, 20), ema(c, 50), sma(c, 50), sma(c, 200), rsi(c), atr(h, l, c)
    va = sma(v, 20); tv = sma(c*v, 20)
    if t in app['ind']:
        for f, ser in (('e20', e20), ('e50', e50), ('s50', s50), ('s200', s200), ('r14', r14), ('atr', at), ('va', va), ('tv20', tv)):
            for j, kk in enumerate((n-1, n-301)):
                a = app['ind'][t][f][j]; r = ser.iloc[kk]
                ind_diff.append((t, f, kk, a, r, abs(a-r)/max(abs(r), 1e-9)))
    touch = pd.concat([(l.shift(k) <= e20.shift(k)) for k in range(1, 6)], axis=1).any(axis=1)
    below = pd.concat([(c.shift(k) < e50.shift(k)) for k in range(1, 6)], axis=1).any(axis=1)
    e_ok = pd.concat([e20.shift(k).notna() & e50.shift(k).notna() for k in range(1, 6)], axis=1).all(axis=1)
    rng = h - l
    mk = pd.Series([ok_mk[s0+i] for i in range(n)])
    sig = (mk & (c > s200) & (s50 > s200) & (c > s50) & (r14 >= 40) & (r14 <= 60) & (tv >= 2e7) & (c >= 50)
           & e_ok & touch & ~below & (c > e20) & (r14 > 45) & (r14 < 65)
           & (rng > 0) & (c > o) & (c > h.shift()) & (va.shift() > 0) & (v >= 1.2*va.shift()) & ((h-c)/rng.replace(0, np.nan) <= 0.3))
    sig &= pd.Series(np.arange(n) >= 200)
    dead = (v == 0) & (h == l)
    busy = -1; lastx = -1
    for i in np.flatnonzero(sig.values):
        if i >= n-1 or i <= busy: continue
        A = at.iloc[i]; trig = h.iloc[i]; stop = l.iloc[i] - 0.2*A; end = i + 3; busy = end; j = None
        for k in range(i+1, min(end, n-1)+1):
            if dead.iloc[k]: continue
            if o.iloc[k] > trig:
                busy = k
                if o.iloc[k] - trig <= 0.5*A: j, entry = k, o.iloc[k]
                break
            if h.iloc[k] >= trig: busy = k; j, entry = k, trig; break
        if j is None: continue
        tgt = entry + 2*(entry - stop); ex = None
        for k in range(j, n):
            if not dead.iloc[k]:
                if k > j and o.iloc[k] <= stop: ex, why = o.iloc[k], 'Stop (gap)'; break
                if l.iloc[k] <= stop: ex, why = stop, 'Stop'; break
                if k > j and o.iloc[k] >= tgt: ex, why = o.iloc[k], 'Target (gap)'; break
                if h.iloc[k] >= tgt: ex, why = tgt, 'Target'; break
            if k - j + 1 >= 20: ex, why = c.iloc[k], 'Time'; break
        if ex is None: k = n-1; ex, why = c.iloc[k], 'Open'
        cands.append(dict(t=t, sd=s0+i, ed=s0+j, xd=s0+k, entry=entry, stop=stop, exit=ex, why=why, ret=(ex/entry-1)*100-COST,
                          rv=v.iloc[i]/(va.iloc[i-1] or 1), ov=j <= lastx))
        if j > lastx: lastx = k

big = [x for x in ind_diff if x[5] > 1e-3]
check('indicators (EMA20/50, SMA50/200, RSI14, ATR14, 20d volume and traded value) agree within 0.1% on 5 large caps at 2 dates',
      not big, big[:5])
key = lambda x: (x['t'], x['sd'])
R = {key(x): x for x in cands}; P = {key(x): x for x in app['cand']}
both = R.keys() & P.keys()
print(f'      reference: {len(R)} candidate trades; app: {len(P)}; same signal day in both: {len(both)}')
only_r = sorted(R.keys() - P.keys()); only_p = sorted(P.keys() - R.keys())
check('signal lists agree for at least 99% of trades (seed differences can flip a few threshold cases)',
      len(both) >= 0.99*max(len(R), len(P)), f'only reference {only_r[:5]}, only app {only_p[:5]}')
same = [k for k in both if R[k]['ed'] == P[k]['ed'] and R[k]['xd'] == P[k]['xd'] and R[k]['why'] == P[k]['why']]
check('entry day, exit day and exit reason agree on 99% of shared trades', len(same) >= 0.99*len(both), f'{len(both)-len(same)} differ')
px = [k for k in same if abs(R[k]['entry']-P[k]['entry']) > 1e-6*R[k]['entry'] or abs(R[k]['exit']-P[k]['exit']) > 2e-3*R[k]['exit']]
check('entry and exit prices agree (stop prices use ATR, so allow 0.2%)', len(px) <= 0.01*len(same), [(k, R[k]['entry'], P[k]['entry'], R[k]['exit'], P[k]['exit']) for k in px[:5]])
print(f'      differences: {len(only_r)} only in reference, {len(only_p)} only in app, {len(both)-len(same)} with other timing; examples {only_r[:3]} {only_p[:3]}')
check('no entry on or before the signal day', all(x['ed'] > x['sd'] for x in app['cand']))
check('every entry is within 3 sessions of its signal', all(x['ed'] - x['sd'] <= 3 for x in app['cand']))
check('no trade held longer than 20 sessions', all(x['days'] <= 20 for x in app['cand']))
check('every app candidate signal day passes the market filter', all(ok_mk[x['sd']] for x in app['cand']))
check('targets are exactly 2R from the actual entry', all(abs(x['target']-(x['entry']+2*(x['entry']-x['stop']))) < 1e-6*x['entry'] for x in app['cand']))

# ---------- portfolio replay on the app's own candidates ----------
cl = {t: (b['s'], b['c']) for t, b in bars.items()}
tr = sorted(app['cand'], key=lambda x: (x['ed'], -x['rv']))
cash = 100.0; E = 100.0; opn = []; taken = []; ti = 0; curve = [None]*ND
for d in range(app['d0'], ND):
    while ti < len(tr) and tr[ti]['ed'] < d: ti += 1
    while ti < len(tr) and tr[ti]['ed'] == d:
        x = tr[ti]; ti += 1
        if len(opn) >= 5 or any(p['t'] == x['t'] for p in opn): continue
        rp = (x['entry']-x['stop'])/x['entry']; alloc = min(E*0.005/rp, E/5, cash)
        if alloc <= 0 or sum(p['risk0'] for p in opn) + alloc*rp > E*0.025*(1+1e-9): continue
        p = dict(x, alloc=alloc, risk0=alloc*rp, pnl=alloc*x['ret']/100); cash -= alloc; opn.append(p); taken.append(p)
    for p in [p for p in opn if p['xd'] <= d and p['why'] != 'Open']: cash += p['alloc'] + p['pnl']; opn.remove(p)
    E = cash + sum(p['alloc']/p['entry']*cl[p['t']][1][d-cl[p['t']][0]] for p in opn); curve[d] = E
for p in opn: cash += p['alloc'] + p['pnl']
check('portfolio replay takes the same trades as the app', [(p['t'], p['ed']) for p in taken] == [(p['t'], p['ed']) for p in app['taken']],
      f'{len(taken)} vs {len(app["taken"])}')
check('final equity matches', abs(cash - app['curve'][-1]) < 1e-6, (cash, app['curve'][-1]))
# simultaneous-position and risk limits, checked day by day on the app's taken trades
live = np.zeros(ND, int); risk = np.zeros(ND)
for p in app['taken']:
    end = p['xd'] if p['xd'] < ND-1 else ND-1
    live[p['ed']:end+1] += 1; risk[p['ed']:end+1] += p['risk0']
eqs = np.array([x if x is not None else np.nan for x in app['curve']])
check('never more than 5 open positions on any day', live.max() <= 5, live.max())
check('one open position per stock at any time', all(
    not any(a['t'] == b['t'] and a is not b and a['ed'] <= b['ed'] <= a['xd'] for b in app['taken']) for a in app['taken']))
check('initial risk of each trade <= 0.5% of the equity it was sized on', all(p['risk0'] <= 0.005*eqs[p['ed']-1]*(1+1e-9) for p in app['taken']))
yrs = (dates[-1]-dates[first]).days/365.25
print(f'      app result: {len(app["taken"])} trades taken, final equity {app["curve"][-1]:.2f} from 100, {(app["curve"][-1]/100)**(1/yrs)*100-100:.2f}% a year since {dates[first].date()}')
print(f'{"ALL REFERENCE CHECKS PASSED" if not fails else str(len(fails))+" FAILED: "+", ".join(fails)}')
sys.exit(1 if fails else 0)
