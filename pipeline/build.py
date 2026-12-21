"""Build app data (data.json, h/*.json charts, b/*.json daily bars) from eq.parquet/idx.parquet.
Static fields (names, sectors, fundamentals) come from base.json (snapshot of the original Drive data).
Usage: python build.py OUT_DIR"""
import sys, os, json, math, shutil
import pandas as pd, numpy as np
D=os.path.dirname(os.path.abspath(__file__)); OUT=sys.argv[1]
base=json.load(open(f'{D}/base.json'))          # {'stocks':[...], 'old':{ticker:[[d,c],...]} }
eq=pd.read_parquet(f'{D}/eq.parquet'); ix=pd.read_parquet(f'{D}/idx.parquet')
uni=[s['t'] for s in base['stocks']]
eq=eq[eq.s.isin(uni)].copy()
# Long history: the user's Yahoo Finance daily file (fully adjusted OHLCV), trimmed to START by the import step.
YP=f'{D}/yahoo.parquet'
ya_all=pd.read_parquet(YP) if os.path.exists(YP) else eq.iloc[:0]
ya=ya_all[ya_all.s.isin(uni)]
yg={t:g.sort_values('d').reset_index(drop=True) for t,g in ya.groupby('s')}
def merged(t,g):
    """Yahoo history up to its last day, then NSE days after it, scaled to join smoothly."""
    y=yg.get(t)
    if y is None or not len(y): return fixgaps(g)
    ye=y.d.iloc[-1]; ov=g[g.d<=ye]
    if not len(ov): return pd.concat([y,g],ignore_index=True)
    k=y.c.iloc[-1]/ov.c.iloc[-1] if ov.d.iloc[-1]==ye else 1.0
    n=g[g.d>ye].copy()
    for c in 'ohlc': n[c]=n[c]*k
    n['v']=n.v/k
    return fixgaps(pd.concat([y[['d','s','o','h','l','c','v']],n[['d','s','o','h','l','c','v']]],ignore_index=True))
def fixgaps(g):
    """Treat an opening gap below -30% or above +45% as an unadjusted corporate action
    (demerger, odd split) and back-adjust earlier prices so it disappears."""
    g=g[g.d.dt.weekday<5].reset_index(drop=True)   # drop weekend special sessions (badly scaled in the source)
    gap=(g.o/g.c.shift(1)).fillna(1.0)
    f=gap.where((gap<0.7)|(gap>1.45),1.0)
    cum=f[::-1].cumprod()[::-1].shift(-1).fillna(1.0)
    for k in 'ohlc': g[k]=g[k]*cum
    g['v']=g.v/cum
    return g
# trading days: weekdays where at least half the stocks listed that year traded (drops stray holiday rows)
_c=pd.concat([ya[['d','s']],eq[eq.d>ya.d.max()][['d','s']] if len(ya) else eq[['d','s']]]).groupby('d').s.nunique()
_c=_c[_c.index.weekday<5]; _mx=_c.groupby(_c.index.year).transform('max')
dates=sorted(_c[_c>=0.5*_mx].index); di={pd.Timestamp(d):i for i,d in enumerate(dates)}
_ok=set(dates)
def r(x,n=2):
    try:
        x=float(x)
        return None if math.isnan(x) or math.isinf(x) else round(x,n)
    except Exception: return None
NICE=[1.25,4/3,1.5,2,2.5,3,4,5,6,8,10,20]
def rp(x):
    """Compact price: 2 decimals under 100, 1 under 10000, else whole rupees."""
    if x is None or (isinstance(x,float) and (math.isnan(x) or math.isinf(x))): return None
    return round(x,2) if x<100 else round(x,1) if x<10000 else round(x)
def sig3(v):
    try:
        v=float(v)
        if math.isnan(v) or v<=0: return 0
        e=10**max(0,int(math.log10(v))-2); return int(round(v/e)*e)
    except Exception: return 0
def adjust(g):
    """Back-adjust for splits and bonus issues. The bhavcopy's previous close is not adjusted,
    so an event is a session that opens at least 20% below the prior close by close to a
    standard split/bonus ratio (2:1, 1:1 bonus = 2, 1:2 bonus = 1.5, 10:1 ...)."""
    g=g.sort_values('d').reset_index(drop=True)
    gap=(g.c.shift(1)/g.o).fillna(1.0)
    f=pd.Series(1.0,index=g.index)
    for i in g.index[gap>1.2]:
        r=gap[i]; n=min(NICE,key=lambda x:abs(x/r-1))
        lo=g.c.shift(1)[i]/g.h[i]                 # whole day must sit far below the prior close
        if abs(n/r-1)<0.07 and lo>1.12: f[i]=n
    cum=f[::-1].cumprod()[::-1].shift(-1).fillna(1.0)
    for k in 'ohlc': g[k]=g[k]/cum
    g['v']=g.v*cum
    return g
def rsi(c,n):
    d=c.diff(); u=d.clip(lower=0).ewm(alpha=1/n,adjust=False).mean(); w=(-d.clip(upper=0)).ewm(alpha=1/n,adjust=False).mean()
    return 100-100/(1+u/w.replace(0,np.nan))
def ind(g):
    c,h,l=g.c,g.h,g.l
    tr=pd.concat([h-l,(h-c.shift()).abs(),(l-c.shift()).abs()],axis=1).max(axis=1)
    atr=tr.ewm(alpha=1/14,adjust=False).mean()
    up=h.diff(); dn=-l.diff()
    pdm=up.where((up>dn)&(up>0),0.0); ndm=dn.where((dn>up)&(dn>0),0.0)
    pdi=100*pdm.ewm(alpha=1/14,adjust=False).mean()/atr; ndi=100*ndm.ewm(alpha=1/14,adjust=False).mean()/atr
    adx=(100*(pdi-ndi).abs()/(pdi+ndi).replace(0,np.nan)).ewm(alpha=1/14,adjust=False).mean()
    e12=c.ewm(span=12,adjust=False).mean(); e26=c.ewm(span=26,adjust=False).mean(); macd=e12-e26; sig=macd.ewm(span=9,adjust=False).mean()
    return dict(s20=c.rolling(20).mean(),s50=c.rolling(50).mean(),s100=c.rolling(100).mean(),s200=c.rolling(200).mean(),
        rsi=rsi(c,14),macd=macd,sig=sig,adx=adx,atr=atr/c*100,rv=g.v/g.v.rolling(20).mean().shift(),
        r20=(c/c.shift(20)-1)*100,r60=(c/c.shift(60)-1)*100,h40=h.rolling(40).max().shift())
pats=lambda g:[]
stocks=[];charts={};bars={}
bm={s['t']:s for s in base['stocks']}
for t,g in eq.groupby('s'):
    g=merged(t,adjust(g)); I=ind(g); L=len(g)-1; s=dict(bm[t])
    last=g.iloc[L]; prev=g.iloc[L-1] if L else last
    old_p=s.get('p')
    for k,v in I.items(): s[k]=r(v.iloc[L],1 if k in('rsi','adx') else 2)
    s['p']=r(last.c); s['pd']=r((last.c/prev.c-1)*100); s['d']=str(last.d.date())
    s['bo']=bool(last.c>(I['h40'].iloc[L] or 1e18)); s['tr']=bool(last.c>I['s50'].iloc[L]>I['s200'].iloc[L]) if not math.isnan(I['s200'].iloc[L]) else False
    w=g.tail(252); s['h52']=r(w.h.max()); s['l52']=r(w.l.min())
    o,h_,l_,c=last.o,last.h,last.l,last.c; po,pc_=prev.o,prev.c; body=abs(c-o); rng=(h_-l_) or 1e-9
    p=[]
    if c>o and pc_<po and c>=po and o<=pc_: p.append('Bullish engulfing')
    if c<o and pc_>po and c<=po and o>=pc_: p.append('Bearish engulfing')
    if (min(o,c)-l_)>=2*body and (h_-max(o,c))<=body: p.append('Hammer')
    if (h_-max(o,c))>=2*body and (min(o,c)-l_)<=body: p.append('Shooting star')
    if body<=0.1*rng: p.append('Doji')
    if h_<=prev.h and l_>=prev.l: p.append('Inside bar')
    s['pat']=p
    if old_p and s.get('mc') and s['p']: s['mc']=r(s['mc']*s['p']/old_p,0)
    if s.get('pe') and old_p and s['p']: s['pe']=r(s['pe']*s['p']/old_p,1)
    if s.get('pb') and old_p and s['p']: s['pb']=r(s['pb']*s['p']/old_p,2)
    s['cand']=False
    stocks.append(s)
    # bars: aligned to global date index
    # dense arrays from the stock's first session; a missing day repeats the prior close with zero volume
    g=g[g.d.isin(_ok)].reset_index(drop=True)
    jx=[di[pd.Timestamp(d)] for d in g.d]; i0=jx[0]; n=jx[-1]-i0+1
    ser={k:[None]*n for k in 'ohlcv'}
    for j,row in zip(jx,g.itertuples()):
        for k in 'ohlc': ser[k][j-i0]=rp(getattr(row,k))
        ser['v'][j-i0]=sig3(row.v)
    for j in range(1,n):
        if ser['c'][j] is None:
            pc=ser['c'][j-1]
            for k in 'ohlc': ser[k][j]=pc
            ser['v'][j]=0
    bars[t]=dict(s=i0,**ser)
    # chart: old weekly history (rescaled) + new daily
    full=pd.Series(g.c.values,index=g.d)
    last=g.d.iloc[-1]; keep=(g.d>=last-pd.Timedelta(days=366))|(np.arange(len(g))%5==0)
    full=full[keep.values]
    old=[x for x in base['old'].get(t,[]) if x[0]<str(g.d.iloc[0].date())]
    if old:
        ref=[x for x in base['old'].get(t,[]) if x[0]>=str(g.d.iloc[0].date())]
        k=(g.c.iloc[0]/ref[0][1]) if ref and ref[0][1] else 1
        old=[[a,b*k if b else None] for a,b in old]
    ser=pd.concat([pd.Series([b for a,b in old],index=pd.to_datetime([a for a,b in old]),dtype=float),full])
    s50=ser.rolling(50).mean(); s200=ser.rolling(200).mean()
    # old part is weekly: averages there are only approximate, recompute on daily part only
    dd=pd.Series(g.c.values,index=g.d); a50=dd.rolling(50).mean(); a200=dd.rolling(200).mean()
    rows=[]
    for d,v in ser.items():
        rows.append([str(d.date()),rp(v),rp(a50.get(d,np.nan)),rp(a200.get(d,np.nan))])
    charts[t]=rows
idx={}
for n,g in ix.groupby('s'):
    g=g.sort_values('d'); c=g.c
    idx[n]=[[str(d.date()),r(v),r(a),r(b)] for d,v,a,b in zip(g.d,c,c.rolling(50).mean(),c.rolling(200).mean())]
# Nifty 50: prepend old 5Y history
o=[x for x in base['old'].get('^NSEI',[]) if x[0]<idx['Nifty 50'][0][0]]
idx['Nifty 50']=[[a,b,None,None] for a,b in o]+idx['Nifty 50']
# Strategy A market filter: daily Nifty 50 and Nifty 500 closes with their 200-session averages,
# aligned to `dates` from the index's first session. Yahoo history (^NSEI, ^CRSLDX) up to its last day,
# NSE index closes after it. A date the index lacks repeats the prior value, never a later one.
mk={}
for name,yt in (('Nifty 50','^NSEI'),('Nifty 500','^CRSLDX')):
    y=ya_all[ya_all.s==yt][['d','c']]; n=ix[ix.s==name][['d','c']]
    if len(y): n=n[n.d>y.d.max()]
    c=pd.concat([y,n]).dropna().drop_duplicates('d').sort_values('d').set_index('d').c
    c=c[c.index.weekday<5]
    if not len(c): continue
    al=pd.DataFrame({'c':c,'a':c.rolling(200).mean()}).reindex(pd.DatetimeIndex(dates)).ffill()
    ok=al.c.notna().values
    if not ok.any(): continue
    i0=int(ok.argmax())
    mk[name]=dict(s=i0,c=[r(x) for x in al.c.values[i0:]],a=[r(x) for x in al.a.values[i0:]])
def sk(t): c=t[0].upper(); return c if c.isalnum() else '_'
for sub in('h','b'): shutil.rmtree(f'{OUT}/{sub}',ignore_errors=True); os.makedirs(f'{OUT}/{sub}')
sh={}
for t in charts: sh.setdefault(sk(t),[]).append(t)
for k,ts in sh.items():
    json.dump({t:charts[t] for t in ts},open(f'{OUT}/h/{k}.json','w'),separators=(',',':'))
    json.dump({t:bars[t] for t in ts},open(f'{OUT}/b/{k}.json','w'),separators=(',',':'))
asof=str(pd.Timestamp(dates[-1]).date())
meta=dict(asOf=asof,count=len(stocks),shards=sorted(sh),dates=[str(pd.Timestamp(d).date()) for d in dates],
  source='NSE daily bhavcopy (official end-of-day prices, adjusted for splits and bonuses); fundamentals from Yahoo Finance',
  built=pd.Timestamp.now('UTC').strftime('%Y-%m-%dT%H:%MZ'))
json.dump(dict(meta=meta,stocks=stocks,idx=idx,mk=mk),open(f'{OUT}/data.json','w'),separators=(',',':'),allow_nan=False)
print('built',asof,len(stocks),'stocks',len(dates),'days')
