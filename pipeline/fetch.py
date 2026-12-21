"""Fetch NSE daily bhavcopy (equities) + index closes into parquet stores.
Usage: python fetch.py [start YYYY-MM-DD]   (default: day after last stored date)"""
import sys, io, zipfile, datetime as dt, concurrent.futures as cf, os, time
import pandas as pd, requests
D=os.path.dirname(os.path.abspath(__file__))
EQ=f'{D}/eq.parquet'; IX=f'{D}/idx.parquet'
H={'User-Agent':'Mozilla/5.0'}
def get(url):
    for i in range(3):
        try:
            r=requests.get(url,headers=H,timeout=30)
            if r.status_code==404: return None
            if r.ok: return r.content
        except Exception: pass
        time.sleep(2+i*3)
    return None
def day(d):
    s=d.strftime('%Y%m%d')
    z=get(f'https://nsearchives.nseindia.com/content/cm/BhavCopy_NSE_CM_0_0_0_{s}_F_0000.csv.zip')
    if not z: return None,None
    with zipfile.ZipFile(io.BytesIO(z)) as f: b=pd.read_csv(f.open(f.namelist()[0]))
    b=b[b.SctySrs.isin(['EQ','BE','BZ','SM'])]
    e=pd.DataFrame(dict(d=pd.Timestamp(d),s=b.TckrSymb,o=b.OpnPric,h=b.HghPric,l=b.LwPric,c=b.ClsPric,pc=b.PrvsClsgPric,v=b.TtlTradgVol))
    x=get(f'https://nsearchives.nseindia.com/content/indices/ind_close_all_{d.strftime("%d%m%Y")}.csv')
    i=None
    if x:
        k=pd.read_csv(io.BytesIO(x))
        k=k[k['Index Name'].isin(['Nifty 50','Nifty 500','Nifty Bank','Nifty Midcap 150','Nifty Smallcap 250'])]
        i=pd.DataFrame(dict(d=pd.Timestamp(d),s=k['Index Name'],o=pd.to_numeric(k['Open Index Value'],errors='coerce'),h=pd.to_numeric(k['High Index Value'],errors='coerce'),l=pd.to_numeric(k['Low Index Value'],errors='coerce'),c=pd.to_numeric(k['Closing Index Value'],errors='coerce')))
    return e,i
def main():
    eq=pd.read_parquet(EQ) if os.path.exists(EQ) else None
    ix=pd.read_parquet(IX) if os.path.exists(IX) else None
    if len(sys.argv)>1: start=dt.date.fromisoformat(sys.argv[1])
    elif eq is not None: start=eq.d.max().date()+dt.timedelta(days=1)
    else: start=dt.date(2024,7,8)
    today=dt.datetime.now(dt.timezone.utc)+dt.timedelta(hours=5,minutes=30)
    days=[start+dt.timedelta(n) for n in range((today.date()-start).days+1)]
    days=[d for d in days if d.weekday()<5]
    es,is_=[],[]
    with cf.ThreadPoolExecutor(4) as ex:
        for d,(e,i) in zip(days,ex.map(day,days)):
            if e is not None: es.append(e); print('ok',d,len(e),flush=True)
            if i is not None: is_.append(i)
    if not es: print('nothing new'); return 0
    eq=pd.concat(([eq] if eq is not None else [])+es).drop_duplicates(['d','s'],keep='last').sort_values(['s','d'])
    ix=pd.concat(([ix] if ix is not None else [])+is_).drop_duplicates(['d','s'],keep='last').sort_values(['s','d'])
    eq.to_parquet(EQ,index=False); ix.to_parquet(IX,index=False)
    print('stored',eq.d.min().date(),eq.d.max().date(),len(eq)); return len(es)
if __name__=='__main__': main()
