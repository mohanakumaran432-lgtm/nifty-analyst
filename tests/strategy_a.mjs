/* Strategy A — Trend-Filtered Pullback: tests that run the app's own code in headless Chromium.
   Usage (after `python pipeline/build.py site` and copying index.html into site/):
     node tests/strategy_a.mjs site [out.json]
   1. Edge cases on hand-made bars (entry window, opening gaps, stop/target on one candle, time exit,
      duplicate signals, portfolio limits, sizing, costs).
   2. A full Nifty 500 backtest on the real data, saved to out.json so tests/strategy_a_ref.py can check
      it against an independent Python implementation. */
import {createRequire} from 'module';
import fs from 'fs';import path from 'path';import http from 'http';
const require=createRequire(import.meta.url);const {chromium}=require('playwright');
const SITE=path.resolve(process.argv[2]||'site'),OUT=process.argv[3]||'';

/* test copy of the page with a hook exposing the app's internals (the app itself is not changed) */
const html=fs.readFileSync(path.join(SITE,'index.html'),'utf8');
const hook=`window.__T={get D(){return D},B,SETUPS,SET,prep,runA,levelsA,A,backtest,portfolioA,loadBars,getS:()=>S,
  testA:(b,i)=>testA(b,i),mkOK:d=>mkOK(d),setTestA:f=>{const o=testA;testA=f;return o},setMk:f=>{const o=mkOK;mkOK=f;return o}};`;
const at=html.lastIndexOf('route();\n}');if(at<0)throw new Error('hook point not found');
const thtml=html.slice(0,at)+hook+'\n'+html.slice(at);
const srv=http.createServer((q,r)=>{let u=decodeURIComponent(q.url.split('?')[0]);if(u==='/')u='/index.html';
  if(u==='/index.html'){r.writeHead(200,{'content-type':'text/html'});return r.end(thtml)}
  const f=path.join(SITE,u);if(!f.startsWith(SITE)||!fs.existsSync(f)){r.writeHead(404);return r.end()}
  r.writeHead(200,{'content-type':u.endsWith('.json')?'application/json':'text/plain'});fs.createReadStream(f).pipe(r)});
await new Promise(r=>srv.listen(0,r));const port=srv.address().port;

const browser=await chromium.launch();const page=await browser.newPage();const errs=[];
page.on('pageerror',e=>errs.push(String(e)));
await page.goto(`http://localhost:${port}/`);
await page.waitForFunction(()=>window.__T&&window.__T.D,null,{timeout:60000});

const results=await page.evaluate(()=>{
  const T=window.__T,{A}=T,out=[];
  const ok=(name,cond,info)=>out.push({name,pass:!!cond,info:cond?undefined:JSON.stringify(info)});
  const near=(a,b,e=1e-9)=>Math.abs(a-b)<=e*Math.max(1,Math.abs(b));
  /* flat history of n bars at 100 (range 99..101, volume 1e6), with overrides {k:{o,h,l,c,v}} */
  const mk=(n,ov={})=>{const b={s:0,o:[],h:[],l:[],c:[],v:[]};for(let k=0;k<n;k++){const x=Object.assign({o:100,h:101,l:99,c:100,v:1e6},ov[k]||{});for(const f of'ohlcv')b[f].push(x[f])}return T.prep(b)};
  const run=(b,sigs,cost=0)=>{const old=T.setTestA((bb,i)=>sigs.includes(i));try{return T.runA('X',b,{cost},0)}finally{T.setTestA(old)}};
  const S0=220;  /* signal bar index */
  const sigBar={o:100,h:102,l:98,c:101.8};   /* trigger 102 */
  const atrAt=b=>b.atr[S0];

  /* --- entry --- */
  {const b=mk(260,{[S0]:sigBar,[S0+1]:{o:101,h:103,l:100.5,c:102.5}});const t=run(b,[S0]);
   const atr=atrAt(b),stop=98-0.2*atr;
   ok('entry: opens below trigger, high reaches it -> fills at trigger',t.length===1&&t[0].entry===102&&t[0].ed===S0+1&&t[0].how==='Trigger',t);
   ok('stop = signal low - 0.2 ATR(14) of signal day',t.length&&near(t[0].stop,stop),{got:t[0]&&t[0].stop,exp:stop});
   ok('target = entry + 2 x (entry - stop)',t.length&&near(t[0].target,102+2*(102-stop)),t[0]);
   ok('never enters on the signal day (signal bar high is the trigger)',t.length&&t[0].ed>t[0].sd,t[0]);}
  {const b=mk(260,{[S0]:sigBar});const atr=atrAt(b);
   const b2=mk(260,{[S0]:sigBar,[S0+1]:{o:102+0.4*atr,h:102+0.6*atr,l:102,c:102.3}});const t=run(b2,[S0]);
   ok('gap above trigger by <= 0.5 ATR -> fills at the open',t.length===1&&near(t[0].entry,102+0.4*atr)&&t[0].how==='Open',t);
   const b3=mk(260,{[S0]:sigBar,[S0+1]:{o:102+0.6*atr,h:102+0.8*atr,l:102+0.5*atr,c:102+0.7*atr}});
   ok('gap above trigger by > 0.5 ATR -> trade skipped',run(b3,[S0]).length===0,run(b3,[S0]));
   const b4=mk(260,{[S0]:sigBar,[S0+1]:{o:102+0.6*atr,h:102+0.8*atr,l:101,c:101.5},[S0+2]:{o:101,h:103,l:100.5,c:102.5}});
   ok('a skipped gap cancels the order for the rest of the window',run(b4,[S0]).length===0,run(b4,[S0]));
   const b5=mk(260,{[S0]:sigBar,[S0+1]:{o:102,h:102.5,l:101,c:101.5}});const t5=run(b5,[S0]);
   ok('open exactly at trigger is not a gap: fills at trigger',t5.length===1&&t5[0].entry===102,t5);}
  {const b=mk(260,{[S0]:sigBar,[S0+3]:{o:101,h:102.5,l:100.5,c:102}});const t=run(b,[S0]);
   ok('trigger reached on the 3rd session -> entry that day',t.length===1&&t[0].ed===S0+3,t);
   const b2=mk(260,{[S0]:sigBar,[S0+4]:{o:101,h:102.5,l:100.5,c:102}});
   ok('trigger reached only on the 4th session -> no trade',run(b2,[S0]).length===0,run(b2,[S0]));}
  /* --- exits --- */
  {const b=mk(260,{[S0]:sigBar});const atr=atrAt(b),stop=98-0.2*atr,tgt=102+2*(102-stop);
   const b1=mk(260,{[S0]:sigBar,[S0+1]:{o:101,h:102.5,l:100.5,c:102},[S0+2]:{o:102,h:tgt+1,l:stop-1,c:102}});const t1=run(b1,[S0]);
   ok('one candle touches both stop and target -> stop',t1.length===1&&t1[0].why==='Stop'&&near(t1[0].exit,stop),t1);
   const b2=mk(260,{[S0]:sigBar,[S0+1]:{o:101,h:102.5,l:100.5,c:102},[S0+2]:{o:stop-2,h:stop-1,l:stop-3,c:stop-1.5}});const t2=run(b2,[S0]);
   ok('opens below stop -> exit at the open',t2.length===1&&t2[0].why==='Stop (gap)'&&t2[0].exit===stop-2,t2);
   const b3=mk(260,{[S0]:sigBar,[S0+1]:{o:101,h:102.5,l:stop-0.5,c:101}});const t3=run(b3,[S0]);
   ok('entry day: filled at trigger and low below stop -> stop at stop price',t3.length===1&&t3[0].why==='Stop'&&near(t3[0].exit,stop)&&t3[0].days===1,t3);
   const b4=mk(260,{[S0]:sigBar,[S0+1]:{o:101,h:102.5,l:100.5,c:102},[S0+5]:{o:103,h:tgt+0.5,l:102.5,c:tgt}});const t4=run(b4,[S0]);
   ok('high reaches 2R target -> exit exactly at target',t4.length===1&&t4[0].why==='Target'&&near(t4[0].exit,tgt)&&near(t4[0].R,2),t4);
   const b5=mk(260,{[S0]:sigBar,[S0+1]:{o:101,h:102.5,l:100.5,c:102},[S0+5]:{o:tgt+3,h:tgt+4,l:tgt+2,c:tgt+3}});const t5=run(b5,[S0]);
   ok('opens above target -> exit at the open',t5.length===1&&t5[0].why==='Target (gap)'&&t5[0].exit===tgt+3,t5);
   const b6=mk(260,{[S0]:sigBar,[S0+1]:{o:101,h:102.5,l:100.5,c:102}});const t6=run(b6,[S0]);
   ok('no stop or target in 20 sessions -> exit at the close of session 20 (entry day = session 1)',t6.length===1&&t6[0].why==='Time'&&t6[0].xd===S0+20&&t6[0].days===20&&t6[0].exit===100,t6);
   const t7=run(b6,[S0],0.2);
   ok('round-trip cost is subtracted from the trade return',t7.length===1&&near(t7[0].ret,t6[0].ret-0.2),[t6[0],t7[0]]);
   const b8=mk(260,{[S0]:sigBar,[S0+1]:{o:101,h:102.5,l:100.5,c:102},[S0+2]:{o:102,h:102,l:102,c:102,v:0},[S0+3]:{o:stop-2,h:stop-1,l:stop-3,c:stop-1.5}});const t8=run(b8,[S0]);
   ok('filled-in no-trade day (volume 0, H=L) gives no fill; next real day gaps below stop',t8.length===1&&t8[0].why==='Stop (gap)'&&t8[0].xd===S0+3,t8);}
  /* --- duplicates --- */
  {const b=mk(260,{[S0]:sigBar,[S0+1]:{o:100,h:101.5,l:99,c:101.2},[S0+2]:{o:101,h:103,l:100.5,c:102.5}});const t=run(b,[S0,S0+1]);
   ok('signal while an earlier order is still live is ignored (one order per stock)',t.length===1&&t[0].sd===S0&&t[0].entry===102,t);
   const b2=mk(260,{[S0]:sigBar,[S0+1]:{o:101,h:102.5,l:100.5,c:102},[S0+3]:{o:100,h:102.2,l:99.5,c:102.1},[S0+4]:{o:102,h:103,l:101.5,c:102.5}});const t2=run(b2,[S0,S0+3]);
   ok('signal during an open trade becomes a candidate flagged as overlapping',t2.length===2&&!t2[0].ov&&t2[1].ov,t2);}

  /* --- portfolio rules --- */
  {const D=T.D,d0=300,ND=D.meta.dates.length,B=T.B,saved={};
   const mkp=(t,ed,xd,entry,stop,ret,why='Time')=>{B[t]={s:0,n:ND,c:new Array(ND).fill(entry)};return {t,ed,xd,entry,stop,ret,why,rv:1}};
   for(const t of['P1','P2','P3','P4','P5','P6'])saved[t]=B[t];
   const tr=['P1','P2','P3','P4','P5','P6'].map(t=>mkp(t,d0+1,d0+5,100,95,0));
   let R=T.portfolioA(tr,d0,ND);
   ok('at most five simultaneous positions',R.taken.length===5,R.taken.map(x=>x.t));
   ok('risk per trade = 0.5% of equity (alloc 10 at 5% stop distance on equity 100)',R.taken.every(x=>near(x.alloc,10)&&near(x.risk0,0.5)),R.taken.map(x=>[x.alloc,x.risk0]));
   const tr2=['P1','P2'].map(t=>mkp(t,d0+1,d0+5,100,99.5,0));R=T.portfolioA(tr2,d0,ND);
   ok('position capped at equity / 5 when the stop is tight',R.taken.every(x=>near(x.alloc,20)&&near(x.risk0,0.1)),R.taken.map(x=>x.alloc));
   const tr3=[mkp('P1',d0+1,d0+5,100,95,0),mkp('P1',d0+2,d0+8,100,95,0)];R=T.portfolioA(tr3,d0,ND);
   ok('one open position per stock (no pyramiding)',R.taken.length===1,R.taken);
   const tr4=[mkp('P1',d0+1,d0+5,100,95,10),mkp('P2',d0+5,d0+9,100,95,0),mkp('P3',d0+6,d0+9,100,95,0)];
   R=T.portfolioA(tr4,d0,ND);
   const p3=R.taken.find(x=>x.t==='P3');
   ok('profit realised after exit raises the equity used for sizing',p3&&near(p3.alloc,(100+1)*0.005/0.05),p3);
   const tr5=[...['P1','P2','P3','P4','P5'].map(t=>mkp(t,d0+1,d0+5,100,95,0)),mkp('P6',d0+5,d0+9,100,95,0)];R=T.portfolioA(tr5,d0,ND);
   ok('a slot freed by an exit on day d is reused only from day d+1',!R.taken.some(x=>x.t==='P6'),R.taken.map(x=>x.t));
   const tr6=[...['P1','P2','P3','P4','P5'].map(t=>mkp(t,d0+1,d0+5,100,95,0)),mkp('P6',d0+6,d0+9,100,95,0)];R=T.portfolioA(tr6,d0,ND);
   ok('...and is available the day after',R.taken.some(x=>x.t==='P6'),R.taken.map(x=>x.t));
   const tr7=[mkp('P1',d0+1,d0+5,100,95,-5,'Stop')];R=T.portfolioA(tr7,d0,ND);
   ok('stop-out loses 0.5% of equity (ret -5% on alloc 10)',near(R.curve[ND-1],99.5),R.curve[ND-1]);
   for(const t in saved){if(saved[t])B[t]=saved[t];else delete B[t]}}

  /* --- indicators on hand-checkable data --- */
  {const b=T.prep({s:0,o:[1,2,3,4,5],h:[1,2,3,4,5],l:[1,2,3,4,5],c:[1,2,3,4,5],v:[10,20,30,40,50]});
   ok('20-day traded value needs 20 bars',b.tv20.every(x=>x===null),b.tv20);
   const c1=Array.from({length:25},(_,i)=>10+i),v1=c1.map((_,i)=>1000+i);const b1=T.prep({s:0,o:c1,h:c1,l:c1,c:c1,v:v1});
   ok('20-day traded value = mean of close x volume over the last 20 days',near(b1.tv20[24],c1.slice(5).reduce((a,x,k)=>a+x*v1[k+5],0)/20),b1.tv20[24]);
   const c=Array.from({length:30},(_,i)=>100+i);const b2=T.prep({s:0,o:c,h:c,l:c,c,v:c.map(()=>1)});
   ok('SMA 50/200 need a full window',b2.s50.every(x=>x===null)&&b2.s200.every(x=>x===null),null);
   ok('RSI of a steady rise is 100',b2.r14[29]===100,b2.r14[29]);}
  return out;
});
let fail=0;for(const r of results){console.log((r.pass?'PASS ':'FAIL ')+r.name+(r.pass?'':'  '+r.info));if(!r.pass)fail++}
console.log(`${results.length-fail}/${results.length} edge-case tests passed`);

if(OUT){
  const t0=Date.now();
  const dump=await page.evaluate(async()=>{const T=window.__T,S=T.getS().map(s=>s.t);await T.loadBars(S);
    const o={setup:'stratA',uni:'all',period:'all',cost:0.2,stopAtr:1.5,targetR:2,hold:10,maxPos:5,risk:1};
    const all=[];for(const t of S){const b=T.B[t];if(b)all.push(...T.runA(t,b,o,b.i.findIndex(x=>x>=0)))}
    const R=T.backtest(o,S);
    const D=T.D,last=D.meta.dates.length-1,latest=[];
    for(const t of S){const b=T.B[t];if(b&&b.n>210&&b.i[b.n-1]===last&&T.testA(b,b.n-1))latest.push(t)}
    const mk=D.meta.dates.map((_,d)=>T.mkOK(d));
    /* indicator sample for the reference check */
    const ind={};for(const t of['RELIANCE','TCS','HDFCBANK','INFY','ITC']){const b=T.B[t];if(!b)continue;const k=b.n-1;
      ind[t]=Object.fromEntries(['e20','e50','s50','s200','r14','atr','va','tv20'].map(f=>[f,[b[f][k],b[f][k-300]]]))}
    return {cand:all,trades:R.trades.length,taken:R.taken.map(x=>({t:x.t,ed:x.ed,xd:x.xd,alloc:x.alloc,risk0:x.risk0,pnl:x.pnl})),curve:R.curve,d0:R.d0,latest,mk,ind};});
  fs.writeFileSync(OUT,JSON.stringify(dump));
  console.log(`full backtest: ${dump.cand.length} candidate trades, ${dump.trades} non-overlapping signals, ${dump.taken.length} taken by the portfolio, final equity ${dump.curve[dump.curve.length-1].toFixed(2)} (${((Date.now()-t0)/1000).toFixed(0)} s). Saved ${OUT}`);
}
if(errs.length){console.log('page errors:',errs);fail++}
await browser.close();srv.close();process.exit(fail?1:0);
