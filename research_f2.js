
// F2 research snapshot. Signals mirror multi_engine.py commit 1a0738a; no trading.
// Test period is fixed, independent holdout starts Nov 3.
const H=3600000, cut=Date.parse("2026-12-03T17:00:00Z"), from=Date.parse("2026-06-03T17:00:00Z"), split=Date.parse("2026-11-03T17:00:00Z");
const BASE=["PULLBACK","SWEEP","RETEST","MOMENTUM","RANGE"];
const EXTRA=["SWEEP_CONFIRM","RECLAIM","IGNITION"];
const ALL=[...BASE,...EXTRA];
const fee=.0005,slip=.0002;
function indicators(raw){
 let e20,e50,atr,g,l,up,dn,adx;
 const ema=(x,y,n)=>x==null?y:x+(y-x)*2/(n+1),rma=(x,y)=>x==null?y:x+(y-x)/14;
 return raw.map((r,i)=>{
 const b={t:+r[0],end:+r[6],o:+r[1],h:+r[2],l:+r[3],c:+r[4],v:+r[5]},p=i?raw[i-1]:r,pc=+p[4],delta=b.c-pc,tr=Math.max(b.h-b.l,Math.abs(b.h-pc),Math.abs(b.l-pc)),u=b.h-+p[2],d=+p[3]-b.l;
 e20=ema(e20,b.c,20);e50=ema(e50,b.c,50);atr=rma(atr,tr);g=rma(g,Math.max(delta,0));l=rma(l,Math.max(-delta,0));up=rma(up,u>d&&u>0?u:0);dn=rma(dn,d>u&&d>0?d:0);
 const dp=100*up/Math.max(atr,1e-30),dm=100*dn/Math.max(atr,1e-30);
 adx=rma(adx,100*Math.abs(dp-dm)/Math.max(dp+dm,1e-30));
 const w=raw.slice(Math.max(0,i-19),i+1);
 return {...b,e20,e50,atr,rsi:l?100-100/(1+g/l):g?100:50,dp,dm,adx,vol:w.reduce((s,x)=>s+ +x[5],0)/w.length};
 });
}
function agg(raw){const m=new Map();for(const r of raw){const t=Math.floor(+r[0]/(4*H))*4*H;if(!m.has(t))m.set(t,[]);m.get(t).push(r)}
 return [...m].filter(([t,a])=>a.length===4&&a.every((r,i)=>+r[0]===t+i*H)).map(([t,a])=>[t,a[0][1],Math.max(...a.map(r=>+r[2])),Math.min(...a.map(r=>+r[3])),a[3][4],a.reduce((s,r)=>s+ +r[5],0),t+4*H-1]);}
async function get(tools,s,spot=false){
 const n=spot?1000:1250,p=spot?5:4,K=spot?tools.mcp__Binance__get_spot_kline_candlestick_data:tools.mcp__Binance__get_futures_usds_kline_candlestick_data;
 const out=await Promise.all(Array.from({length:p},(_,i)=>K({symbol:s,interval:"1h",limit:n,endTime:cut-i*n*H-1})));
 let a=out.flatMap(r=>{const x=r.structuredContent?.result;if(!Array.isArray(x))throw Error("Missing "+s+" "+JSON.stringify(r).slice(0,180));return x}).sort((a,b)=>+a[0]-+b[0]);
 a=a.filter((r,i)=>+r[6]<cut&&(!i||+r[0]!==+a[i-1][0]));
 if(a.length<4800||+a[0][0]>from-400*H||+a.at(-1)[0]!==cut-H||a.some((r,i)=>i&&+r[0]-+a[i-1][0]!==H))throw Error("Incomplete "+s+" "+a.length);
 if(a.some(r=>[0,1,2,3,4,5,6].some(k=>!Number.isFinite(+r[k]))||+r[4]<=0||+r[2]<Math.max(+r[1],+r[4],+r[3])||+r[3]>Math.min(+r[1],+r[4])))throw Error("Invalid candles "+s);
 return a;
}
function candidates(h,f,bh,bf,tick,minqty){
 const F=new Map(f.map(x=>[x.t,x])),B4=new Map(bf.map(x=>[x.t,x])),B1=new Map(bh.map(x=>[x.t,x]));
 const hi=(i,n)=>Math.max(...h.slice(i-n+1,i+1).map(x=>x.h)),lo=(i,n)=>Math.min(...h.slice(i-n+1,i+1).map(x=>x.l));
 function context(i){let t=Math.floor(h[i].t/(4*H))*4*H-4*H;return [F.get(t),F.get(t-12*H),B4.get(t),B1.get(h[i].t)]}
 let out=[],rawCounts=Object.fromEntries(ALL.map(m=>[m,0])),rejected=Object.fromEntries(ALL.map(m=>[m,0]));
 for(let i=100;i<h.length-1;i++){
 const b=h[i],p=h[i-1],c=b.c,a=b.atr,r=b.rsi;if(b.end+1<from||a<=0)continue;
 const [q,qo,bt,bc]=context(i);if(!q||!qo||!bt||!bc)continue;
 const hist=h.slice(i-48,i),path=hist.reduce((s,x,k)=>s+Math.abs(x.c-h[i-48+k-1].c),0),er=Math.abs(p.c-h[i-49].c)/Math.max(path,1e-30),wick=hist.reduce((s,x)=>s+1-Math.abs(x.c-x.o)/Math.max(x.h-x.l,tick),0)/48;
 const compact=hi(i-1,12)-lo(i-1,12)<=3*p.atr,reg=compact?"SIKISMA":er>=.28&&p.adx>=20?"TREND":wick>=.58?"IGNELI":"YATAY";
 const vr=b.v/Math.max(b.vol,1e-30),rng=Math.max(b.h-b.l,tick);
 for(const d of [1,-1]){
 const L=d===1,loc=L?(c-b.l)/rng:(b.h-c)/rng,htfd=d*(q.c-q.e50)>0,trend4=htfd&&d*(q.e50-qo.e50)>0,market=d*(bt.c-bt.e50)>0,safe=d*(bc.c-bc.o)>=-.6*bc.atr,btc1ok=d*(bc.c-bc.e20)>0,body=d*(c-b.o)>0,ext=d*(c-b.e20)/a,near=ext>=0&&ext<=1.2,quality=body&&loc>=.65&&rng<=2*a&&vr>=.85&&r>=35&&r<=65&&safe,confirm=L?c>p.h:c<p.l;
 const touch=L?lo(i-1,3)<=p.e20+.2*a&&lo(i-1,3)>=p.e50-.6*a:hi(i-1,3)>=p.e20-.2*a&&hi(i-1,3)<=p.e50+.6*a;
 const pull=trend4&&market&&d*(b.e20-b.e50)>0&&d*(b.e20-h[i-3].e20)>0&&touch&&near&&quality&&confirm&&d*(r-p.rsi)>0;
 const lvl=L?lo(i-2,12):hi(i-2,12),sweep=L?p.l<lvl&&lvl<p.c&&p.c-p.l>=.55*(p.h-p.l):p.h>lvl&&lvl>p.c&&p.h-p.c>=.55*(p.h-p.l);
 const reversal=sweep&&quality&&confirm&&d*(r-p.rsi)>0&&ext>=-.5&&ext<=1.3&&d*(q.c-q.e50)>=-q.atr&&btc1ok;
 let retest=false;
 for(let k=i-1;k>=i-6;k--){
 const x=h[k],z=h[k-1],[kq,kqo,kbt]=context(k);if(!kq||!kqo||!kbt)continue;
 const ka=x.atr,kr=Math.max(x.h-x.l,tick),level=L?hi(k-1,12):lo(k-1,12),tight=hi(k-1,12)-lo(k-1,12)<=4.5*z.atr,strong=L?(x.c-x.l)/kr:(x.h-x.c)/kr;
 const armed=tight&&d*(kq.c-kq.e50)>0&&d*(kq.e50-kqo.e50)>0&&d*(kbt.c-kbt.e50)>0&&d*(x.c-x.o)>0&&strong>=.7&&x.v>=x.vol*1.3&&kr<=2.5*ka&&d*(x.c-level)>0;
 if(!armed)continue;
 const invalid=h.slice(k+1,i).some(y=>d*(y.c-level)<-.5*y.atr),touched=L?b.l<=level+.25*a&&c>level:b.h>=level-.25*a&&c<level;
 if(!invalid&&touched&&quality&&near&&trend4&&market){retest=true;break;}
 }
 const momentum=trend4&&market&&body&&loc>=.75&&rng<=2*a&&vr>=1.2&&ext>=.15&&ext<=1.2&&(L?r>=50&&r<=68:r>=32&&r<=50)&&b.adx>=23&&safe&&(L?c>hi(i-1,8):c<lo(i-1,8));
 const rangelevel=L?lo(i-1,20):hi(i-1,20),rangehit=L?b.l<=rangelevel+.2*a&&c>rangelevel:b.h>=rangelevel-.2*a&&c<rangelevel;
 const range_rev=er<=.23&&b.adx<=22&&rangehit&&body&&loc>=.7&&rng<=2*a&&vr>=1&&safe&&(L?r<45&&r>p.rsi:r>55&&r<p.rsi)&&d*(q.c-q.e50)>=-q.atr&&btc1ok;
 // Predeclared research variations, not enabled on production F2.
 const sweep_confirm=reversal&&htfd&&market&&d*(b.dp-b.dm)>0&&ext>=0&&vr>=1;
 const reclaim=trend4&&market&&quality&&btc1ok&&d*(b.e50-h[i-5].e50)>0&&d*(p.c-p.e50)<=0&&d*(c-b.e50)>0&&h.slice(i-4,i).filter(x=>d*(x.c-x.e50)<=0).length>=3&&Math.abs(c-b.e50)<=a&&confirm&&d*(r-p.rsi)>0;
 const ignition=hi(i-1,6)-lo(i-1,6)<=2.5*p.atr&&htfd&&market&&quality&&loc>=.75&&vr>=1.4&&ext>=0&&ext<=1.4&&(L?c>hi(i-1,6):c<lo(i-1,6))&&btc1ok;
 const trig=[pull,reversal,retest,momentum,range_rev,sweep_confirm,reclaim,ignition];
 const stop=L?lo(i,4)-.25*a:hi(i,4)+.25*a,dist=d*(c-stop),qty=dist>0?Math.min(165/c,4/dist):0,risk=qty*dist,next=h[i+1].o;
 const validRisk=dist>2*tick&&dist<=3.5*a&&dist/c<=.045&&qty>=minqty&&risk*2.125-.165>=2;
 const validGap=d*(next-c)<=.35*dist&&d*(next-c)>=-.5*dist;
 const selected=[];
 for(let j=0;j<ALL.length;j++){if(!trig[j])continue;let m=ALL[j];rawCounts[m]++;
 const preferred=(m==="PULLBACK"&&reg==="TREND")||((m==="SWEEP"||m==="SWEEP_CONFIRM")&&reg==="IGNELI")||((m==="RETEST"||m==="IGNITION")&&reg==="SIKISMA")||((m==="MOMENTUM"||m==="RECLAIM")&&reg==="TREND")||(m==="RANGE"&&reg==="YATAY");
 const score=25+15*htfd+10*market+10*(d*(b.dp-b.dm)>0)+10*(vr>=1)+10*(ext>=0&&ext<=1)+10*(loc>=.7)+5*btc1ok+5*preferred;
 if(!validRisk||!validGap||score<65){rejected[m]++;continue}selected.push([j,score]);
 }
 if(!selected.length)continue;
 const t=h[i+1].t;if(t<from||t>=cut)continue;
 // Each signal is simulated independently, then the execution scheduler enforces
 // one open trade per coin; training outcome truncated at validation boundary.
 const boundary=t<split?split:cut,entry=next*(1+d*slip),tp1=c+d*dist*1.25,tp2=c+d*dist*3;
 let sl=stop,rem=1,pnl=-qty*entry*fee,hit1=false,hit2=false,x=i+1,closeNext=false;
 function fill(px,share){let fillpx=px*(1-d*slip);pnl+=qty*share*(d*(fillpx-entry)-fillpx*fee);rem-=share;}
 for(;x<h.length&&h[x].t<boundary;x++){
 const y=h[x];
 if(closeNext){fill(y.o,rem);break}
 if(L?y.l<=sl:y.h>=sl){fill(L?Math.min(y.o,sl):Math.max(y.o,sl),rem);break}
 if(!hit1&&(L?y.h>=tp1:y.l<=tp1)){hit1=true;fill(tp1,.5)}
 if(L?y.h>=tp2:y.l<=tp2){hit2=true;fill(tp2,rem);break}
 if(hit1){let be=entry*(1+d*.001);if(d*(tp2-be)>0)sl=L?Math.max(sl,be):Math.min(sl,be)}
 let rev=L?y.e20<y.e50&&y.c<y.e50:y.e20>y.e50&&y.c>y.e50;
 if(x-(i+1)>=72||rev)closeNext=true;
 if(x+1>=h.length||h[x+1].t>=boundary){fill(y.c,rem);break}
 }
 if(rem>1e-8)throw Error("Unclosed outcome");
 out.push([t,h[x].end,d,+pnl.toFixed(6),+risk.toFixed(6),hit1?1:0,hit2?1:0,selected,reg]);
 }
 }
 return {out,rawCounts,rejected};
}
async function batch(tools,syms){
 const [btc,info]=await Promise.all([get(tools,"BTCUSDT",true),tools.mcp__Binance__get_futures_usds_exchange_information({})]);
 const bh=indicators(btc),bf=indicators(agg(btc)),spec=info.structuredContent?.symbols;
 if(!Array.isArray(spec))throw Error("Exchange specs missing");
 let results={},errors=[];
 for(let s of syms){try{let z=spec.find(x=>x.symbol===s&&x.contractType==="PERPETUAL"&&x.quoteAsset==="USDT");if(!z)throw Error("Not perpetual");
 let tick=+z.filters.find(x=>x.filterType==="PRICE_FILTER").tickSize,minqty=+z.filters.find(x=>x.filterType==="LOT_SIZE").minQty;
 if(!(tick>0&&minqty>0))throw Error("Missing lot/tick");
 let raw=await get(tools,s),h=indicators(raw),f=indicators(agg(raw));let r=candidates(h,f,bh,bf,tick,minqty);
 results[s]={...r,tick,minqty,first:raw[0][0],count:raw.length};
 }catch(e){errors.push([s,String(e)])}}
 return {from,cut,split,BASE,EXTRA,results,errors};
}
return batch;
