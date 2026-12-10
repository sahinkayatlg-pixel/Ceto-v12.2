/* V17 clean research, no orders. All signal features closed before execution.
 * 4h BTC and coin structure, 1h setup, 15m trigger/exit. */
const Q=900000,H=4*Q,START=Date.parse("2026-06-01T00:00:00Z"),END=Date.parse("2026-09-01T00:00:00Z"),SPLIT=Date.parse("2026-08-01T00:00:00Z"),N=(END-START)/Q,CUT=(SPLIT-START)/Q;
const CONFIG=[{name:"strict",touch:.35,vol:1.15,rr:1.0,wick:.33},{name:"balanced",touch:.55,vol:.9,rr:.8,wick:.25},{name:"reversal",touch:.65,vol:.8,rr:.7,wick:.38},{name:"volume",touch:.55,vol:1.5,rr:.8,wick:.2}];
const mean=a=>a.reduce((s,x)=>s+x,0)/a.length;
const med=a=>{let x=[...a].sort((a,b)=>a-b);return x[Math.floor(x.length/2)]};
function parse(raw){let a=raw.filter(x=>Array.isArray(x)&&x[0]>=START&&x[0]<END).map(x=>[x[0],...x.slice(1,6).map(Number),Number(x[7]),Number(x[8]),Number(x[10])]);if(a.length!==N||a.some((x,i)=>x[0]!==START+i*Q||!x.slice(1).every(Number.isFinite)||x[3]<=0))throw Error("coverage "+a.length+"/"+N);return a}
async function load(s,page){let a=[];for(let i=0;i<N;i+=1500)a.push(...await page(s,START+i*Q));return parse(a)}
function agg(a,n){let out=[];for(let i=0;i+n<=a.length;i+=n){let z=a.slice(i,i+n);out.push([z[0][0],z[0][1],Math.max(...z.map(x=>x[2])),Math.min(...z.map(x=>x[3])),z.at(-1)[4],...([5,6,7,8].map(k=>z.reduce((s,x)=>s+x[k],0)))])}return out}
function ema(a,n){let v=a[0];for(const x of a.slice(1))v+=(x-v)*2/(n+1);return v}
function atr(a,i,n=14){return mean(a.slice(i-n+1,i+1).map((x,k)=>{let p=a[i-n+k][4];return Math.max(x[2]-x[3],Math.abs(x[2]-p),Math.abs(x[3]-p))}))}
function piv(a,i,look=100){let p=[];for(let j=Math.max(2,i-look);j<=i-2;j++){let z=a[j],ns=[a[j-2],a[j-1],a[j+1],a[j+2]];if(ns.every(x=>x[2]<z[2]))p.push({v:z[2],kind:"H",age:i-j});if(ns.every(x=>x[3]>z[3]))p.push({v:z[3],kind:"L",age:i-j})}return p}
function regime(a,i){if(i<48)return 0;let c=a.slice(i-47,i+1).map(x=>x[4]),f=ema(c,10),s=ema(c,26),A=atr(a,i),p=piv(a,i,32),hs=p.filter(x=>x.kind==="H").slice(-2),ls=p.filter(x=>x.kind==="L").slice(-2);let structure=hs.length===2&&ls.length===2?(hs[1].v>hs[0].v&&ls[1].v>ls[0].v?1:hs[1].v<hs[0].v&&ls[1].v<ls[0].v?-1:0):0;return f-s>.30*A&&c.at(-1)>s&&structure!==-1?1:s-f>.30*A&&c.at(-1)<s&&structure!==1?-1:0}
function corr(a,b,i){let x=[],y=[];for(let j=i-71;j<=i;j++){x.push(Math.log(a[j][4]/a[j-1][4]));y.push(Math.log(b[j]/b[j-1]))}let m=mean(x),n=mean(y),v=mean(y.map(z=>(z-n)**2)),u=mean(x.map(z=>(z-m)**2)),co=mean(x.map((z,j)=>(z-m)*(y[j]-n)));return [co/Math.sqrt(u*v||1),co/(v||1)]}
function clusters(p,A){let out=[];for(const x of p.sort((a,b)=>a.v-b.v)){let z=out.at(-1);if(z&&Math.abs(x.v-z.v)<=.30*A){z.sum+=x.v*x.w;z.w+=x.w;z.v=z.sum/z.w;z.n++;z.lo=Math.min(z.lo,x.v);z.hi=Math.max(z.hi,x.v)}else out.push({v:x.v,sum:x.v*x.w,w:x.w,n:1,lo:x.v,hi:x.v})}return out}
function btcState(a){let h=agg(a,4),f=agg(a,16);return {close:h.map(x=>x[4]),reg:f.map((x,i)=>regime(f,i))}}
function build(a,b){let h=agg(a,4),f=agg(a,16),hour=h.map((x,i)=>{let k=Math.floor((i+1)/4)-1;if(i<200||k<48)return null;let A=atr(h,i),r=regime(f,k),br=b.reg[k],p=x[4],[co,beta]=corr(h,b.close,i),rs=Math.log(p/h[i-12][4])-beta*Math.log(b.close[i]/b.close[i-12]);let rel=co>=.65?"parallel":Math.abs(co)<.4?"divergent":"mixed";
let eff=rel==="parallel"?br:r;if(rel==="parallel"&&r!==0&&br!==0&&r!==br)return null;if(rel==="divergent"&&eff&&eff*rs<0)return null;
let pts=[...piv(h,i,96).map(z=>({...z,w:1})),...piv(f,k,45).map(z=>({...z,w:3}))];let zones=clusters(pts,A);let old=h.slice(i-24,i);let top=Math.max(...old.map(z=>z[2])),bot=Math.min(...old.map(z=>z[3]));let body=(p-x[1])/A,span=x[2]-x[3],lowW=span?(Math.min(p,x[1])-x[3])/span:0,highW=span?(x[2]-Math.max(p,x[1]))/span:0;let e9=ema(h.slice(i-35,i+1).map(z=>z[4]),9);let vol=x[6]/Math.max(1,med(old.map(z=>z[6])));let candidates=[];
for(let d of [1,-1]){if(eff&&d!==eff)continue;let levels=zones.filter(z=>d*(p-z.v)>0&&d*(p-z.v)<1.6*A).sort((a,b)=>d*(b.v-a.v));let z=levels[0];if(!z)continue;let edge=d>0?x[3]:x[2],wick=d>0?lowW:highW;let swept=d*(edge-z.v)<0&&d*(p-z.v)>0;let touch=Math.abs(edge-z.v)/A;let trend=eff!==0;let outer=d>0?bot:top;let inRange=Math.abs(z.v-outer)<1.2*A&&top-bot>2.2*A;if(!trend&&!inRange)continue;let slope=d*(p-e9);if(trend&&slope<-.65*A)continue;if(d*body<-.10)continue;
candidates.push({d,eff,br,r,rel,rs,A,z,edge,wick,swept,touch,vol,zones,score:45+Math.min(18,z.w*3)+Math.min(15,wick*25)+Math.min(12,vol*4)+8*(swept)+5*(rel==="divergent"&&d*rs>0),setup:trend?"trend-retest":"range-sweep"})}return candidates});return hour}
function run(a,b,c,lo,hi){let h=build(a,b),tr=[],alerts=[];let last=-1,al=-100;for(let i=Math.max(lo,804);i<hi-100;i++){let x=a[i],A=atr(a,i);let prior=a.slice(i-48,i),vol=x[6]/Math.max(1,med(prior.map(z=>z[6]))),cnt=x[7]/Math.max(1,med(prior.map(z=>z[7]))),buy=x[8]/Math.max(1,x[6]);if(i-al>=16&&vol>=3&&cnt>=2&&Math.abs(buy-.5)>=.12){alerts.push({t:i,d:buy>.5?1:-1,vol,cnt,buy});al=i}
if(i<=last)continue;let k=Math.floor((i+1)/4)-1;if(k<0||!h[k])continue;let since=i-(k*4+3);if(since<0||since>3)continue;let z=h[k].filter(z=>z.vol>=c.vol&&z.touch<=c.touch&&z.wick>=c.wick&&(z.eff!==0||z.swept||z.wick>=.45)).sort((a,b)=>b.score-a.score)[0];if(!z)continue;let d=z.d,p=x[4];if(d*(p-x[1])<=.06*A||d*(p-a[i-1][4])<0||d*(p-z.z.v)<=0||d*(p-z.z.v)>1.25*z.A)continue;let e=a[i+1][1];if(Math.abs(e-p)>.6*A)continue;let sl=(d>0?Math.min(z.z.lo,z.edge):Math.max(z.z.hi,z.edge))-d*.2*z.A;let risk=d*(e-sl);if(risk<=.35*A||risk/e>.04)continue;
let opp=z.zones.filter(y=>d*(y.v-e)>0&&y.w>=2).sort((a,b)=>d*(a.v-b.v));let target=opp[0];if(!target)continue;let tp=(d>0?target.lo:target.hi)-d*.1*z.A;let reward=d*(tp-e);if(reward/risk<c.rr||reward/e<.0035)continue;
let j=i+1,out=null,why="TIME";for(;j<=Math.min(i+96,hi-1);j++){let y=a[j];if(d*(y[1]-sl)<=0){out=y[1];why="SL";break}if(d*(y[1]-tp)>=0){out=tp;why="TP";break}if(d*((d>0?y[3]:y[2])-sl)<=0){out=sl;why="SL";break}if(d*((d>0?y[2]:y[3])-tp)>=0){out=tp;why="TP";break}}if(out===null){j--;out=a[j][4]}let net=d*(out*(1-d*.0002)-e*(1+d*.0002))/e-.0005*(1+out/e);tr.push({t:i+1,j,d,reg:z.eff,btc:z.br,rel:z.rel,score:Math.round(z.score),net,risk:risk/e+.0014,why,vol:Math.round(vol*100)/100});last=j}
return {tr,alerts}}
function analyze(s,a,b){let train=[],hold=[];for(let c of CONFIG){train.push(run(a,b,c,0,CUT));hold.push(run(a,b,c,CUT,N))}return {s,n:a.length,train,hold}}
function stat(a){let w=a.filter(x=>x.net>0).length,n=a.length;return {n,w,win:n?100*w/n:null,meanNet:n?100*mean(a.map(x=>x.net)):null}}
function portfolio(a){let sorted=a.sort((a,b)=>a.t-b.t||b.score-a.score),open=[],cash=1,peak=1,dd=0,done=[];function settle(t){open.sort((a,b)=>a.j-b.j);while(open.length&&open[0].j<t){let x=open.shift();cash+=x.alloc*x.net;peak=Math.max(peak,cash);dd=Math.max(dd,(peak-cash)/peak);done.push(x)}}for(let x of sorted){settle(x.t);if(open.length>=4||open.some(y=>y.s===x.s))continue;let alloc=Math.min(.25*cash,.005*cash/x.risk,Math.max(0,cash-open.reduce((s,y)=>s+y.alloc,0)));if(alloc<=0)continue;open.push({...x,alloc})}settle(Infinity);return {...stat(done),ret:100*(cash-1),ddClosed:100*dd,daysWithSignals:new Set(done.map(x=>Math.floor(x.t/96))).size,avgDaily:done.length/30}}
function summarize(rows){let regs=[1,0,-1],picks=regs.map(reg=>{let x=CONFIG.map((c,k)=>{let tr=rows.flatMap(r=>r.train[k].tr.filter(x=>x.reg===reg));let st=stat(tr);return {k,c,...st}}).filter(x=>x.n>=20&&x.meanNet>0).sort((a,b)=>b.win-a.win||b.meanNet-a.meanNet);return {reg,pick:x[0]??null}});let test=[];for(let {reg,pick} of picks){if(pick)for(let r of rows)test.push(...r.hold[pick.k].tr.filter(x=>x.reg===reg).map(x=>({...x,s:r.s})))}return {picks,hold:stat(test),portfolio:portfolio(test),groups:Object.fromEntries(["parallel","mixed","divergent"].map(g=>[g,stat(test.filter(x=>x.rel===g))])),regimes:regs.map(reg=>({reg,...stat(test.filter(x=>x.reg===reg))})),alerts:rows.reduce((n,r)=>n+r.hold[0].alerts.length,0),coins:rows.map(x=>x.s)}}
// V18 conditional filter, closed 15m bars, no look-ahead.
function flow(a,i,d){const z=a[i],w=a.slice(i-15,i+1),v=a.slice(i-47,i+1),prev=a.slice(i-48,i);
const sum=(x,k)=>x.reduce((s,z)=>s+z[k],0);
const delta=x=>(2*x[8]-x[6]);
const cvd=w.reduce((s,x)=>s+delta(x),0)/Math.max(1,sum(w,6));
const short=w.slice(-4).reduce((s,x)=>s+delta(x),0)/Math.max(1,sum(w.slice(-4),6));
const vwap=sum(v,6)/Math.max(1e-12,sum(v,5));
const relvol=z[6]/Math.max(1,med(prev.map(x=>x[6])));
const trades=z[7]/Math.max(1,med(prev.map(x=>x[7])));
const A=atr(a,i),p=z[4],old=a.slice(i-12,i-1);
const bos=d>0?p>Math.max(...old.map(x=>x[2])):p<Math.min(...old.map(x=>x[3]));
const align=d*(p-vwap)>0;
const cvdOk=d*cvd>0&&d*short>.015;
const absorb=d*short<-.025&&d*(z[4]-z[1])>.15*A;
const lo=Math.min(...v.map(x=>x[3])),hi=Math.max(...v.map(x=>x[2])),bins=Array(16).fill(0);
for(const x of v){const k=Math.min(15,Math.max(0,Math.floor(16*((x[2]+x[3]+x[4])/3-lo)/Math.max(1e-12,hi-lo))));bins[k]+=x[6]}
const poc=lo+(bins.indexOf(Math.max(...bins))+.5)*(hi-lo)/16;
return {cvd,short,vwap,relvol,trades,bos,align,cvdOk,absorb,poc,nearPoc:Math.abs(p-poc)<A,distance:d*(p-vwap)/A};}
const FILTERS=[{name:"CVD",pass:(f,t)=>f.cvdOk},{name:"CVD+VWAP",pass:(f,t)=>f.cvdOk&&f.align},{name:"CVD+volume",pass:(f,t)=>f.cvdOk&&f.relvol>=1.25},{name:"BOS+flow",pass:(f,t)=>f.bos&&f.cvdOk},{name:"absorption",pass:(f,t)=>f.absorb&&t.reg===0},{name:"regime flow",pass:(f,t)=>t.reg===0?f.absorb||f.cvdOk&&f.distance<1.5:f.cvdOk&&f.align},{name:"volume profile proxy",pass:(f,t)=>f.cvdOk&&!f.nearPoc&&f.relvol>=1},{name:"volume+trades",pass:(f,t)=>f.relvol>=1.5&&f.trades>=1.2}];
function enrich(a,r){return {s:r.s,train:r.train.map(y=>y.tr.map(t=>({...t,f:flow(a,t.t-1,t.d)}))),hold:r.hold.map(y=>y.tr.map(t=>({...t,f:flow(a,t.t-1,t.d)})))}}
function live(a,b){let i=a.length-1,x=a[i],p=x[4],A=atr(a,i),h=build(a,b),k=Math.floor((i+1)/4)-1,c=CONFIG[3];let z=(h[k]||[]).filter(z=>z.vol>=c.vol&&z.touch<=c.touch&&z.wick>=c.wick&&(z.eff!==0||z.swept||z.wick>=.45)).sort((a,b)=>b.score-a.score)[0];let f=flow(a,i,x[4]>=x[1]?1:-1),v=a.slice(i-48,i),buy=x[8]/Math.max(1,x[6]);let alert=f.relvol>=3&&f.trades>=2&&Math.abs(buy-.5)>=.12;let base={alert,volume:f.relvol,trades:f.trades,buy,price:p,time:x[0]+Q,btc:b.reg[Math.floor((i+1)/16)-1]??0};if(!z)return base;let d=z.d;f=flow(a,i,d);if(d*(p-x[1])<=.06*A||d*(p-a[i-1][4])<0||d*(p-z.z.v)<=0||d*(p-z.z.v)>1.25*z.A)return base;let sl=(d>0?Math.min(z.z.lo,z.edge):Math.max(z.z.hi,z.edge))-d*.2*z.A,risk=d*(p-sl);if(risk<=.35*A||risk/p>.04)return base;let opp=z.zones.filter(y=>d*(y.v-p)>0&&y.w>=2).sort((a,b)=>d*(a.v-b.v));if(!opp.length)return base;let tp=(d>0?opp[0].lo:opp[0].hi)-d*.1*z.A,reward=d*(tp-p);if(reward/risk<c.rr||reward/p<.0035)return base;let t={reg:z.eff,d};let passed=FILTERS.filter(filt=>filt.pass(f,t)).map(x=>x.name);return {...base,candidate:{d,reg:z.eff,rel:z.rel,entry:p,sl,tp,rr:reward/risk,cvd:f.cvd,vwap:f.vwap,poc:f.poc,filters:passed,score:Math.round(z.score),qualified:passed.includes("regime flow")}}}

// V18.1: character-first experimental router, closed candles only.
function adaptiveContext(a,btc){return {a,h:agg(a,4),f:agg(a,16),b:btcState(btc)}}
function adaptiveAt(ctx,i){
 const {a,h,f,b}=ctx,x=a[i],p=x[4],A=atr(a,i),k=Math.floor((i+1)/4)-1,j=Math.floor((i+1)/16)-1;
 if(k<200||j<48)return null;
 const ch=h[k],AH=atr(h,k),br=b.reg[j],cr=regime(f,j),[co,beta]=corr(h,b.close,k),rs=Math.log(ch[4]/h[k-12][4])-beta*Math.log(b.close[k]/b.close[k-12]);
 const rel=co>=.65?"parallel":co<=-.4?"inverse":Math.abs(co)<.4?"divergent":"mixed";
 const flow0=flow(a,i,1),buy=x[8]/Math.max(1,x[6]);
 const alert=flow0.relvol>=3&&flow0.trades>=2&&Math.abs(buy-.5)>=.12;
 const base={price:p,time:x[0]+Q,btc:br,coin:cr,rel,correlation:co,relative:rs,volume:flow0.relvol,trades:flow0.trades,buy,alert,character:"BELİRSİZ",reason:"Piyasa yönü teyit edilmedi"};
 if(!Number.isFinite(A)||A<=0||!Number.isFinite(AH)||AH<=0)return base;
 if(rel==="parallel"&&br!==0&&cr!==br)return {...base,reason:"BTC ve coin yapısı uyuşmuyor"};
 const eff=cr,character=eff===1?"YÜKSELİŞ":eff===-1?"DÜŞÜŞ":"YATAY";
 const regimeBase={...base,character,reg:eff,reason:"Yapısal giriş bekleniyor"};
 const hh=h.slice(k-24,k),top=Math.max(...hh.map(z=>z[2])),bot=Math.min(...hh.map(z=>z[3]));
 const zones=clusters([...piv(h,k,96).map(z=>({...z,w:1})),...piv(f,j,45).map(z=>({...z,w:3}))],AH);
 const e9=ema(h.slice(k-35,k+1).map(z=>z[4]),9),e21=ema(h.slice(k-47,k+1).map(z=>z[4]),21);
 const hourVol=ch[6]/Math.max(1,med(hh.map(z=>z[6])));
 const recent=a.slice(i-3,i+1),low=Math.min(...recent.map(z=>z[3])),high=Math.max(...recent.map(z=>z[2]));
 const old=a.slice(i-12,i-2),oldH=Math.max(...old.map(z=>z[2])),oldL=Math.min(...old.map(z=>z[3]));
 const candidates=[];
 for(const d of eff?[eff]:[1,-1]){
   if(rel==="divergent"&&eff&&d*rs<0)continue;
   const ff=flow(a,i,d),body=d*(p-x[1]),edge=d>0?low:high,he=d>0?ch[3]:ch[2];
   if(body<.06*A||d*(p-a[i-1][4])<0)continue;
   const supports=zones.filter(z=>d*(p-z.v)>0&&d*(p-z.v)<=1.35*AH).sort((a,b)=>d*(b.v-a.v));
   let z=supports.find(z=>Math.abs(edge-z.v)<=.55*AH&&Math.abs(he-z.v)<=1.0*AH);
   if(!z)continue;
   let method="";
   if(eff!==0){
     if(d*(e9-e21)<-.1*AH||d*(ch[4]-e21)<-.4*AH||hourVol<.9||!ff.cvdOk||!ff.align)continue;
     const reclaim=d*(edge-z.v)<=.35*AH&&d*(p-z.v)>.08*A;
     const retest=d*(p-(d>0?oldH:oldL))>0||d*(p-ch[4])>=.05*A;
     if(!reclaim||!retest)continue;
     method=d>0?"Destek retesti LONG":"Direnç retesti SHORT";
   }else{
     const outer=d>0?bot:top;
     if(top-bot<2.5*AH||Math.abs(z.v-outer)>1.1*AH||d*(edge-z.v)>=0||d*(p-z.v)<=.08*A)continue;
     if(!(ff.absorb||ff.cvdOk)||ff.distance>1.8||hourVol<.8)continue;
     method=d>0?"Yatay dip süpürmesi LONG":"Yatay tepe süpürmesi SHORT";
   }
   const sl=(d>0?Math.min(z.lo,edge,he):Math.max(z.hi,edge,he))-d*.18*AH;
   const risk=d*(p-sl);if(risk<.5*A||risk/p>.04)continue;
   const opp=zones.filter(y=>y.w>=2&&d*(y.v-p)>0).sort((a,b)=>d*(a.v-b.v));
   if(!opp.length)continue;
   const tp=(d>0?opp[0].lo:opp[0].hi)-d*.1*AH,reward=d*(tp-p);
   if(reward/risk<(eff===0?.8:1)||reward/p<.004)continue;
   candidates.push({d,reg:eff,rel,entry:p,sl,tp,rr:reward/risk,cvd:ff.cvd,vwap:ff.vwap,method,qualified:true,score:Math.min(100,Math.round(45+Math.min(20,z.w*4)+Math.min(15,hourVol*5)+12*Number(ff.cvdOk)+8*Number(ff.absorb))),filters:[ff.cvdOk?"CVD teyidi":"Emilim",ff.align?"VWAP yön uyumu":"VWAP dönüş bölgesi"]})
 }
 const c=candidates.sort((a,b)=>b.score-a.score||b.rr-a.rr)[0];
 return c?{...regimeBase,candidate:c,reason:c.method}:regimeBase
}
function adaptiveLive(a,btc){return adaptiveAt(adaptiveContext(a,btc),a.length-1)}
function adaptiveReplay(a,btc,cut){const ctx=adaptiveContext(a,btc),tr=[];let last=-1,alerts=0;for(let i=Math.max(804,cut);i<a.length-97;i++){const r=adaptiveAt(ctx,i);if(!r)continue;if(r.alert)alerts++;if(i<=last||!r.candidate)continue;const c=r.candidate,d=c.d,e=a[i+1][1],risk=d*(e-c.sl),reward=d*(c.tp-e);if(risk<=0||reward<=0||reward/risk<(c.reg===0?.8:1)||Math.abs(e-c.entry)>.6*atr(a,i))continue;let j=i+1,out=null,why="TIME";for(;j<=i+96;j++){const x=a[j];if(d*(x[1]-c.sl)<=0){out=x[1];why="SL";break}if(d*(x[1]-c.tp)>=0){out=c.tp;why="TP";break}if(d*((d>0?x[3]:x[2])-c.sl)<=0){out=c.sl;why="SL";break}if(d*((d>0?x[2]:x[3])-c.tp)>=0){out=c.tp;why="TP";break}}if(out===null){j--;out=a[j][4]}let net=d*(out*(1-d*.0002)-e*(1+d*.0002))/e-.0005*(1+out/e);tr.push({t:a[i+1][0],end:a[j][0]+Q,reg:c.reg,rel:c.rel,net,risk:risk/e+.0014,why,score:c.score});last=j}return {tr,alerts}}

/* Character-first discovery. Predeclared rules; no test-based selection.
   Per symbol and setup only one position at once. 15m next open;
   confirmed structure only; stop-first if both touched. */
const SETUPS=["retest","sweep","breakout","failed_break"];
const VARS=["balanced","flow","volume","tight_target"];
function levelsAt(a,btc){
 const h=agg(a,4),f=agg(a,16),bs=btcState(btc);
 return h.map((x,k)=>{
 const j=Math.floor((k+1)/4)-1;if(k<200||j<48)return null;
 const A=atr(h,k);if(!A)return null;const cr=regime(f,j),br=bs.reg[j],[co,beta]=corr(h,bs.close,k);
 const rel=co>=.65?"parallel":co<=-.4?"inverse":Math.abs(co)<.4?"divergent":"mixed";
 const p=x[4],rs=Math.log(p/h[k-12][4])-beta*Math.log(bs.close[k]/bs.close[k-12]);
 const z=clusters([...piv(h,k,96).map(z=>({...z,w:1})),...piv(f,j,45).map(z=>({...z,w:3}))],A);
 const top=Math.max(...h.slice(k-24,k).map(z=>z[2])),bot=Math.min(...h.slice(k-24,k).map(z=>z[3]));
 return {A,cr,br,rel,rs,z,top,bot,ema:ema(h.slice(k-35,k+1).map(x=>x[4]),9)};
 });
}
function discovery(a,btc){
 const h=levelsAt(a,btc), tr=[],last=new Map(),split=(SPLIT-START)/Q;
 for(let i=804;i<a.length-97;i++){
  if(i<split&&i>=split-97)continue;
  const k=Math.floor((i+1)/4)-1,b=h[k];if(!b)continue;
  const x=a[i],p=x[4],A=atr(a,i),old=a.slice(i-12,i),short=a.slice(i-4,i);
  if(!A||b.rel==="parallel"&&b.br!==0&&b.cr!==b.br)continue;
  const high=Math.max(...old.map(z=>z[2])),low=Math.min(...old.map(z=>z[3]));
  const recentH=Math.max(...short.map(z=>z[2])),recentL=Math.min(...short.map(z=>z[3]));
  const body=x[4]-x[1],span=x[2]-x[3];if(!span)continue;
  for(const d of [-1,1]){
   if(b.cr!==0&&b.cr!==d)continue;if(b.rel==="divergent"&&b.cr&&d*b.rs<0)continue;
   const wick=d>0?(Math.min(x[1],p)-x[3])/span:(x[2]-Math.max(x[1],p))/span;
   const ff=flow(a,i,d),edge=d>0?Math.min(x[3],recentL):Math.max(x[2],recentH);
   const support=b.z.filter(z=>d*(p-z.v)>0&&d*(p-z.v)<1.5*b.A).sort((u,v)=>d*(v.v-u.v));
   const z=support.find(z=>Math.abs(edge-z.v)<.45*b.A);
   if(!z||d*body<.05*A)continue;
   const crossed=d*(edge-z.v)<0&&d*(p-z.v)>.06*A;
   const outer=d>0?b.bot:b.top,rangeEdge=Math.abs(z.v-outer)<1.1*b.A&&b.top-b.bot>2*b.A;
   const brk=d*(p-(d>0?high:low))>0;
   const reclaim=d*(p-(d>0?recentH:recentL))>0;
   const available=[];
   if(b.cr!==0&&d*(p-b.ema)>-.4*b.A&&d*(edge-z.v)<.25*b.A&&(wick>.2||reclaim))available.push("retest");
   if(b.cr===0&&rangeEdge&&crossed&&wick>.28)available.push("sweep");
   if(b.cr!==0&&brk&&d*body>.35*A&&ff.relvol>=1.15)available.push("breakout");
   if(b.cr===0&&rangeEdge&&crossed&&reclaim)available.push("failed_break");
   if(!available.length)continue;
   const e=a[i+1][1],sl=(d>0?Math.min(z.lo,edge):Math.max(z.hi,edge))-d*.2*b.A,risk=d*(e-sl);
   if(risk<.35*A||risk/e>.045||Math.abs(e-p)>.6*A)continue;
   for(const setup of available)for(const variant of VARS){
    if(variant==="flow"&&!ff.cvdOk)continue;
    if(variant==="volume"&&!(ff.relvol>=1.5&&ff.trades>=1.2))continue;
    const target=b.z.filter(y=>d*(y.v-e)>0&&(variant==="tight_target"||y.w>=2)).sort((u,v)=>d*(u.v-v.v))[0];
    if(!target)continue;const tp=(d>0?target.lo:target.hi)-d*.08*b.A,reward=d*(tp-e);
    if(reward/risk<(variant==="tight_target"?.55:.9)||reward/e<.0035)continue;
    const key=[b.cr,setup,variant].join(":");
    if(i<=(last.get(key)??-1))continue;
    const rd=-d,rsl=tp,rtp=sl,rrisk=rd*(e-rsl);
    if(rrisk<=0)continue;
    let j=i+1,out=null,why="TIME";
    for(;j<=i+96;j++){const q=a[j];if(rd*(q[1]-rsl)<=0){out=q[1];why="SL";break}if(rd*(q[1]-rtp)>=0){out=rtp;why="TP";break}if(rd*((rd>0?q[3]:q[2])-rsl)<=0){out=rsl;why="SL";break}if(rd*((rd>0?q[2]:q[3])-rtp)>=0){out=rtp;why="TP";break}}
    if(out===null){j--;out=a[j][4]}
    const net=rd*(out*(1-rd*.0002)-e*(1+rd*.0002))/e-.0005*(1+out/e);
    tr.push({key,t:a[i+1][0],end:a[j][0]+Q,reg:b.cr,rel:b.rel,d:rd,net,risk:rrisk/e+.0014,why});
    last.set(key,j)
   }
  }
 }
 return tr;
}
return {Q,N,START,END,SPLIT,load,discovery};