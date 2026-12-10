/* V16.9 research only. Node 18+, no trading API.
   1h closed signal; 4h BTC regime; next hourly open proxy; no live orders.
   15m execution, funding and exchange slippage not validated. */
const H=3600000, START=Date.parse("2026-09-10T00:00:00Z"), END=Date.parse("2026-12-10T09:00:00Z"), SPLIT=Date.parse("2026-11-10T00:00:00Z");
const N=(END-START)/H, CUT=(SPLIT-START)/H;
const CONFIGS=[{v:.85,rr:.8,mode:"pullback"},{v:1.15,rr:1,mode:"pullback"},{v:1.5,rr:1,mode:"pullback"},{v:1.15,rr:.8,mode:"breakout"},{v:1.15,rr:.8,mode:"sweep"},{v:.85,rr:1.2,mode:"sweep"}];
const REGS=["UP","DOWN","RANGE"];
const mean=a=>a.reduce((s,x)=>s+x,0)/a.length;
function ema(a,n){let x=a[0];for(const y of a.slice(1))x+=(y-x)*2/(n+1);return x}
function ret(a,i,n){return Math.log(a[i][4]/a[i-n][4])}
function parse(raw){const rows=raw.filter(x=>Array.isArray(x)&&x[0]>=START&&x[0]<END).map(x=>[x[0],...x.slice(1,6).map(Number),Number(x[7]),Number(x[10])]);if(rows.length!==N||rows.some((x,j)=>x[0]!==START+j*H||!x.slice(1).every(Number.isFinite)||x[3]<=0))throw Error("Invalid hourly coverage: "+rows.length+"/"+N);return rows}
function features(a,b){return a.map((x,i)=>{if(i<200)return null;const p=x[4],pr=a.slice(i-48,i),A=mean(a.slice(i-13,i+1).map((z,j)=>Math.max(z[2]-z[3],Math.abs(z[2]-a[i-14+j][4]),Math.abs(z[3]-a[i-14+j][4]))));
const e=[],be=[];for(let j=i;j>=i-192;j--)if((a[j][0]+H)%(4*H)===0){e.unshift(a[j][4]);be.unshift(b[j][4])}
const bf=ema(be,8),bs=ema(be,21),ef=ema(e,8),es=ema(e,21);
const reg=bf/bs>1.007&&be.at(-1)>bs?"UP":bf/bs<.993&&be.at(-1)<bs?"DOWN":"RANGE";
const r=[],br=[];for(let j=i-71;j<=i;j++){r.push(ret(a,j,1));br.push(ret(b,j,1))}
const m=mean(r),bm=mean(br),cov=mean(r.map((x,k)=>(x-m)*(br[k]-bm))),va=mean(r.map(x=>(x-m)**2)),vb=mean(br.map(x=>(x-bm)**2));const corr=cov/Math.sqrt(va*vb||1),beta=cov/(vb||1),rs=ret(a,i,12)-beta*ret(b,i,12),vol=x[6]/Math.max(1,mean(pr.slice(-24).map(z=>z[6]))),buy=x[7]/Math.max(1,x[6]);
const lo=[],hi=[];for(let j=i-96;j<=i-2;j++){if(a[j][3]<=a[j-1][3]&&a[j][3]<=a[j-2][3]&&a[j][3]<a[j+1][3]&&a[j][3]<a[j+2][3])lo.push(a[j][3]);if(a[j][2]>=a[j-1][2]&&a[j][2]>=a[j-2][2]&&a[j][2]>a[j+1][2]&&a[j][2]>a[j+2][2])hi.push(a[j][2])}
return {p,A,reg,ef,es,corr,rs,vol,buy,lo,hi,e9:ema(a.slice(i-35,i+1).map(z=>z[4]),9),e21:ema(a.slice(i-63,i+1).map(z=>z[4]),21),l24:Math.min(...pr.slice(-24).map(z=>z[3])),h24:Math.max(...pr.slice(-24).map(z=>z[2]))}
})}
function trade(a,fs,i,c,reg){const f=fs[i],x=a[i];if(!f||f.reg!==reg||f.vol<c.v||!f.A||!a[i+1])return null;const {A,p,e9,e21,ef,es,rs,corr,buy}=f;let d=reg==="UP"?1:reg==="DOWN"?-1:0;const rel=corr>=.65?"parallel":Math.abs(corr)<.4?"divergent":"mixed",imp=(p-x[1])/A;const sup=f.lo.filter(z=>z<p).sort((a,b)=>b-a)[0],res=f.hi.filter(z=>z>p).sort((a,b)=>a-b)[0];
if(reg==="RANGE"){if(c.mode==="breakout"){d=p>f.h24?1:p<f.l24?-1:0;if(!d||d*imp<.4)return null}else{d=Number.isFinite(sup)&&p-sup<1*A&&imp>.12?1:Number.isFinite(res)&&res-p<1*A&&imp<-.12?-1:0;if(!d)return null;if(c.mode==="sweep"&&!(d>0?x[3]<sup:x[2]>res))return null}}
else{if(d*(ef-es)<=0||d*(e9-e21)<=0||d*imp<.1)return null;if(rel==="parallel"&&d*rs<-.008||rel==="divergent"&&d*rs<.003)return null;if(c.mode==="pullback"&&!(d>0?x[3]<=e9+.25*A:x[2]>=e9-.25*A))return null;if(c.mode==="breakout"&&!(d>0?p>f.h24:p<f.l24))return null;if(c.mode==="sweep"&&!(d>0?Number.isFinite(sup)&&x[3]<sup:Number.isFinite(res)&&x[2]>res))return null}
if(d*(buy-.5)<-.04)return null;const entry=a[i+1][1];if(Math.abs(entry-p)>.5*A)return null;
const lows=[...f.lo,x[3]].filter(z=>z<entry).sort((a,b)=>b-a),highs=[...f.hi,x[2]].filter(z=>z>entry).sort((a,b)=>a-b);const level=(d>0?lows:highs).find(z=>Math.abs(entry-z)>=.55*A);if(!level)return null;const sl=level-d*.2*A,risk=Math.abs(entry-sl);const target=(d>0?highs:lows).find(z=>Math.abs(z-entry)>.25*A);if(!target)return null;const tp=target-d*.1*A;if(d*(tp-entry)/risk<c.rr||risk/entry>.045||d*(tp-entry)/entry<.0035)return null;
let out=null,j=i+1,why="TIME";for(;j<=Math.min(i+24,a.length-1);j++){const z=a[j];if(d*(z[1]-sl)<=0){out=z[1];why="SL";break}if(d*(z[1]-tp)>=0){out=tp;why="TP";break}if(d*((d>0?z[3]:z[2])-sl)<=0){out=sl;why="SL";break}if(d*((d>0?z[2]:z[3])-tp)>=0){out=tp;why="TP";break}}
if(out===null){j=Math.min(j-1,a.length-1);out=a[j][4]}const pnl=d*(out*(1-d*.0002)-entry*(1+d*.0002))/entry-.0005*(1+out/entry);return {i,j,pnl:pnl*Math.min(.25,.005/(risk/entry+.0014)),why,rel,spike:f.vol>=2}}
function run(a,fs,c,reg,lo,hi){const out=[];for(let i=lo;i<hi-25;i++){const t=trade(a,fs,i,c,reg);if(t&&t.j<hi){out.push(t);i=t.j}}return out}
function stats(a){return {n:a.length,w:a.filter(t=>t.pnl>0).length,net:100*a.reduce((p,t)=>p+t.pnl,0),gain:100*a.reduce((p,t)=>p+Math.max(t.pnl,0),0),loss:100*a.reduce((p,t)=>p+Math.min(t.pnl,0),0)}}
function analyze(symbol,a,b){const fs=features(a,b);return {symbol,n:a.length,correlation:mean(fs.slice(200,CUT).map(x=>x.corr)),volume:mean(a.slice(0,CUT).map(x=>x[6])),train:REGS.map(reg=>CONFIGS.map(c=>stats(run(a,fs,c,reg,200,CUT)))),hold:REGS.map(reg=>CONFIGS.map(c=>{const t=run(a,fs,c,reg,CUT,N);return {all:stats(t),parallel:stats(t.filter(x=>x.rel==="parallel")),divergent:stats(t.filter(x=>x.rel==="divergent")),mixed:stats(t.filter(x=>x.rel==="mixed")),spike:stats(t.filter(x=>x.spike))}}))}}
function combine(a){return a.reduce((s,x)=>({n:s.n+x.n,w:s.w+x.w,net:s.net+x.net,gain:s.gain+x.gain,loss:s.loss+x.loss}),{n:0,w:0,net:0,gain:0,loss:0})}
function select(rows){const picks=REGS.map((reg,k)=>{const candidates=CONFIGS.map((c,j)=>({j,c,...combine(rows.map(x=>x.train[k][j]))})).filter(x=>x.n>=15).sort((a,b)=>b.net-a.net);return candidates[0]??null});const ranked=rows.map(x=>({symbol:x.symbol,correlation:x.correlation,volume:x.volume,...combine(picks.flatMap((p,k)=>p?[x.train[k][p.j]]:[]))})).sort((a,b)=>b.net-a.net);const selected=ranked.slice(0,10);const included=rows.filter(x=>selected.some(y=>y.symbol===x.symbol));const perReg=picks.map((p,k)=>p?{reg:REGS[k],config:p.c,train:{n:p.n,w:p.w,net:p.net},hold:combine(included.map(x=>x.hold[k][p.j].all))}:null);const hold=combine(perReg.filter(Boolean).map(x=>x.hold));const groups=Object.fromEntries(["parallel","divergent","mixed","spike"].map(g=>[g,combine(included.flatMap(x=>picks.flatMap((p,k)=>p?[x.hold[k][p.j][g]]:[])))]));return {picks:perReg,selected,hold,groups,equalSleeveReturn:hold.net/selected.length}}
async function load(symbol,fetchPage){return parse([...(await fetchPage(symbol,START)),...(await fetchPage(symbol,START+1500*H))])}
return {H,START,END,SPLIT,CONFIGS,REGS,load,analyze,select,stats};