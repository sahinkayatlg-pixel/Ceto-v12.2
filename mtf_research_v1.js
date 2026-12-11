// Research only; no orders. Input: aligned closed 15m OHLCV arrays including BTCUSDT.
function experiment(raw,start,split,end){
 const Q=900000, fee=.0005, slip=.0003;
 const avg=x=>x.reduce((a,b)=>a+b,0)/x.length;
 function agg(a,n){let z=[];for(let i=0;i+n<=a.length;i+=n){let w=a.slice(i,i+n);z.push([w[0][0],w[0][1],Math.max(...w.map(b=>b[2])),Math.min(...w.map(b=>b[3])),w[n-1][4],w.reduce((s,b)=>s+b[5],0)])}return z}
 function feats(a){let f=[],e9=a[0][4],e21=e9,e50=e9,A=0;for(let i=0;i<a.length;i++){let x=a[i],p=x[4],prev=i?a[i-1][4]:x[1];e9+=(p-e9)*.2;e21+=(p-e21)*2/22;e50+=(p-e50)*2/51;let tr=Math.max(x[2]-x[3],Math.abs(x[2]-prev),Math.abs(x[3]-prev));A=i?(13*A+tr)/14:tr;let w=a.slice(Math.max(0,i-20),i);let vol=w.length?x[5]/Math.max(1e-12,avg(w.map(b=>b[5]))):0;f.push({p,e9,e21,e50,A,vol,mom:p-a[Math.max(0,i-3)][4],body:p-x[1]})}return f}
 function pack(a){return {a,h:agg(a,4),m:agg(a,2),qf:feats(a),hf:feats(agg(a,4)),mf:feats(agg(a,2))}}
 const data=Object.fromEntries(Object.entries(raw).map(([s,a])=>[s,pack(a)]));const btc=data.BTCUSDT;
 function direction(f){return f.e9>f.e21&&f.p>f.e21?1:f.e9<f.e21&&f.p<f.e21?-1:0}
 function score(f,d){return 25*[d*(f.e9-f.e21)>0,d*(f.p-f.e21)>0,d*f.mom>0,d*f.body>0].filter(Boolean).length}
 function candidate(z,i,s){
  let j=Math.floor((i+1)/4)-1,k=Math.floor((i+1)/2)-1;if(j<60||k<100)return [];
  let q=z.qf[i],m=z.mf[k],h=z.hf[j],x=z.a[i],p=x[4],A=q.A,AH=h.A;if(!(A>0&&AH>0))return [];
  let dh=direction(h),dm=direction(m),bh=direction(btc.hf[j]),trend=Math.abs(h.e9-h.e21)>.25*AH?dh:0;
  let old=z.a.slice(i-24,i),lo=Math.min(...old.map(x=>x[3])),hi=Math.max(...old.map(x=>x[2]));
  let prior=z.h.slice(j-24,j),hl=Math.min(...prior.map(x=>x[3])),hh=Math.max(...prior.map(x=>x[2]));
  let ret=(a,i,n)=>Math.log(a[i][4]/a[i-n][4]);
  let rel=ret(z.a,i,16)-ret(btc.a,i,16),out=[];
  for(let d of [1,-1]){
   let sc=[score(q,d),score(m,d),score(h,d)],body=d*q.body,stretch=d*(p-q.e9),sv=d>0?Math.min(...z.a.slice(i-7,i+1).map(b=>b[3])):Math.max(...z.a.slice(i-7,i+1).map(b=>b[2]));
   if(body<.08*A||stretch>1.7*A||sc[0]<75||sc[1]<50||sc[2]<50)continue;
   let modes=[];
   let touch=d>0?Math.min(...z.a.slice(i-4,i+1).map(b=>b[3])):Math.max(...z.a.slice(i-4,i+1).map(b=>b[2]));
   if(trend===d&&dm===d&&q.vol>=.95&&Math.abs(touch-q.e21)<1.25*A&&d*(p-q.e9)>0&&(bh===d||d*rel>.004))modes.push("A");
   let sweep=d>0?Math.min(x[3],z.a[i-1][3])<lo&&p>lo:Math.max(x[2],z.a[i-1][2])>hi&&p<hi;
   if(trend===0&&sweep&&q.vol>=1.1&&d*q.mom>0)modes.push("B");
   if(d*rel>.008&&dm===d&&dh===d&&q.vol>=1.6&&d*(p-z.a[i-3][4])>.6*A&&d*(p-(d>0?Math.max(...z.a.slice(i-8,i).map(b=>b[2])):Math.min(...z.a.slice(i-8,i).map(b=>b[3]))))>0)modes.push("C");
   for(let model of modes){
    let sl=sv-d*.25*A,risk=d*(p-sl);if(risk/p<.002||risk/p>.035||risk<.7*A)continue;
    let target=d>0?hh:hl;let room=d*(target-p);
    // confirmed 1h range boundary, no invented resistance when price exceeds it
    if(room<1.5*risk)continue;
    let tp=target-d*.1*A;if(d*(tp-p)<1.4*risk)continue;
    out.push({s,model,d,ref:p,sl,tp,score:Math.round(.35*sc[0]+.3*sc[1]+.35*sc[2]),t:x[0]+Q,i:i+1,risk});
   }
  }return out;
 }
 const signals=[];for(let [s,z] of Object.entries(data)){if(s==="BTCUSDT")continue;for(let i=240;i<z.a.length-1;i++){let t=z.a[i][0]+Q;if(t>=start&&t<end)signals.push(...candidate(z,i,s));}}
 signals.sort((a,b)=>a.t-b.t||b.score-a.score||a.s.localeCompare(b.s));
 function simulate(lo,hi,mode){
  let sig=signals.filter(x=>x.t>=lo&&x.t<hi&&(mode==="ALL"||x.model===mode)),groups=new Map();for(let x of sig){if(!groups.has(x.t))groups.set(x.t,[]);groups.get(x.t).push(x)}
  let cash=1,active=[],done=[],peak=1,dd=0,day=new Map(),candidates=new Map(),capSkip=0;
  function equity(i){return cash+active.reduce((s,p)=>{let x=data[p.s].a[i];return s+p.nom*(1+p.d*(x[4]/p.entry-1)-fee)},0)}
  function close(p,v,reason){let exit=v*(1-p.d*slip),net=p.d*(exit/p.entry-1)-fee*(1+exit/p.entry);cash+=p.nom*(1+net);done.push({net:p.nom*net,reason,model:p.model});}
  const base=btc.a[0][0];
  for(let t=lo;t<hi;t+=Q){let i=(t-base)/Q;
   let batch=groups.get(t)||[];for(let x of batch){let d=Math.floor(t/86400000);if(!candidates.has(d))candidates.set(d,new Set());candidates.get(d).add(x.s)}
   let used=new Set();for(let x of batch){if(active.length>=4){capSkip++;continue}if(used.has(x.s)||active.some(p=>p.s===x.s))continue;let b=data[x.s].a[i],e=b[1]*(1+x.d*slip),risk=x.d*(e-x.sl);if(risk<=0||x.d*(x.tp-e)<1.3*risk||Math.abs(e-x.ref)>.35*x.risk)continue;let eq=cash+active.reduce((s,p)=>s+p.nom*(1+p.d*(data[p.s].a[i][1]/p.entry-1)-fee),0);let nom=Math.min(cash,.25*eq,.005*eq/(risk/e+2*(fee+slip)));if(nom<=0)continue;cash-=nom;active.push({...x,entry:e,nom,opened:i});used.add(x.s);let d=Math.floor(t/86400000);if(!day.has(d))day.set(d,new Set());day.get(d).add(x.s)}
   let keep=[];for(let p of active){let b=data[p.s].a[i],d=p.d;let v=null,why="";if(d*(b[1]-p.sl)<=0){v=b[1];why="SL"}else if(d*(b[1]-p.tp)>=0){v=p.tp;why="TP"}else if(d*((d>0?b[3]:b[2])-p.sl)<=0){v=p.sl;why="SL"}else if(d*((d>0?b[2]:b[3])-p.tp)>=0){v=p.tp;why="TP"}else if(i-p.opened>=95||t+Q===hi){v=b[4];why="TIME"}if(v===null)keep.push(p);else close(p,v,why)}active=keep;let eq=equity(i);peak=Math.max(peak,eq);dd=Math.max(dd,(peak-eq)/peak);
  }
  let w=done.filter(x=>x.net>0),l=done.filter(x=>x.net<0),n=(hi-lo)/86400000;let sum=x=>x.reduce((s,y)=>s+y.net,0),days5=0;for(let x of candidates.values())if(x.size>=5&&x.size<=10)days5++;
  return {return_pct:+((cash-1)*100).toFixed(2),drawdown_pct:+(dd*100).toFixed(2),trades:done.length,win_pct:done.length?+(100*w.length/done.length).toFixed(2):null,pf:l.length?+(sum(w)/-sum(l)).toFixed(2):null,candidate_coins_daily:+([...candidates.values()].reduce((s,x)=>s+x.size,0)/n).toFixed(2),executed_coins_daily:+([...day.values()].reduce((s,x)=>s+x.size,0)/n).toFixed(2),days_5_to_10:days5,days:n,capSkip};
 }
 return {symbols:Object.keys(data).filter(s=>s!=="BTCUSDT"),signal_rows:signals.length,results:Object.fromEntries(["A","B","C","ALL"].map(m=>[m,{train:simulate(start,split,m),holdout:simulate(split,end,m),whole:simulate(start,end,m)}]))};
}
if(typeof module!=='undefined')module.exports=experiment;
