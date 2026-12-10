// Node.js >=18. Historical research only. No keys, orders or live writes.
const fs=require('node:fs');
const path=require('node:path');
const name=process.argv.includes('--v1')?'v169_engine.js':'v169_structural_v2.js';
const E=Function(fs.readFileSync(path.join(__dirname,name),'utf8'))();
const syms=['ETH','SOL','BNB','XRP','DOGE','ADA','LINK','AVAX','SUI','LTC','TRX','NEAR'].map(s=>s+'USDT');
const delay=ms=>new Promise(r=>setTimeout(r,ms));
async function page(symbol,startTime){
 const q=new URLSearchParams({symbol,interval:'1h',startTime:String(startTime),endTime:String(E.END-1),limit:'1500'});
 const r=await fetch('https://fapi.binance.com/fapi/v1/klines?'+q,{signal:AbortSignal.timeout(30000)});
 if(!r.ok)throw Error(symbol+' HTTP '+r.status);
 const a=await r.json();if(!Array.isArray(a))throw Error(symbol+' invalid data');
 await delay(400);return a;
}
(async()=>{const btc=await E.load('BTCUSDT',page),rows=[];for(const s of syms){rows.push(E.analyze(s,await E.load(s,page),btc));console.error(s+' completed');}
 const result=E.select(rows);console.log(JSON.stringify({start:new Date(E.START),split:new Date(E.SPLIT),end:new Date(E.END),results:result,liveApproved:false},null,2));
})().catch(e=>{console.error(e.message);process.exitCode=1});