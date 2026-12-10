import os, json, time, math, threading, urllib.request, urllib.error, sys, re
from email.utils import parsedate_to_datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlencode, urlsplit
H=3600000
COINS=("ETHUSDT","AVAXUSDT","XRPUSDT")
FEE=.0005
SLIP=.0003
LOCK=threading.Lock()
WAKE=threading.Event()
STATE={"status":"starting","rows":[],"errors":{},"updated":0,"mode":"paper-watch-only"}
def now():return int(time.time()*1000)
CACHE={}
BLOCK_UNTIL=1796947384000
BLOCK_REASON="Binance HTTP 418 — önceki bekleme süresi korundu"
class RateBlocked(Exception):pass
def block_for(headers,body,code,at):
    # Retry-After may be seconds or an HTTP date; Binance also reports a ban expiry in ms.
    delays=[]
    value=headers.get("Retry-After","")
    try:delays.append(at+max(0,float(value))*1000)
    except (ValueError,TypeError):
        try:delays.append(parsedate_to_datetime(value).timestamp()*1000)
        except (ValueError,TypeError,OverflowError):pass
    m=re.search(r"banned until\s+(\d{10,13})",body,re.I)
    if m:
        n=int(m.group(1));delays.append(n if n>=10**12 else n*1000)
    # Do not repeatedly probe an IP ban with no supplied expiry.
    return int(max([at+(900000 if code==418 else 120000)] + delays)+5000)
def bars(symbol):
    global BLOCK_UNTIL,BLOCK_REASON
    if now()<BLOCK_UNTIL:raise RateBlocked(BLOCK_REASON)
    old=CACHE.get(symbol,[])
    cutoff=now()//H*H
    limit=1200 if not old or cutoff-old[-1][0]>48*H else max(3,int((cutoff-old[-1][0])//H)+3)
    url="https://fapi.binance.com/fapi/v1/klines?"+urlencode(dict(symbol=symbol,interval="1h",limit=limit))
    try:
        with urllib.request.urlopen(urllib.request.Request(url,headers={"User-Agent":"TolgaFuturesPaper/1.0"}),timeout=12) as r:
            raw=json.load(r)
    except urllib.error.HTTPError as e:
        if e.code in (418,429):
            body=e.read(4096).decode("utf-8","replace")
            BLOCK_UNTIL=block_for(e.headers,body,e.code,now())
            BLOCK_REASON="Binance HTTP "+str(e.code)+" — istekler durduruldu"
            raise RateBlocked(BLOCK_REASON) from None
        raise
    if not isinstance(raw,list):raise ValueError("Binance returned non-list")
    fresh=[(int(b[0]),*[float(x) for x in b[1:6]]) for b in raw]
    merged={b[0]:b for b in old}
    merged.update({b[0]:b for b in fresh})
    result=sorted(merged.values())[-1200:]
    CACHE[symbol]=result
    return result
def evaluate(k,cutoff):
    k=[b for b in k if b[0]<=cutoff]
    if len(k)<300 or k[-1][0]!=cutoff or k[-2][0]!=cutoff-H or any(b[0]-a[0]!=H for a,b in zip(k,k[1:])):raise ValueError("Eksik veya eski mum")
    hist=k[:-1]; fast=slow=hist[0][4];atr=0
    for i,(t,o,h,l,c,v) in enumerate(hist):
        pc=hist[i-1][4] if i else o
        tr=max(h-l,abs(h-pc),abs(l-pc))
        atr=(13*atr+tr)/14 if i else tr
        if (t//H)%4==3:
            fast+=(c-fast)*2/21;slow+=(c-slow)*2/51
    t,o,h,l,c,v=hist[-1];w=hist[-25:-1];w8=w[-8:];w48=hist[-49:-1]
    hi=max(b[2] for b in w);lo=min(b[3] for b in w)
    h8=max(b[2] for b in w8);l8=min(b[3] for b in w8)
    hi48=max(b[2] for b in w48);lo48=min(b[3] for b in w48)
    ratio=(fast-slow)/c;reg="UP" if ratio>.003 else "DOWN" if ratio<-.003 else "RANGE"
    volmean=sum(b[5] for b in w)/24
    vr=v/volmean if volmean>0 else 0
    price=k[-1][4];opening=k[-1][1]
    row=dict(regime=reg,volume_ratio=vr,price=price,cutoff=cutoff,status="NO_SIGNAL")
    if atr<=0 or vr<1.1:return row
    d=0;sl=tp=None
    if reg=="UP" and l<l8 and c>l8 and c>o:d=1;sl=l-.25*atr
    elif reg=="DOWN" and h>h8 and c<h8 and c<o:d=-1;sl=h+.25*atr
    elif reg=="RANGE" and hi-lo>3*atr:
        if l<lo and c>lo+.25*atr and c>o:d=1;sl=min(l,lo)-.3*atr;tp=hi-.25*atr
        elif h>hi and c<hi-.25*atr and c<o:d=-1;sl=max(h,hi)+.3*atr;tp=lo+.25*atr
    if not d:return row
    risk=d*(c-sl)
    if tp is None:
        ext=hi48 if d==1 else lo48
        tp=ext if d*(ext-c)>risk*1.8 else c+d*risk*1.8
    entry=opening*(1+d*SLIP);risk=d*(entry-sl);reward=d*(tp-entry)
    if min(entry,sl,tp)<=0 or risk<=0 or reward/risk<1.5 or not .004<=risk/entry<=.045:return row
    # Backtest entry is next hourly open. It is not a live execution quote.
    touched=(k[-1][3]<=sl or k[-1][2]>=tp) if d==1 else (k[-1][2]>=sl or k[-1][3]<=tp)
    late=abs(price-entry)>risk*.15 or now()-cutoff>5*60000
    row.update(status="LEVEL_TOUCHED" if touched else "REFERENCE_ONLY" if late else "NEW_REFERENCE",side="LONG" if d==1 else "SHORT",entry=entry,sl=sl,tp=tp,rr=reward/risk,reference_risk_pct=100*risk/entry)
    return row
def scan():
    if not LOCK.acquire(False):return
    try:
        if now()<BLOCK_UNTIL:
            STATE.update(status="cooldown",rows=[],errors={"Binance":BLOCK_REASON},retry_at=BLOCK_UNTIL,updated=now())
            return
        cutoff=now()//H*H;rows=[];errors={}
        for s in COINS:
            try:
                row=evaluate(bars(s),cutoff);row["symbol"]=s;rows.append(row)
            except RateBlocked as e:
                STATE.update(status="cooldown",rows=[],errors={"Binance":str(e)},updated=now(),retry_at=BLOCK_UNTIL,cutoff=cutoff)
                return
            except Exception as e:errors[s]=str(e)[:160]
            time.sleep(.35)
        if now()//H*H!=cutoff:return
        STATE.update(status="ok" if not errors else "partial" if rows else "error",rows=rows,errors=errors,updated=now(),cutoff=cutoff,retry_at=0)
    finally:LOCK.release()
def worker():
    while True:
        scan()
        WAKE.wait(max(60,(BLOCK_UNTIL-now())/1000) if BLOCK_UNTIL>now() else 60)
        WAKE.clear()
PAGE=r"""<!doctype html><html lang="tr"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta name="theme-color" content="#0a101b"><title>Tolga Futures | Sweep V1.1</title><style>
*{box-sizing:border-box}body{margin:0;background:#0a101b;color:#eef4fc;font:14px/1.5 system-ui,-apple-system,sans-serif}main{max-width:1040px;margin:auto;padding:20px 16px 48px}header,.flex{display:flex;justify-content:space-between;align-items:center;gap:10px;flex-wrap:wrap}.brand{font-weight:800;font-size:24px;letter-spacing:-1px}.sub,.muted{color:#93a5bd;font-size:12px}.pill{border:1px solid #30415b;border-radius:20px;padding:5px 10px;font-size:11px;font-weight:700;color:#b9c8dd}.green{color:#4ee4ac}.red{color:#ff7c88}.amber{color:#f8bf65}.blue{color:#8bb6ff}.panel{border:1px solid #24344a;border-radius:16px;background:#121d2d;padding:16px;margin-top:14px}.hero{background:linear-gradient(135deg,#172c43,#101b2c 65%)}h1,h2,p{margin:0}h1{font-size:25px;letter-spacing:-.7px;margin:7px 0}h2{font-size:16px;margin:20px 0 8px}.eyebrow{font-size:10px;font-weight:800;letter-spacing:1.7px;color:#9bb3cf}.big{font-weight:800;font-size:28px;font-variant-numeric:tabular-nums;letter-spacing:-.7px}.grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:10px}.metric{background:#101a29;border:1px solid #283950;border-radius:12px;padding:12px}.metric strong{display:block;font-size:21px;margin-top:4px;font-variant-numeric:tabular-nums}.metric .muted{font-size:11px}button{width:100%;border:0;border-radius:10px;padding:13px;font:inherit;font-weight:800;background:#4ee4ac;color:#072719;cursor:pointer;margin-top:12px}button:disabled{background:#27364a;color:#a1b0c4;cursor:default}.coin{margin-top:9px;padding:13px;border:1px solid #283950;border-radius:12px;background:#101a29}.coinname{font-size:17px;font-weight:800}.coinicon{display:inline-grid;place-items:center;background:#26374e;border-radius:10px;width:35px;height:35px;margin-right:9px;color:#bcd8ff;font-size:13px;vertical-align:middle}.levels{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:6px;margin-top:10px}.levels div{background:#0a1220;border-radius:8px;padding:8px;overflow-wrap:anywhere}.levels strong{display:block;font-variant-numeric:tabular-nums;font-size:13px}.notice{font-size:12px;color:#a9bad0;margin-top:10px}.bar{height:5px;border-radius:5px;background:#26364c;margin:12px 0;overflow:hidden}.bar i{display:block;height:100%;width:0%;background:#f8bf65}.chart{width:100%;height:100px;margin:10px 0 0}.footer{text-align:center;color:#8093ae;font-size:11px;padding:20px 0}.error{white-space:pre-wrap;overflow-wrap:anywhere;font-size:11px;color:#f8bf65}.tag{font-size:11px;font-weight:700;padding:4px 7px;border-radius:6px;background:#1c2c40}.sp{margin-top:8px} @media(min-width:700px){.grid{grid-template-columns:repeat(4,minmax(0,1fr))}.layout{display:grid;grid-template-columns:1.3fr 1fr;gap:14px}.layout h2{margin-top:14px}}
</style></head><body><main><header><div><div class="brand">TOLGA<span class="green"> FUTURES</span></div><div class="sub">SWEEP ENGINE · V1.1</div></div><span class="pill" id="connection">BAĞLANIYOR</span></header>
<section class="panel hero"><div class="eyebrow">CANLI RADAR · SANAL İZLEME</div><h1 id="headline">Veri bekleniyor</h1><p id="explain" class="muted">Binance Futures · 1 saat / 4 saat teyit</p><div class="sp"><div class="big amber" id="timer">—</div><div class="muted" id="retry"></div></div><div class="bar" id="progress" hidden><i></i></div><button id="scan" disabled>Şimdi Tara</button><div class="flex sp"><span class="muted" id="updated">Son tarama: —</span><span class="muted" id="coverage">0 / 3 coin</span></div><div id="errors" class="error"></div></section>
<div class="grid sp"><div class="metric"><span class="muted">YENİ REFERANS</span><strong id="fresh" class="green">—</strong></div><div class="metric"><span class="muted">LONG / SHORT</span><strong id="sides">—</strong></div><div class="metric"><span class="muted">CANLI PORTFÖY</span><strong>—</strong></div><div class="metric"><span class="muted">CANLI BAŞARI</span><strong>—</strong></div></div>
<div class="layout"><div><h2>Sinyal radarı <span class="muted">· 3 sözleşme</span></h2><div id="rows"></div><p class="notice">Yalnızca kapanmış mumla hesaplanan referanslar gösterilir. Geç giriş ve TP/SL görülen adaylar yeni sinyal sayılmaz. Canlı işlem geçmişi henüz kaydedilmiyor.</p></div>
<div><h2>Backtest performansı</h2><section class="panel" style="margin-top:0"><div class="eyebrow">1 EYLÜL – 9 ARALIK 2026</div><div class="big green">+%34,87</div><div class="muted">1.000 $ → 1.348,72 $ · geçmiş simülasyon</div><svg class="chart" viewBox="0 0 300 90" role="img" aria-label="Geçmiş simülasyon portföyü 1000 dolardan 1348,72 dolara çıktı"><path d="M0 78H300M0 40H300" stroke="#293b50" fill="none"/><path d="M0 78L75 73L150 25L225 8L300 0V90H0Z" fill="#4ee4ac" opacity=".09"/><path d="M0 78L75 73L150 25L225 8L300 0" stroke="#4ee4ac" stroke-width="2.5" fill="none" vector-effect="non-scaling-stroke"/></svg><div class="flex muted"><span>Eyl</span><span>Eki</span><span>Kas</span><span>Ara</span></div><div class="grid sp"><div class="metric"><span class="muted">Başarı</span><strong>%48,94</strong></div><div class="metric"><span class="muted">Düşüş</span><strong>%3,75</strong></div><div class="metric"><span class="muted">İşlem</span><strong>94</strong></div><div class="metric"><span class="muted">Kâr faktörü</span><strong>2,33</strong></div></div><p class="notice">Coin seçimi geçmiş veriye dayanıyor. Bu değerler canlı getiri veya bağımsız gelecek testi değildir.</p></section></div></div><div class="footer">TOLGA FUTURES · Public market data · Emir açmaz</div></main>
<script>
const $=id=>document.getElementById(id),coins=['ETHUSDT','AVAXUSDT','XRPUSDT'],names={ETHUSDT:'ETH',AVAXUSDT:'AVAX',XRPUSDT:'XRP'};let state=null,scanBusy=false;
const fmt=x=>Number.isFinite(x)?Number(x).toLocaleString('tr-TR',{maximumSignificantDigits:7}):'—';
const dt=x=>new Date(x).toLocaleString('tr-TR',{timeZone:'Europe/Istanbul'});
function el(tag,cls,txt){let e=document.createElement(tag);if(cls)e.className=cls;if(txt!==undefined)e.textContent=txt;return e}
function render(){let s=state||{status:'starting',rows:[],errors:{}},blocked=s.status==='cooldown',stale=!!(s.updated&&Date.now()-s.updated>180000),valid=!blocked&&!stale&&(s.status==='ok'||s.status==='partial'),rows=valid?s.rows:[],fresh=rows.filter(r=>r.status==='NEW_REFERENCE');$('connection').textContent=blocked?'API BEKLEME':valid?'VERİ AKTİF':'VERİ BEKLENİYOR';$('connection').className='pill '+(blocked?'amber':valid?'green':'muted');$('headline').textContent=blocked?'Binance erişim beklemesi':valid?(fresh.length?'Yeni referans mevcut':'Radar çalışıyor'):'Canlı veri bekleniyor';$('explain').textContent=blocked?'418 koruması aktif · yeni istek gönderilmiyor':valid?'ETH / AVAX / XRP · 1s / 4s':'Veri doğrulanana kadar sinyal yayınlanmaz.';$('retry').textContent=blocked&&s.retry_at?'Sonraki deneme: '+dt(s.retry_at):'';$('timer').textContent=blocked?'—':valid?'AKTİF':'—';$('scan').disabled=blocked||scanBusy||s.status==='starting';$('scan').textContent=blocked?'Binance bekleme süresinde':scanBusy?'Tarama talebi gönderildi':'Şimdi Tara';$('updated').textContent='Son tarama: '+(s.updated?dt(s.updated):'—');$('coverage').textContent=rows.length+' / 3 coin';$('fresh').textContent=valid?fresh.length:'—';$('sides').textContent=valid?fresh.filter(x=>x.side==='LONG').length+' / '+fresh.filter(x=>x.side==='SHORT').length:'—';$('errors').textContent=blocked?'':Object.values(s.errors||{}).join(' · ');$('rows').replaceChildren();
for(let symbol of coins){let r=rows.find(x=>x.symbol===symbol),box=el('article','coin'),top=el('div','flex'),name=el('div','coinname');name.append(el('span','coinicon',names[symbol]),document.createTextNode(names[symbol]+'/USDT'));top.append(name,el('span','tag '+(r?.side==='LONG'?'green':r?.side==='SHORT'?'red':'muted'),r?.side||'—'));box.append(top);if(!r){box.append(el('p','notice',blocked?'API beklemede · veri yok':'Canlı veri bekleniyor'));}else{box.append(el('div','flex sp'));box.lastChild.append(el('strong','',fmt(r.price)),el('span','muted',({UP:'Yükselen',DOWN:'Düşen',RANGE:'Yatay'}[r.regime])+' · '+r.volume_ratio.toFixed(2)+'x hacim'));box.append(el('p','notice',({NO_SIGNAL:'Sinyal yok',NEW_REFERENCE:'Yeni referans · kağıt izleme',REFERENCE_ONLY:'Geç giriş · takip dışı',LEVEL_TOUCHED:'TP/SL seviyesi görüldü · takip dışı'}[r.status])));if(r.side){let levels=el('div','levels');for(let [label,value,cls] of [['Giriş ref.',r.entry,''],['TP',r.tp,'green'],['SL',r.sl,'red']]){let a=el('div');a.append(el('span','muted',label),el('strong',cls,fmt(value)));levels.append(a)}box.append(levels,el('p','notice','Risk / ödül: 1 : '+r.rr.toFixed(2)))}}$('rows').append(box)}tick()}
function tick(){if(state?.status==='cooldown'&&state.retry_at){let n=Math.max(0,Math.ceil((state.retry_at-Date.now())/1000));$('timer').textContent=[Math.floor(n/3600),Math.floor(n%3600/60),n%60].map(x=>String(x).padStart(2,'0')).join(':');}}
async function load(){try{let r=await fetch('/api/status',{cache:'no-store'});if(!r.ok)throw Error('HTTP '+r.status);state=await r.json();render()}catch(e){state={status:'error',rows:[],errors:{network:e.message}};render()}}
$('scan').onclick=async()=>{if(scanBusy||state?.status==='cooldown')return;scanBusy=true;render();try{await fetch('/api/scan',{method:'POST'});await load()}finally{scanBusy=false;render()}};render();load();setInterval(load,5000);setInterval(tick,1000);
</script></body></html>"""
class Handler(BaseHTTPRequestHandler):
    def send(self,code,body,kind):
        self.send_response(code);self.send_header("Content-Type",kind);self.send_header("Cache-Control","no-store");self.end_headers();self.wfile.write(body.encode())
    def do_HEAD(self):
        self.send_response(200 if urlsplit(self.path).path in ("/","/health","/api/status") else 404)
        self.end_headers()
    def do_GET(self):
        if urlsplit(self.path).path=="/health":self.send(200,"ok","text/plain")
        elif urlsplit(self.path).path=="/api/status":self.send(200,json.dumps(dict(STATE),allow_nan=False),"application/json")
        elif urlsplit(self.path).path=="/":self.send(200,PAGE,"text/html; charset=utf-8")
        else:self.send(404,"not found","text/plain")
    def do_POST(self):
        if urlsplit(self.path).path=="/api/scan":
            if now()>=BLOCK_UNTIL and now()-STATE.get("updated",0)>60000:WAKE.set()
            self.send(202,json.dumps({"message":"Tarama talebi alındı; 60 saniye sınırı ve Binance bekleme süresi uygulanır"}),"application/json")
        else:self.send(404,"not found","text/plain")
def self_test():
    cutoff=400*H
    k=[(i*H,100,101,99,100,1000) for i in range(401)]
    assert evaluate(k,cutoff)["status"]=="NO_SIGNAL"
    try:evaluate(k[:-1],cutoff)
    except ValueError:pass
    else:raise AssertionError("stale feed accepted")
    assert block_for({"Retry-After":"3600"},"",418,1000)>=3601000
    assert block_for({},"IP banned until 1900000000000",418,1000)>=1900000000000
    print("self-test passed")
if __name__=="__main__":
    if "--self-test" in sys.argv:self_test()
    else:
        threading.Thread(target=worker,daemon=True).start()
        ThreadingHTTPServer(("0.0.0.0",int(os.getenv("PORT","8080"))),Handler).serve_forever()
