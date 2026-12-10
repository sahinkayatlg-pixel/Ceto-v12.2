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
BLOCK_UNTIL=0
BLOCK_REASON=""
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
            STATE.update(status="cooldown",rows=[],errors={"Binance":BLOCK_REASON},retry_at=BLOCK_UNTIL)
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
PAGE=r"""<!doctype html><html lang="tr"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Tolga Futures Sweep V1</title><style>
body{background:#101722;color:#e8eef9;font:16px system-ui;margin:0;padding:20px;max-width:800px;margin:auto}h1{font-size:25px}section{background:#192536;border:1px solid #314359;padding:15px;border-radius:12px;margin:12px 0}small,p{color:#aebbd0}button{background:#d9e5f8;color:#102035;border:0;padding:12px 20px;border-radius:8px;font-weight:bold}pre{white-space:pre-wrap;font:14px system-ui}.warning{color:#f9c98c}</style>
<h1>Tolga Futures · Sweep V1</h1><p class="warning">Deneysel canlı veri / kağıt izleme. Emir açmaz. Referans giriş geçmiş saat açılışıdır; gerçekleşmiş alım değildir.</p>
<button id="scan">Şimdi Tara</button><p id="status">Veri yükleniyor</p><main id="rows"></main><p>ETH · AVAX · XRP | 1s / 4s | tek TP | ATR tamponlu SL | 60 sn yenileme. Geçmiş sonuçlar gerçek canlı getiri değildir.</p>
<script>const fmt=x=>Number(x).toPrecision(7);async function load(){try{const r=await fetch('/api/status',{cache:'no-store'});const s=await r.json();document.getElementById('status').textContent='Durum: '+s.status+' | '+(s.updated?new Date(s.updated).toLocaleString('tr-TR'):'—')+' | '+JSON.stringify(s.errors)+(s.retry_at?' | Sonraki izinli deneme: '+new Date(s.retry_at).toLocaleString('tr-TR'):'');document.getElementById('scan').disabled=!!(s.retry_at&&Date.now()<s.retry_at);const root=document.getElementById('rows');root.replaceChildren();for(const x of s.rows){const a=document.createElement('section'),h=document.createElement('strong'),p=document.createElement('pre');h.textContent=x.symbol+' · '+({UP:'Yükselen',DOWN:'Düşen',RANGE:'Yatay'}[x.regime]);p.textContent='Fiyat: '+fmt(x.price)+' | Hacim: '+x.volume_ratio.toFixed(2)+'x\n'+({NO_SIGNAL:'Sinyal yok',NEW_REFERENCE:'Yeni referans',REFERENCE_ONLY:'Geç giriş — referans',LEVEL_TOUCHED:'TP/SL seviyesi görüldü — takip dışı'}[x.status]);if(x.side)p.textContent+='\n'+x.side+' | Giriş ref: '+fmt(x.entry)+'\nSL: '+fmt(x.sl)+' | TP: '+fmt(x.tp)+' | R/R: '+x.rr.toFixed(2);a.append(h,p);root.append(a)}}catch(e){document.getElementById('status').textContent='Veri hatası: '+e.message}}document.getElementById('scan').onclick=async()=>{await fetch('/api/scan',{method:'POST'});setTimeout(load,2000)};load();setInterval(load,5000);</script></html>"""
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
