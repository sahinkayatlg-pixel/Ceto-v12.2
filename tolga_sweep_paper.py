import os, json, time, math, threading, urllib.request, urllib.error, sys, re
import ssl, socket, struct, base64, hashlib, sqlite3
from pathlib import Path
from email.utils import parsedate_to_datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlencode, urlsplit, quote
H=3600000
TESTED=("ETHUSDT","AVAXUSDT","XRPUSDT")
UNIVERSE=json.loads(Path(__file__).with_name("sweep_universe.json").read_text())
COINS=tuple(dict.fromkeys([*TESTED,*UNIVERSE["symbols"]]))
ASCII_COINS=tuple(x for x in COINS if x.isascii())
UNICODE_COINS=tuple(x for x in COINS if not x.isascii())
GROUPS=[ASCII_COINS[i:i+70] for i in range(0,len(ASCII_COINS),70)]
if UNICODE_COINS:GROUPS.append(UNICODE_COINS)
def stream_path(group):
    return "/market/stream?streams="+"/".join(quote(x.lower()+"@kline_1h",safe="@_") for x in group)
WS_BLOCK_UNTIL=0
WS_CONNECT_LOCK=threading.Lock()
FEE=.0005
SLIP=.0003
LOCK=threading.Lock()
WAKE=threading.Event()
STATE={"status":"starting","rows":[],"errors":{},"updated":0,"mode":"paper-watch-only"}
def now():return int(time.time()*1000)
CACHE={}
BLOCK_UNTIL=1797006245000
BLOCK_REASON="REST bekleme süresi korundu"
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
FEED_LOCK=threading.RLock()
LIVE={}
STREAM_ERROR="Bağlantı başlatılıyor"
STREAM_AT=0
DB=os.getenv("SWEEP_DB","data/sweep_stream.sqlite")
STREAM_ERRORS={}
UNIVERSE_SET=set(COINS)
def database():
    Path(DB).parent.mkdir(parents=True,exist_ok=True)
    return sqlite3.connect(DB,timeout=15)
def persist_block():
    try:
        with database() as db:db.execute("INSERT OR REPLACE INTO metadata VALUES('rest_block',?)",(str(BLOCK_UNTIL),))
    except Exception as e:print("block persist:",e,flush=True)
def initialize():
    global BLOCK_UNTIL
    with database() as db:
        db.executescript("CREATE TABLE IF NOT EXISTS candles(s TEXT,t INTEGER,o REAL,h REAL,l REAL,c REAL,v REAL,PRIMARY KEY(s,t));CREATE TABLE IF NOT EXISTS metadata(k TEXT PRIMARY KEY,v TEXT);")
        old=db.execute("SELECT v FROM metadata WHERE k='rest_block'").fetchone()
        if old:BLOCK_UNTIL=max(BLOCK_UNTIL,int(old[0]))
        for seed_file in sorted(Path(__file__).parent.glob("sweep_seed_*.json")):
            seed=json.loads(seed_file.read_text())
            for symbol,rows in seed.items():
                if symbol not in UNIVERSE_SET:continue
                db.executemany("INSERT OR IGNORE INTO candles VALUES(?,?,?,?,?,?,?)",[(symbol,*b) for b in rows if int(b[0])+H<=now()])
        for symbol in COINS:
            CACHE[symbol]=list(reversed(db.execute("SELECT t,o,h,l,c,v FROM candles WHERE s=? ORDER BY t DESC LIMIT 1200",(symbol,)).fetchall()))
    persist_block()
def merge_closed(symbol,rows):
    rows=[tuple(b) for b in rows if b[0]+H<=now()]
    if not rows:return
    with FEED_LOCK:
        merged={b[0]:b for b in CACHE.get(symbol,[])}
        merged.update({b[0]:b for b in rows})
        CACHE[symbol]=sorted(merged.values())[-1200:]
        with database() as db:
            db.executemany("INSERT OR REPLACE INTO candles VALUES(?,?,?,?,?,?,?)",[(symbol,*b) for b in rows])
            db.execute("DELETE FROM candles WHERE s=? AND t<?",(symbol,CACHE[symbol][0][0]))
def repair(symbol):
    global BLOCK_UNTIL,BLOCK_REASON
    if now()<BLOCK_UNTIL:return
    cutoff=now()//H*H
    with FEED_LOCK:
        old=list(CACHE.get(symbol,[]))
    recent=old[-300:]
    if len(recent)>=300 and recent[-1][0]==cutoff-H and all(b[0]-a[0]==H for a,b in zip(recent,recent[1:])):return
    limit=1200 if len(recent)<300 or any(b[0]-a[0]!=H for a,b in zip(recent,recent[1:])) else min(1200,max(3,(cutoff-old[-1][0])//H+2))
    url="https://fapi.binance.com/fapi/v1/klines?"+urlencode(dict(symbol=symbol,interval="1h",limit=limit,endTime=cutoff-1))
    try:
        with urllib.request.urlopen(urllib.request.Request(url,headers={"User-Agent":"TolgaFuturesPaper/1.2"}),timeout=12) as r:raw=json.load(r)
    except urllib.error.HTTPError as e:
        if e.code in (418,429):
            BLOCK_UNTIL=block_for(e.headers,e.read(4096).decode("utf-8","replace"),e.code,now())
            BLOCK_REASON="Binance REST "+str(e.code)
            persist_block()
            return
        raise
    if not isinstance(raw,list):raise ValueError("REST response invalid")
    merge_closed(symbol,[(int(b[0]),*[float(x) for x in b[1:6]]) for b in raw if int(b[6])<cutoff])
def repair_worker():
    # One shared REST queue, at most one request every five seconds.
    # Never make REST requests during an active Binance restriction.
    cursor=0
    while True:
        if now()<BLOCK_UNTIL:
            time.sleep(min(300,max(5,(BLOCK_UNTIL-now())/1000)))
            continue
        symbol=COINS[cursor%len(COINS)]
        cursor+=1
        try:repair(symbol)
        except Exception as e:print("repair",symbol,str(e)[:160],flush=True)
        time.sleep(5)
class StreamRejected(Exception):
    def __init__(self,status,headers):self.status=status;self.headers=headers;super().__init__("WebSocket HTTP "+str(status))
def connect_stream(group):
    WS_URL=stream_path(group)
    host="fstream.binance.com"
    raw=socket.create_connection((host,443),timeout=20)
    sock=ssl.create_default_context().wrap_socket(raw,server_hostname=host)
    sock.settimeout(40)
    key=base64.b64encode(os.urandom(16)).decode()
    req="GET "+WS_URL+" HTTP/1.1\r\nHost: "+host+"\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: "+key+"\r\nSec-WebSocket-Version: 13\r\nUser-Agent: TolgaFuturesPaper/1.2\r\n\r\n"
    try:
        sock.sendall(req.encode("ascii"))
        reader=sock.makefile("rb")
        line=reader.readline(8192).decode("iso-8859-1")
        status=int(line.split()[1])
        headers={}
        for _ in range(80):
            line=reader.readline(8192)
            if line in (b"\r\n",b"\n",b""):break
            name,sep,val=line.decode("iso-8859-1").partition(":")
            if sep:headers[name.lower()]=val.strip()
        if status!=101:raise StreamRejected(status,headers)
        expected=base64.b64encode(hashlib.sha1((key+"258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()).digest()).decode()
        if headers.get("sec-websocket-accept")!=expected or headers.get("upgrade","").lower()!="websocket":raise ValueError("Invalid WebSocket handshake")
        return sock,reader
    except Exception:
        sock.close()
        raise
def exact(reader,n):
    data=reader.read(n)
    if len(data)!=n:raise EOFError("WebSocket kapandı")
    return data
def read_frame(reader):
    a,b=exact(reader,2)
    if a&112 or b&128:raise ValueError("Invalid server frame")
    n=b&127
    if n==126:n=struct.unpack("!H",exact(reader,2))[0]
    elif n==127:n=struct.unpack("!Q",exact(reader,8))[0]
    if n>1048576:raise ValueError("WebSocket frame too large")
    return bool(a&128),a&15,exact(reader,n)
def send_control(sock,opcode,data=b""):
    if len(data)>125:raise ValueError("Control frame too long")
    mask=os.urandom(4)
    sock.sendall(bytes([128|opcode,128|len(data)])+mask+bytes(x^mask[i%4] for i,x in enumerate(data)))
def receive_event(payload):
    global STREAM_AT
    data=json.loads(payload)
    data=data.get("data",data)
    if data.get("e")!="kline":return False
    k=data["k"];symbol=k.get("s",data.get("s"));stamp=int(data["E"])
    if symbol not in UNIVERSE_SET or k.get("i")!="1h" or abs(now()-stamp)>120000:return False
    t=int(k["t"])
    if t%H or int(k["T"])!=t+H-1:return False
    bar=(t,float(k["o"]),float(k["h"]),float(k["l"]),float(k["c"]),float(k["v"]))
    if not all(math.isfinite(x) for x in bar) or min(bar[1:5])<=0 or bar[5]<0 or bar[2]<max(bar[1],bar[4]) or bar[3]>min(bar[1],bar[4]):return False
    with FEED_LOCK:
        if k.get("x"):
            merge_closed(symbol,[bar])
        else:
            prev=LIVE.get(symbol)
            if not prev or stamp>=prev[0]:LIVE[symbol]=(stamp,bar)
        STREAM_AT=now()
    return True
def stream_worker(index,group):
    global WS_BLOCK_UNTIL
    delay=5
    time.sleep(index*3)
    while True:
        sock=reader=None
        try:
            with WS_CONNECT_LOCK:
                if now()<WS_BLOCK_UNTIL:raise RuntimeError("WebSocket bağlantı beklemesi")
                sock,reader=connect_stream(group)
                time.sleep(1)
            STREAM_ERRORS.pop(index,None)
            print("Binance WebSocket group",index+1,"handshake OK",flush=True)
            chunks=[];fragmented=False
            while True:
                fin,op,payload=read_frame(reader)
                if op==9:send_control(sock,10,payload);continue
                if op==10:continue
                if op==8:send_control(sock,8,payload);raise EOFError("WebSocket closed")
                if op==1 and not fragmented:chunks=[payload];fragmented=not fin
                elif op==0 and fragmented:chunks.append(payload);fragmented=not fin
                else:raise ValueError("Unexpected websocket frame")
                if sum(map(len,chunks))>1048576:raise ValueError("Message too large")
                if fin:
                    if receive_event(b"".join(chunks)):delay=5
                    chunks=[]
        except StreamRejected as e:
            STREAM_ERRORS[index]=str(e)
            if e.status in (418,429,403,451):
                until=block_for({"Retry-After":e.headers.get("retry-after","")},"",418,now())
                WS_BLOCK_UNTIL=max(WS_BLOCK_UNTIL,until)
                delay=max(delay,900,(until-now())/1000)
            else:delay=max(delay,30)
        except Exception as e:
            STREAM_ERRORS[index]=str(e)[:160]
        finally:
            if reader:
                try:reader.close()
                except Exception:pass
            if sock:
                try:sock.close()
                except Exception:pass
            with FEED_LOCK:
                for symbol in group:LIVE.pop(symbol,None)
        print("WebSocket group",index+1,"reconnect:",STREAM_ERRORS.get(index,""),"delay",round(delay),flush=True)
        time.sleep(max(delay,(WS_BLOCK_UNTIL-now())/1000))
        delay=min(900,max(5,delay*2))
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
def scan(manual=False):
    if not LOCK.acquire(timeout=10 if manual else 0):return None
    started=now()
    try:
        cutoff=now()//H*H;rows=[];errors={};stream_count=0;live_quotes={};history_count=0
        if manual:STATE.update(scan_phase="running",scan_started=started)
        for symbol in COINS:
            with FEED_LOCK:
                stamp,live=LIVE.get(symbol,(0,None))
                hist=[x for x in CACHE.get(symbol,[]) if x[0]<cutoff]
            if not live or now()-stamp>30000 or live[0]!=cutoff:continue
            stream_count+=1
            live_quotes[symbol]=live[4]
            tail=[]
            for item in reversed(hist):
                if tail and tail[-1][0]-item[0]!=H:break
                tail.append(item)
            if len(tail)<299 or tail[0][0]!=cutoff-H:continue
            history_count+=1
            try:
                row=evaluate(list(reversed(tail))+[live],cutoff)
                row.update(symbol=symbol,tested=symbol in TESTED)
                if symbol not in TESTED and row["status"]=="NEW_REFERENCE":row["status"]="DISCOVERY"
                rows.append(row)
            except Exception as e:
                if len(errors)<10:errors[symbol]=str(e)[:160]
        if now()//H*H!=cutoff:
            if manual:STATE.update(scan_phase="idle")
            return None
        errors.update({"WS "+str(k+1):v for k,v in list(STREAM_ERRORS.copy().items())})
        rows.sort(key=lambda x:(x["status"] not in ("NEW_REFERENCE","DISCOVERY"),not x["tested"],-x.get("rr",0),-x["volume_ratio"]))
        STATE.update(status="ok" if len(rows)==len(COINS) else "partial" if stream_count else "connecting",rows=rows,errors=errors,updated=now(),cutoff=cutoff,retry_at=0,rest_retry_at=BLOCK_UNTIL if now()<BLOCK_UNTIL else 0,source="Binance WebSocket",stream_at=STREAM_AT,stream_count=stream_count,live_quotes=live_quotes,history_ready=history_count,analyzed=len(rows),universe=list(COINS),total=len(COINS),universe_asof=UNIVERSE["asof"],ws_groups=len(GROUPS),scan_phase="complete",scan_duration_ms=now()-started,history_missing=stream_count-history_count,stream_missing=len(COINS)-stream_count)
        result={"checked":len(COINS),"analyzed":len(rows),"stream_count":stream_count,"history_missing":stream_count-history_count,"stream_missing":len(COINS)-stream_count,"duration_ms":now()-started,"new":sum(x["status"]=="NEW_REFERENCE" for x in rows),"discovery":sum(x["status"]=="DISCOVERY" for x in rows)}
        if manual:
            STATE.update(manual_result=result,manual_at=now())
            print("MANUAL_SCAN",json.dumps(result),flush=True)
        return result
    finally:LOCK.release()
def worker():
    while True:
        scan()
        WAKE.wait(15)
        WAKE.clear()
PAGE=r"""<!doctype html><html lang="tr"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta name="theme-color" content="#0a101b"><title>Tolga Futures | Sweep V1.5</title><style>
*{box-sizing:border-box}body{margin:0;background:#0a101b;color:#eef4fc;font:14px/1.5 system-ui,-apple-system,sans-serif}main{max-width:1040px;margin:auto;padding:20px 16px 48px}header,.flex{display:flex;justify-content:space-between;align-items:center;gap:10px;flex-wrap:wrap}.brand{font-weight:800;font-size:24px;letter-spacing:-1px}.sub,.muted{color:#93a5bd;font-size:12px}.pill{border:1px solid #30415b;border-radius:20px;padding:5px 10px;font-size:11px;font-weight:700;color:#b9c8dd}.green{color:#4ee4ac}.red{color:#ff7c88}.amber{color:#f8bf65}.blue{color:#8bb6ff}.panel{border:1px solid #24344a;border-radius:16px;background:#121d2d;padding:16px;margin-top:14px}.hero{background:linear-gradient(135deg,#172c43,#101b2c 65%)}h1,h2,p{margin:0}h1{font-size:25px;letter-spacing:-.7px;margin:7px 0}h2{font-size:16px;margin:20px 0 8px}.eyebrow{font-size:10px;font-weight:800;letter-spacing:1.7px;color:#9bb3cf}.big{font-weight:800;font-size:28px;font-variant-numeric:tabular-nums;letter-spacing:-.7px}.grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:10px}.metric{background:#101a29;border:1px solid #283950;border-radius:12px;padding:12px}.metric strong{display:block;font-size:21px;margin-top:4px;font-variant-numeric:tabular-nums}.metric .muted{font-size:11px}button{width:100%;border:0;border-radius:10px;padding:13px;font:inherit;font-weight:800;background:#4ee4ac;color:#072719;cursor:pointer;margin-top:12px}button:disabled{background:#27364a;color:#a1b0c4;cursor:default}.coin{margin-top:9px;padding:13px;border:1px solid #283950;border-radius:12px;background:#101a29}.coinname{font-size:17px;font-weight:800}.coinicon{display:inline-grid;place-items:center;background:#26374e;border-radius:10px;width:35px;height:35px;margin-right:9px;color:#bcd8ff;font-size:13px;vertical-align:middle}.levels{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:6px;margin-top:10px}.levels div{background:#0a1220;border-radius:8px;padding:8px;overflow-wrap:anywhere}.levels strong{display:block;font-variant-numeric:tabular-nums;font-size:13px}.notice{font-size:12px;color:#a9bad0;margin-top:10px}.bar{height:5px;border-radius:5px;background:#26364c;margin:12px 0;overflow:hidden}.bar i{display:block;height:100%;width:0%;background:#f8bf65}.chart{width:100%;height:100px;margin:10px 0 0}.footer{text-align:center;color:#8093ae;font-size:11px;padding:20px 0}.error{white-space:pre-wrap;overflow-wrap:anywhere;font-size:11px;color:#f8bf65}.tag{font-size:11px;font-weight:700;padding:4px 7px;border-radius:6px;background:#1c2c40}.sp{margin-top:8px} @media(min-width:700px){.grid{grid-template-columns:repeat(4,minmax(0,1fr))}.layout{display:grid;grid-template-columns:1.3fr 1fr;gap:14px}.layout h2{margin-top:14px}}
</style></head><body><main><header><div><div class="brand">TOLGA<span class="green"> FUTURES</span></div><div class="sub">SWEEP ENGINE · V1.5</div></div><span class="pill" id="connection">BAĞLANIYOR</span></header>
<section class="panel hero"><div class="eyebrow">CANLI RADAR · SANAL İZLEME</div><h1 id="headline">Veri bekleniyor</h1><p id="explain" class="muted">Binance WebSocket · 1 saat / 4 saat teyit</p><div class="sp"><div class="big amber" id="timer">—</div><div class="muted" id="retry"></div></div><div class="bar" id="progress" hidden><i></i></div><button id="scan" disabled>Şimdi Tara</button><div class="flex sp"><span class="muted" id="updated">Son tarama: —</span><span class="muted" id="coverage">0 / 522 coin</span></div><div id="errors" class="error"></div><p id="scanresult" class="notice" aria-live="polite"></p><div class="grid sp"><div class="metric"><span class="muted">MUM EKSİĞİ</span><strong id="missingHistory">—</strong></div><div class="metric"><span class="muted">AKIŞ EKSİĞİ</span><strong id="missingStream">—</strong></div></div></section>
<div class="grid sp"><div class="metric"><span class="muted">TEST EDİLMİŞ REFERANS</span><strong id="fresh" class="green">—</strong></div><div class="metric"><span class="muted">LONG / SHORT</span><strong id="sides">—</strong></div><div class="metric"><span class="muted">KEŞİF ADAYI</span><strong id="discovery">—</strong></div><div class="metric"><span class="muted">CANLI VERİ</span><strong id="streamcount">—</strong></div></div>
<div class="layout"><div><h2>Sinyal radarı <span class="muted">· USDT-M sürekli</span></h2><div class="flex sp"><input id="search" placeholder="Coin ara (BTC, SOL...)" style="background:#101a29;color:#eef4fc;border:1px solid #30415b;border-radius:8px;padding:10px;flex:1;min-width:100px"><select id="filter" style="background:#101a29;color:#eef4fc;padding:10px;border:1px solid #30415b;border-radius:8px"><option value="signals">Adaylar + test edilen</option><option value="all">Tüm sözleşmeler</option><option value="discovery">Keşif adayları</option></select></div><div id="rows"></div><button id="more" hidden>Daha fazla göster</button><p class="notice">Yalnızca kapanmış mumla hesaplanan referanslar gösterilir. Geç giriş ve TP/SL görülen adaylar yeni sinyal sayılmaz. Canlı işlem geçmişi henüz kaydedilmiyor.</p></div>
<div><h2>Backtest performansı</h2><section class="panel" style="margin-top:0"><div class="eyebrow">1 EYLÜL – 9 ARALIK 2026</div><div class="big green">+%34,87</div><div class="muted">1.000 $ → 1.348,72 $ · geçmiş simülasyon</div><svg class="chart" viewBox="0 0 300 90" role="img" aria-label="Geçmiş simülasyon portföyü 1000 dolardan 1348,72 dolara çıktı"><path d="M0 78H300M0 40H300" stroke="#293b50" fill="none"/><path d="M0 78L75 73L150 25L225 8L300 0V90H0Z" fill="#4ee4ac" opacity=".09"/><path d="M0 78L75 73L150 25L225 8L300 0" stroke="#4ee4ac" stroke-width="2.5" fill="none" vector-effect="non-scaling-stroke"/></svg><div class="flex muted"><span>Eyl</span><span>Eki</span><span>Kas</span><span>Ara</span></div><div class="grid sp"><div class="metric"><span class="muted">Başarı</span><strong>%48,94</strong></div><div class="metric"><span class="muted">Düşüş</span><strong>%3,75</strong></div><div class="metric"><span class="muted">İşlem</span><strong>94</strong></div><div class="metric"><span class="muted">Kâr faktörü</span><strong>2,33</strong></div></div><p class="notice">Sadece ETH, AVAX ve XRP portföy testi. Coin seçimi geçmiş veriye dayanıyor. Bu değerler canlı getiri veya bağımsız gelecek testi değildir.</p></section></div></div><div class="footer">TOLGA FUTURES · Public market data · Emir açmaz</div></main>
<script>
const $=id=>document.getElementById(id),coins=['ETHUSDT','AVAXUSDT','XRPUSDT'],names={ETHUSDT:'ETH',AVAXUSDT:'AVAX',XRPUSDT:'XRP'};let state=null,scanBusy=false,limit=30,lastManual="";
const fmt=x=>Number.isFinite(x)?Number(x).toLocaleString('tr-TR',{maximumSignificantDigits:7}):'—';
const dt=x=>new Date(x).toLocaleString('tr-TR',{timeZone:'Europe/Istanbul'});
function el(tag,cls,txt){let e=document.createElement(tag);if(cls)e.className=cls;if(txt!==undefined)e.textContent=txt;return e}
function render(){let s=state||{status:'starting',rows:[],errors:{}},blocked=s.status==='cooldown',stale=!!(s.updated&&Date.now()-s.updated>180000),valid=!blocked&&!stale&&(s.status==='ok'||s.status==='partial'),rows=valid?s.rows:[],fresh=rows.filter(r=>r.status==='NEW_REFERENCE');$('connection').textContent=blocked?'API BEKLEME':valid?(s.analyzed?'RADAR AKTİF':'AKIŞ AKTİF'):'WS BAĞLANIYOR';$('connection').className='pill '+(blocked?'amber':valid?'green':'muted');$('headline').textContent=blocked?'Binance erişim beklemesi':valid?(s.analyzed?(fresh.length?'Yeni referans mevcut':'WebSocket radar çalışıyor'):'Canlı akış var · geçmiş mum bekleniyor'):'Canlı veri bekleniyor';$('explain').textContent=blocked?'418 koruması aktif · yeni istek gönderilmiyor':valid?('Tüm USDT-M · '+(s.analyzed||0)+' analiz hazır'):'WebSocket verisi ve kapanmış mumlar doğrulanana kadar sinyal yok.';$('retry').textContent=s.rest_retry_at?'REST onarım beklemesi: '+dt(s.rest_retry_at)+' · WebSocket ayrı akış':'';$('timer').textContent=blocked?'—':valid?(s.analyzed?'ANALİZ':'VERİ AKIŞI'):'—';$('scan').disabled=blocked||scanBusy||s.status==='starting';$('scan').textContent=blocked?'Binance bekleme süresinde':scanBusy?'Tarama yapılıyor…':'Şimdi Tara';$('updated').textContent='Son tarama: '+(s.updated?dt(s.updated):'—');$('coverage').textContent=(s.analyzed||0)+' / '+(s.total||522)+' analiz';$('streamcount').textContent=(s.stream_count||0)+' / '+(s.total||522);$('discovery').textContent=valid&&s.analyzed?rows.filter(x=>x.status==='DISCOVERY').length:'—';$('fresh').textContent=valid&&s.analyzed?fresh.length:'—';$('sides').textContent=valid&&s.analyzed?fresh.filter(x=>x.side==='LONG').length+' / '+fresh.filter(x=>x.side==='SHORT').length:'—';$('errors').textContent=blocked?'':Object.values(s.errors||{}).join(' · ');$('missingHistory').textContent=Number.isInteger(s.history_missing)?s.history_missing:'—';$('missingStream').textContent=Number.isInteger(s.stream_missing)?s.stream_missing:'—';$('scanresult').textContent=scanBusy?'Mevcut canlı veriler ve mum geçmişi kontrol ediliyor…':lastManual||((s.analyzed||0)===0?'Sinyal yok sonucu değil: henüz analiz için yeterli veri bulunamadı.':'');$('rows').replaceChildren();let universe=s.universe||coins,q=$('search').value.trim().toUpperCase(),f=$('filter').value,bySymbol=new Map(rows.map(r=>[r.symbol,r]));let ordered=[...new Set([...rows.map(r=>r.symbol),...universe])].filter(x=>x.includes(q)).filter(x=>q||f==='all'||(f==='discovery'?bySymbol.get(x)?.status==='DISCOVERY':coins.includes(x)||['NEW_REFERENCE','DISCOVERY'].includes(bySymbol.get(x)?.status)));$('more').hidden=ordered.length<=limit;
for(let symbol of ordered.slice(0,limit)){let r=rows.find(x=>x.symbol===symbol),box=el('article','coin'),top=el('div','flex'),name=el('div','coinname');name.append(el('span','coinicon',(names[symbol]||symbol.replace(/USDT$/,'')).slice(0,5)),document.createTextNode(symbol.replace(/USDT$/,'')+'/USDT'));top.append(name,el('span','tag '+(r?.side==='LONG'?'green':r?.side==='SHORT'?'red':'muted'),r?.side||'—'));box.append(top);if(!r){const p=valid?s.live_quotes?.[symbol]:undefined;if(Number.isFinite(p))box.append(el('strong','sp',fmt(p)));box.append(el('p','notice',blocked?'API beklemede · veri yok':Number.isFinite(p)?'Canlı fiyat mevcut · 299 kapanmış mum bekleniyor':'Güncel WebSocket verisi bekleniyor'));}else{box.append(el('div','flex sp'));box.lastChild.append(el('strong','',fmt(r.price)),el('span','muted',({UP:'Yükselen',DOWN:'Düşen',RANGE:'Yatay'}[r.regime])+' · '+r.volume_ratio.toFixed(2)+'x hacim'));box.append(el('p','notice',({NO_SIGNAL:'Sinyal yok',NEW_REFERENCE:'Yeni referans · kağıt izleme',DISCOVERY:'Keşif adayı · geçmiş testi yok',REFERENCE_ONLY:'Geç giriş · takip dışı',LEVEL_TOUCHED:'TP/SL seviyesi görüldü · takip dışı'}[r.status])));if(!r.tested)box.append(el('p','notice','Deneysel · bu coin için geçmiş strateji doğrulaması yok.'));if(r.side){let levels=el('div','levels');for(let [label,value,cls] of [['Giriş ref.',r.entry,''],['TP',r.tp,'green'],['SL',r.sl,'red']]){let a=el('div');a.append(el('span','muted',label),el('strong',cls,fmt(value)));levels.append(a)}box.append(levels,el('p','notice','Risk / ödül: 1 : '+r.rr.toFixed(2)))}}$('rows').append(box)}tick()}
function tick(){if(state?.status==='cooldown'&&state.retry_at){let n=Math.max(0,Math.ceil((state.retry_at-Date.now())/1000));$('timer').textContent=[Math.floor(n/3600),Math.floor(n%3600/60),n%60].map(x=>String(x).padStart(2,'0')).join(':');}}
async function load(){try{let r=await fetch('/api/status',{cache:'no-store'});if(!r.ok)throw Error('HTTP '+r.status);state=await r.json();render()}catch(e){state={status:'error',rows:[],errors:{network:e.message}};render()}}
$('scan').onclick=async()=>{if(scanBusy||state?.status==='cooldown')return;scanBusy=true;lastManual='';render();try{const res=await fetch('/api/scan',{method:'POST'});const q=await res.json();if(!res.ok)throw Error(q.message||('HTTP '+res.status));lastManual=q.checked+' kontrol · '+q.analyzed+' analiz · '+q.history_missing+' mum eksiği · '+q.stream_missing+' akış eksiği · '+(q.new+q.discovery)+' yeni aday · '+(q.duration_ms/1000).toFixed(2)+' sn';if(!q.analyzed)lastManual+=' | Analiz yapılamadı: veri eksik.';await load()}catch(e){lastManual='Tarama hatası: '+e.message}finally{scanBusy=false;render()}};$('search').oninput=$('filter').onchange=()=>{limit=30;render()};$('more').onclick=()=>{limit+=30;render()};render();load();setInterval(load,5000);setInterval(tick,1000);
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
            result=scan(manual=True)
            if result is None:self.send(409,json.dumps({"message":"Tarama meşgul veya saat değişti; tekrar deneyin"}),"application/json")
            else:self.send(200,json.dumps(result),"application/json")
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
    import io
    assert read_frame(io.BytesIO(b"\x81\x02ok"))==(True,1,b"ok")
    seed=json.loads(Path(__file__).with_name("sweep_seed_20261211.json").read_text())
    assert all(len(seed[c])>=300 and all(b[0]-a[0]==H for a,b in zip(seed[c],seed[c][1:])) for c in TESTED)
    assert len(COINS)==len(set(COINS)) and all(len(g)<=70 for g in GROUPS) and sum(map(len,GROUPS))==len(COINS)
    assert all(stream_path(g).isascii() for g in GROUPS)
    assert all(x.isascii() for g in GROUPS[:-1] for x in g) if UNICODE_COINS else True
    refreshed=json.loads(Path(__file__).with_name("sweep_seed_20261211_09.json").read_text())
    assert all(len(v)>=300 and all(b[0]-a[0]==H for a,b in zip(v,v[1:])) for v in refreshed.values())
    print("self-test passed; universe",len(COINS),"groups",len(GROUPS),"seeded",len(refreshed))
if __name__=="__main__":
    if "--self-test" in sys.argv:self_test()
    else:
        initialize()
        for i,group in enumerate(GROUPS):
            threading.Thread(target=stream_worker,args=(i,group),daemon=True).start()
        threading.Thread(target=repair_worker,daemon=True).start()
        threading.Thread(target=worker,daemon=True).start()
        ThreadingHTTPServer(("0.0.0.0",int(os.getenv("PORT","8080"))),Handler).serve_forever()
