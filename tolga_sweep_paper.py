import os, json, time, math, threading, urllib.request, urllib.error, sys, re
import ssl, socket, struct, base64, hashlib, sqlite3, csv, io, zipfile
from datetime import datetime, timezone, timedelta
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from email.utils import parsedate_to_datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlencode, urlsplit, quote
H=3600000
Q=H//4
MTF_BARS=240
MTF_CACHE={}
TESTED=("ETHUSDT","AVAXUSDT","XRPUSDT")
UNIVERSE=json.loads(Path(__file__).with_name("sweep_universe.json").read_text())
COINS=tuple(dict.fromkeys([*TESTED,*UNIVERSE["symbols"]]))
ASCII_COINS=tuple(x for x in COINS if x.isascii())
UNICODE_COINS=tuple(x for x in COINS if not x.isascii())
GROUPS=[ASCII_COINS[i:i+70] for i in range(0,len(ASCII_COINS),70)]
if UNICODE_COINS:GROUPS.append(UNICODE_COINS)
def stream_path(group):
    return "/market/stream?streams="+"/".join(quote(x.lower()+"@kline_15m",safe="@_") for x in group)
WS_BLOCK_UNTIL=0
WS_CONNECT_LOCK=threading.Lock()
FEE=.0005
SLIP=.0003
LOCK=threading.Lock()
WAKE=threading.Event()
JOB_LOCK=threading.Lock()
JOB={"id":0,"running":False,"phase":"idle","checked":0,"total":0,"round":0,"analyzed":0,"historical":0}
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
PG_URL=os.getenv("SWEEP_DATABASE_URL","")
STREAM_ERRORS={}
ARCHIVE_STATE={"phase":"starting","files":0,"symbols":0,"error":""}
ARCHIVE_DONE=set()
ARCHIVE_LOCK=threading.Lock()
SYMBOL_LOCKS={s:threading.Lock() for s in COINS}
REPAIR_STATE={"phase":"starting","requests":0,"repaired":0,"remaining":len(COINS),"error":""}
REPAIR_WAKE=threading.Event()
ARCHIVE_BLOCK=0
BOOTSTRAP_SEED=json.loads("{\"ETHUSDT\":[[1796936400000,1463.29,1464.95,1456.59,1459.82,95949.074],[1796940000000,1459.82,1463.99,1446.28,1449.27,123588.02],[1796943600000,1449.27,1455.02,1435.28,1448.67,158261.529],[1796947200000,1448.68,1464.9,1444.55,1463.12,145720.636],[1796950800000,1463.13,1465.87,1447.72,1456.98,140197.362],[1796954400000,1456.97,1459.74,1446.13,1447.59,106194.191],[1796958000000,1447.58,1456.41,1437.72,1448.61,212683.916],[1796961600000,1448.6,1459.94,1447.5,1451.1,91020.774],[1796965200000,1451.09,1454.93,1443.1,1444,84520.261],[1796968800000,1443.99,1453.41,1438.16,1448.18,143498.819],[1796972400000,1448.18,1451.79,1428.2,1433.25,218786.9]],\"AVAXUSDT\":[[1796936400000,5.667,5.678,5.627,5.639,330249],[1796940000000,5.639,5.643,5.567,5.593,414566],[1796943600000,5.593,5.6,5.527,5.584,512197],[1796947200000,5.584,5.656,5.582,5.65,322239],[1796950800000,5.65,5.661,5.609,5.636,403788],[1796954400000,5.636,5.64,5.589,5.597,288036],[1796958000000,5.597,5.629,5.564,5.615,337720],[1796961600000,5.614,5.663,5.609,5.618,254442],[1796965200000,5.618,5.632,5.573,5.575,278275],[1796968800000,5.575,5.597,5.546,5.583,359271],[1796972400000,5.583,5.586,5.519,5.543,364049]],\"XRPUSDT\":[[1796936400000,0.7891,0.7903,0.7857,0.7885,20766409.5],[1796940000000,0.7885,0.7896,0.7796,0.7819,18266553.3],[1796943600000,0.7819,0.7835,0.7762,0.7805,19827230.4],[1796947200000,0.7806,0.7849,0.7759,0.7846,20967318.1],[1796950800000,0.7846,0.7862,0.7793,0.7814,17456880.5],[1796954400000,0.7814,0.7814,0.7763,0.7767,15469539.3],[1796958000000,0.7766,0.7821,0.773,0.7797,23549040.6],[1796961600000,0.7797,0.7858,0.779,0.7836,13418438.4],[1796965200000,0.7836,0.7857,0.7798,0.7805,10091532.5],[1796968800000,0.7806,0.7847,0.778,0.7822,14760213.8],[1796972400000,0.7823,0.783,0.7723,0.7744,22800162.5]],\"BTCUSDT\":[[1796936400000,47312.7,47535.5,47175.1,47341.7,7395.522],[1796940000000,47341.6,47447.7,46910,46950.3,7275.635],[1796943600000,46950.2,47246.8,46666.6,46903.5,10417.678],[1796947200000,46903.6,47392.1,46713.4,47332.2,11786.157],[1796950800000,47332.3,47470.5,46979.6,47236.2,8382.105],[1796954400000,47236.3,47254.3,46728.7,46736.8,9373.35],[1796958000000,46736.7,46838.7,46361.1,46627.4,15224.218],[1796961600000,46627.4,47017.7,46585,46671.4,8305.934],[1796965200000,46671.6,46825.6,46561.6,46591,5017.825],[1796968800000,46591.1,46934.4,46455.6,46823.8,7203.499],[1796972400000,46823.8,46918.7,46176.8,46276.1,12608.225]],\"SOLUSDT\":[[1796936400000,58.83,59.01,58.62,58.77,584022.35],[1796940000000,58.77,58.97,58.01,58.18,893875.7],[1796943600000,58.17,58.21,57.62,57.94,1181804.79],[1796947200000,57.94,58.64,57.78,58.62,726359.35],[1796950800000,58.62,58.73,58.04,58.37,685003.46],[1796954400000,58.37,58.39,57.82,57.91,545133.46],[1796958000000,57.91,58.18,57.37,57.95,891002.84],[1796961600000,57.94,58.38,57.82,57.84,482365.11],[1796965200000,57.84,58.05,57.47,57.49,481160.94],[1796968800000,57.49,57.86,57.31,57.64,655256.83],[1796972400000,57.63,57.73,56.6,56.65,1313753.8]],\"BNBUSDT\":[[1796936400000,443.39,444.25,441.9,443.34,14300.74],[1796940000000,443.34,444.2,439.34,440.47,14776.39],[1796943600000,440.46,442.75,437.46,440.88,19449.97],[1796947200000,440.88,445.24,440.5,444.78,22343.19],[1796950800000,444.78,445.5,441.67,443.61,13411],[1796954400000,443.61,443.85,440,440.54,18620.47],[1796958000000,440.53,442.56,438.07,440.78,26993.01],[1796961600000,440.78,444.75,440.43,442.26,15885.53],[1796965200000,442.27,443.52,439.71,440.08,11257.75],[1796968800000,440.07,441.13,438.15,439.85,16076.12],[1796972400000,439.86,441.58,436.23,437.39,21637.86]]}")
UNIVERSE_SET=set(COINS)
class PostgresDB:
    def __enter__(self):
        import psycopg
        self.conn=psycopg.connect(PG_URL,connect_timeout=8)
        return self
    def __exit__(self,typ,value,tb):
        try:
            if typ:self.conn.rollback()
            else:self.conn.commit()
        finally:self.conn.close()
    def execute(self,sql,args=()):
        return self.conn.execute(sql.replace("?","%s"),args)
    def executemany(self,sql,rows):
        with self.conn.cursor() as cur:cur.executemany(sql.replace("?","%s"),rows)
    def executescript(self,script):
        for stmt in script.split(";"):
            if stmt.strip():self.conn.execute(stmt)
def database():
    if PG_URL:return PostgresDB()
    Path(DB).parent.mkdir(parents=True,exist_ok=True)
    return sqlite3.connect(DB,timeout=15)
def persist_block():
    try:
        with database() as db:db.execute("INSERT INTO metadata VALUES('rest_block',?) ON CONFLICT(k) DO UPDATE SET v=excluded.v",(str(BLOCK_UNTIL),))
    except Exception as e:print("block persist:",e,flush=True)
def initialize():
    global BLOCK_UNTIL
    with database() as db:
        db.executescript("CREATE TABLE IF NOT EXISTS candles(s TEXT,t BIGINT,o DOUBLE PRECISION,h DOUBLE PRECISION,l DOUBLE PRECISION,c DOUBLE PRECISION,v DOUBLE PRECISION,PRIMARY KEY(s,t));CREATE TABLE IF NOT EXISTS metadata(k TEXT PRIMARY KEY,v TEXT);")
        old=db.execute("SELECT v FROM metadata WHERE k='rest_block'").fetchone()
        if old:BLOCK_UNTIL=max(BLOCK_UNTIL,int(old[0]))
        for seed_file in sorted(Path(__file__).parent.glob("sweep_seed_*.json")):
            seed=json.loads(seed_file.read_text())
            for symbol,rows in seed.items():
                if symbol not in UNIVERSE_SET:continue
                db.executemany("INSERT INTO candles VALUES(?,?,?,?,?,?,?) ON CONFLICT(s,t) DO NOTHING",[(symbol,*b) for b in rows if int(b[0])+H<=now()])
        for symbol,rows in BOOTSTRAP_SEED.items():
            if symbol in UNIVERSE_SET:
                db.executemany("INSERT INTO candles VALUES(?,?,?,?,?,?,?) ON CONFLICT(s,t) DO UPDATE SET o=excluded.o,h=excluded.h,l=excluded.l,c=excluded.c,v=excluded.v",[(symbol,*b) for b in rows if b[0]+H<=now()])
        for symbol in COINS:
            CACHE[symbol]=list(reversed(db.execute("SELECT t,o,h,l,c,v FROM candles WHERE s=? ORDER BY t DESC LIMIT 1200",(symbol,)).fetchall()))
    persist_block()
    print('CANDLE_STORAGE', 'postgres' if PG_URL else 'local sqlite', 'seeded',sum(bool(v) for v in CACHE.values()),flush=True)
def merge_closed(symbol,rows):
    rows=[tuple(b) for b in rows if b[0]+H<=now()]
    if not rows:return
    # Serialize only this symbol. Network/database I/O must not lock the scanner.
    with SYMBOL_LOCKS[symbol]:
        with FEED_LOCK:
            merged={b[0]:b for b in CACHE.get(symbol,[])}
        merged.update({b[0]:b for b in rows})
        new=sorted(merged.values())[-1200:]
        with database() as db:
            db.executemany("INSERT INTO candles VALUES(?,?,?,?,?,?,?) ON CONFLICT(s,t) DO UPDATE SET o=excluded.o,h=excluded.h,l=excluded.l,c=excluded.c,v=excluded.v",[(symbol,*b) for b in rows])
            db.execute("DELETE FROM candles WHERE s=? AND t<?",(symbol,new[0][0]))
        with FEED_LOCK:CACHE[symbol]=new

def repair_span(missing,cutoff):
    if not missing:return None
    start=min(missing)
    return start,min(299,(cutoff-start)//H)

def repair(symbol):
    global BLOCK_UNTIL,BLOCK_REASON
    if now()<BLOCK_UNTIL:return False
    cutoff=now()//H*H
    span=repair_span(missing_hours(symbol,cutoff),cutoff)
    if not span:return False
    start,limit=span
    # Fetch only from the oldest missing hour through last closed hour.
    url="https://fapi.binance.com/fapi/v1/klines?"+urlencode(dict(symbol=symbol,interval="1h",startTime=start,endTime=cutoff-1,limit=limit))
    REPAIR_STATE["requests"]+=1
    try:
        with urllib.request.urlopen(urllib.request.Request(url,headers={"User-Agent":"TolgaFuturesPaper/1.9"}),timeout=12) as r:raw=json.load(r)
    except urllib.error.HTTPError as e:
        if e.code in (418,429,403,451):
            BLOCK_UNTIL=block_for(e.headers,e.read(4096).decode("utf-8","replace"),418 if e.code in (403,451) else e.code,now())
            BLOCK_REASON="Binance REST "+str(e.code)
            REPAIR_STATE.update(phase="blocked",error=BLOCK_REASON)
            persist_block()
            return True
        raise
    if not isinstance(raw,list):raise ValueError("REST response invalid")
    rows=[]
    for x in raw:
        t=int(x[0]);bar=(t,*map(float,x[1:6]))
        if not start<=t<cutoff or t%H or int(x[6])!=t+H-1 or not all(math.isfinite(v) for v in bar) or min(bar[1:5])<=0 or bar[5]<0 or bar[2]<max(bar[1],bar[4]) or bar[3]>min(bar[1],bar[4]) or bar[2]<bar[3]:raise ValueError("REST invalid OHLCV")
        rows.append(bar)
    merge_closed(symbol,rows)
    if not missing_hours(symbol,cutoff):REPAIR_STATE["repaired"]+=1
    return True

def repair_worker():
    # One global REST worker. Honor Binance ban across restarts. No probing during ban.
    while True:
        cutoff=now()//H*H
        missing=[(s,len(missing_hours(s,cutoff))) for s in COINS]
        missing=[x for x in missing if x[1]]
        REPAIR_STATE.update(remaining=len(missing),phase="blocked" if now()<BLOCK_UNTIL else "repairing" if missing else "ready")
        if now()<BLOCK_UNTIL:
            REPAIR_WAKE.wait(min(60,max(1,(BLOCK_UNTIL-now())/1000)));REPAIR_WAKE.clear();continue
        if not missing:
            REPAIR_WAKE.wait(30);REPAIR_WAKE.clear();continue
        # Tested contracts first; then fill shortest gaps first to maximize real coverage.
        missing.sort(key=lambda x:(x[0] not in TESTED,x[1],x[0]))
        for symbol,_ in missing:
            if now()<BLOCK_UNTIL:break
            try:
                if repair(symbol):
                    REPAIR_STATE["remaining"]=max(0,REPAIR_STATE["remaining"]-int(not missing_hours(symbol,now()//H*H)))
                    if REPAIR_STATE["requests"]%25==0:print("REPAIR_PROGRESS",json.dumps(dict(REPAIR_STATE)),flush=True)
                    time.sleep(3)
            except Exception as e:
                REPAIR_STATE["error"]=str(e)[:160]
                print("repair",symbol,str(e)[:160],flush=True)
                time.sleep(5)
        REPAIR_WAKE.wait(30);REPAIR_WAKE.clear()

def missing_hours(symbol,cutoff):
    with FEED_LOCK:
        have={b[0] for b in CACHE.get(symbol,[])}
    return set(range(cutoff-299*H,cutoff,H))-have

def parse_archive(data,start,end):
    result={}
    with zipfile.ZipFile(io.BytesIO(data)) as z:
        names=[n for n in z.namelist() if n.lower().endswith(".csv")]
        if len(names)!=1 or z.getinfo(names[0]).file_size>2000000:
            raise ValueError("unexpected archive")
        with z.open(names[0]) as raw:
            for r in csv.reader(io.TextIOWrapper(raw,encoding="utf-8-sig")):
                if not r or r[0].lower() in ("open_time","open time"):continue
                if len(r)<7:raise ValueError("invalid archive row")
                t=int(r[0])
                if t>=10**15:t//=1000
                if not start<=t<end:continue
                close=int(r[6])
                if close>=10**15:close//=1000
                b=(t,*map(float,r[1:6]))
                if t%H or close!=t+H-1 or not all(math.isfinite(x) for x in b) or min(b[1:5])<=0 or b[5]<0 or b[2]<max(b[1],b[4]) or b[3]>min(b[1],b[4]) or b[2]<b[3]:
                    raise ValueError("invalid archive OHLCV")
                if t in result and result[t]!=b:raise ValueError("conflicting archive row")
                result[t]=b
    return sorted(result.values())

def archive_file(symbol,period,tag,start,end):
    global ARCHIVE_BLOCK
    key=(symbol,period,tag)
    if key in ARCHIVE_DONE or now()<ARCHIVE_BLOCK:return
    encoded=quote(symbol,safe="")
    url="https://data.binance.vision/data/futures/um/"+period+"/klines/"+encoded+"/1h/"+encoded+"-1h-"+tag+".zip"
    try:
        with urllib.request.urlopen(urllib.request.Request(url,headers={"User-Agent":"TolgaFuturesArchive/1.6"}),timeout=15) as r:
            data=r.read(2000001)
        if len(data)>2000000:raise ValueError("oversized archive")
        rows=parse_archive(data,start,end)
        if rows:
            merge_closed(symbol,rows)
            with ARCHIVE_LOCK:
                ARCHIVE_DONE.add(key)
                ARCHIVE_STATE["files"]+=1
    except urllib.error.HTTPError as e:
        if e.code in (418,429,403,451):
            ARCHIVE_BLOCK=block_for(e.headers,"",418,now())
            ARCHIVE_STATE["error"]="Archive HTTP "+str(e.code)+"; backoff"
        elif e.code!=404:ARCHIVE_STATE["error"]="Archive HTTP "+str(e.code)
    except Exception as e:
        ARCHIVE_STATE["error"]=str(e)[:120]
    finally:
        time.sleep(.8)

def archive_one(symbol):
    if now()<ARCHIVE_BLOCK:return
    cutoff=now()//H*H
    today=datetime.fromtimestamp(cutoff/1000,timezone.utc).replace(hour=0)
    today_ms=int(today.timestamp()*1000)
    missing={t for t in missing_hours(symbol,cutoff) if t<today_ms}
    if missing:
        day=datetime.fromtimestamp(min(missing)/1000,timezone.utc).replace(hour=0)
        tried_months=set()
        while day<today and now()>=ARCHIVE_BLOCK:
            day_ms=int(day.timestamp()*1000)
            if not any(day_ms<=t<day_ms+24*H for t in missing):
                day+=timedelta(days=1);continue
            month=(day.year,day.month)
            if month!=(today.year,today.month) and month not in tried_months:
                tried_months.add(month)
                first=day.replace(day=1)
                nxt=(first+timedelta(days=32)).replace(day=1)
                archive_file(symbol,"monthly",first.strftime("%Y-%m"),int(first.timestamp()*1000),int(nxt.timestamp()*1000))
                missing={t for t in missing_hours(symbol,cutoff) if t<today_ms}
            if any(day_ms<=t<day_ms+24*H for t in missing):
                archive_file(symbol,"daily",day.strftime("%Y-%m-%d"),day_ms,day_ms+24*H)
                missing={t for t in missing_hours(symbol,cutoff) if t<today_ms}
            day+=timedelta(days=1)
    with ARCHIVE_LOCK:
        ARCHIVE_STATE["symbols"]+=1
        if ARCHIVE_STATE["symbols"]%25==0:
            print("ARCHIVE_PROGRESS",json.dumps(dict(ARCHIVE_STATE)),flush=True)

def archive_worker():
    # At most three public archive downloads concurrently, independent of REST.
    while True:
        ARCHIVE_STATE.update(phase="loading",symbols=0)
        with ThreadPoolExecutor(max_workers=3) as pool:
            list(pool.map(archive_one,COINS))
        ARCHIVE_STATE["phase"]="backoff" if now()<ARCHIVE_BLOCK else "cycle complete"
        print("ARCHIVE_PROGRESS",json.dumps(dict(ARCHIVE_STATE)),flush=True)
        time.sleep(1800 if now()>=ARCHIVE_BLOCK else max(60,min(1800,(ARCHIVE_BLOCK-now())/1000)))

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
    if symbol not in UNIVERSE_SET or k.get("i")!="15m" or abs(now()-stamp)>120000:return False
    t=int(k["t"])
    if t%Q or int(k["T"])!=t+Q-1:return False
    bar=(t,float(k["o"]),float(k["h"]),float(k["l"]),float(k["c"]),float(k["v"]))
    if not all(math.isfinite(x) for x in bar) or min(bar[1:5])<=0 or bar[5]<0 or bar[2]<max(bar[1],bar[4]) or bar[3]>min(bar[1],bar[4]):return False
    if k.get("x"):
        merge_quarters(symbol,[bar])
    else:
        with FEED_LOCK:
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
    row=dict(regime=reg,volume_ratio=vr,price=price,cutoff=cutoff,status="NO_SIGNAL",reason="Yapısal süpürme koşulu oluşmadı")
    if atr<=0 or vr<1.1:
        row["reason"]="ATR geçersiz" if atr<=0 else "Hacim oranı 1.10 altında"
        return row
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
    if min(entry,sl,tp)<=0 or risk<=0 or reward/risk<1.5 or not .004<=risk/entry<=.045:
        row["reason"]="Risk/ödül veya stop mesafesi filtresi"
        return row
    # Backtest entry is next hourly open. It is not a live execution quote.
    touched=(k[-1][3]<=sl or k[-1][2]>=tp) if d==1 else (k[-1][2]>=sl or k[-1][3]<=tp)
    late=abs(price-entry)>risk*.15 or now()-cutoff>5*60000
    row.update(reason="Yapısal giriş koşulu oluştu",status="LEVEL_TOUCHED" if touched else "REFERENCE_ONLY" if late else "NEW_REFERENCE",side="LONG" if d==1 else "SHORT",entry=entry,sl=sl,tp=tp,rr=reward/risk,reference_risk_pct=100*risk/entry)
    return row
def ema(values,n):
    x=values[0]
    for v in values[1:]:x+=(v-x)*2/(n+1)
    return x

def detail_history(hist,cutoff):
    tail=[]
    for b in reversed(hist):
        if tail and tail[-1][0]-b[0]!=H:break
        tail.append(b)
    recent=list(reversed(tail))
    bars=recent
    # If today's live segment is separated by a gap, show the latest older
    # contiguous history as historical-only diagnostics, never as a live signal.
    if len(bars)<299:
        segment=[]
        for b in reversed(hist):
            if segment and segment[-1][0]-b[0]!=H:
                if len(segment)>=299:break
                segment=[]
            segment.append(b)
        if len(segment)>=299:bars=list(reversed(segment))
    latest=bars[-1][0]+H if bars else 0
    base={"bars":len(bars),"recent_bars":len(recent),"asof":latest,"gap_hours":max(0,(cutoff-latest)//H) if latest else None}
    if len(bars)<299:return base
    close=[b[4] for b in bars]
    e20=ema(close,20);e50=ema(close,50)
    atr=0;gain=loss=0
    for i,b in enumerate(bars):
        prev=bars[i-1][4] if i else b[1]
        tr=max(b[2]-b[3],abs(b[2]-prev),abs(b[3]-prev))
        atr=tr if not i else (atr*13+tr)/14
        if i:
            change=b[4]-prev
            gain=(gain*13+max(0,change))/14
            loss=(loss*13+max(0,-change))/14
    rsi=100-100/(1+gain/loss) if loss else (100 if gain else 50)
    h4=[bars[i][4] for i in range(3,len(bars)) if bars[i][0]//H%4==3 and bars[i-3][0]==bars[i][0]-3*H]
    e4a=ema(h4,20);e4b=ema(h4,50)
    mean=sum(b[5] for b in bars[-25:-1])/24
    base.update(ema20=e20,ema50=e50,rsi=rsi,atr_pct=100*atr/close[-1],trend1="UP" if e20>e50 else "DOWN" if e20<e50 else "RANGE",trend4="UP" if e4a>e4b else "DOWN" if e4a<e4b else "RANGE",support=min(b[3] for b in bars[-25:-1]),resistance=max(b[2] for b in bars[-25:-1]),support48=min(b[3] for b in bars[-49:-1]),resistance48=max(b[2] for b in bars[-49:-1]),volume_ratio=bars[-1][5]/mean if mean else 0,closed_price=close[-1])
    return base

def legacy_scan(manual=False):
    if not LOCK.acquire(timeout=10 if manual else 0):return None
    started=now()
    try:
        cutoff=now()//H*H;rows=[];errors={};stream_count=0;live_quotes={};history_count=0;historical=0;diagnostics={}
        for idx,symbol in enumerate(COINS):
            with FEED_LOCK:
                stamp,live=LIVE.get(symbol,(0,None))
                hist=[x for x in CACHE.get(symbol,[]) if x[0]<cutoff]
            fresh=bool(live and now()-stamp<=30000 and live[0]==cutoff)
            if fresh:
                stream_count+=1
                live_quotes[symbol]=live[4]
            try:
                d=detail_history(hist,cutoff)
                d["live"]=fresh
                d["status"]="WAIT_HISTORY" if d["bars"]<299 else "HISTORICAL" if d["asof"]!=cutoff else "WAIT_STREAM" if not fresh else "READY"
                diagnostics[symbol]=d
                if d["bars"]>=299 and d["status"]!="READY":historical+=1
                if d["status"]=="READY":
                    history_count+=1
                    tail=hist[-d["bars"]:]
                    row=evaluate(tail+[live],cutoff)
                    row.update(symbol=symbol,tested=symbol in TESTED)
                    if symbol not in TESTED and row["status"]=="NEW_REFERENCE":row["status"]="DISCOVERY"
                    rows.append(row)
            except Exception as e:
                diagnostics[symbol]={"status":"ERROR","error":str(e)[:160],"live":fresh}
                if len(errors)<10:errors[symbol]=str(e)[:160]
            if manual:JOB.update(checked=idx+1,analyzed=len(rows),historical=historical,symbol=symbol)
        if now()//H*H!=cutoff:return None
        errors.update({"WS "+str(k+1):v for k,v in list(STREAM_ERRORS.copy().items())})
        rows.sort(key=lambda x:(x["status"] not in ("NEW_REFERENCE","DISCOVERY"),not x["tested"],-x.get("rr",0),-x["volume_ratio"]))
        missing=sum(d.get("status") in ("WAIT_HISTORY","HISTORICAL") and d.get("live") for d in diagnostics.values())
        result={"checked":len(COINS),"analyzed":len(rows),"historical":historical,"stream_count":stream_count,"history_missing":missing,"stream_missing":len(COINS)-stream_count,"duration_ms":now()-started,"new":sum(x["status"]=="NEW_REFERENCE" for x in rows),"discovery":sum(x["status"]=="DISCOVERY" for x in rows)}
        STATE.update(status="ok" if len(rows)==len(COINS) else "partial" if stream_count else "connecting",rows=rows,diagnostics=diagnostics,errors=errors,updated=now(),cutoff=cutoff,retry_at=0,rest_retry_at=BLOCK_UNTIL if now()<BLOCK_UNTIL else 0,source="Binance WebSocket + Public Archive",archive=dict(ARCHIVE_STATE),repair=dict(REPAIR_STATE),storage="postgres" if PG_URL else "local sqlite",stream_at=STREAM_AT,stream_count=stream_count,live_quotes=live_quotes,history_ready=history_count,analyzed=len(rows),historical=historical,universe=list(COINS),total=len(COINS),universe_asof=UNIVERSE["asof"],ws_groups=len(GROUPS),scan_phase="complete",scan_duration_ms=now()-started,history_missing=missing,stream_missing=len(COINS)-stream_count)
        return result
    finally:LOCK.release()


def mtf_init():
    with database() as db:
        db.execute("CREATE TABLE IF NOT EXISTS quarters(s TEXT,t BIGINT,o DOUBLE PRECISION,h DOUBLE PRECISION,l DOUBLE PRECISION,c DOUBLE PRECISION,v DOUBLE PRECISION,PRIMARY KEY(s,t))")
        for s in COINS:
            MTF_CACHE[s]=list(reversed(db.execute("SELECT t,o,h,l,c,v FROM quarters WHERE s=? ORDER BY t DESC LIMIT 260",(s,)).fetchall()))
    print("MTF_STORAGE",sum(bool(v) for v in MTF_CACHE.values()),flush=True)

def merge_quarters(s,rows):
    rows=[tuple(b) for b in rows if b[0]+Q<=now()]
    if not rows:return
    with SYMBOL_LOCKS[s]:
        with FEED_LOCK:z={b[0]:b for b in MTF_CACHE.get(s,[])}
        z.update({b[0]:b for b in rows})
        new=sorted(z.values())[-260:]
        with database() as db:
            db.executemany("INSERT INTO quarters VALUES(?,?,?,?,?,?,?) ON CONFLICT(s,t) DO UPDATE SET o=excluded.o,h=excluded.h,l=excluded.l,c=excluded.c,v=excluded.v",[(s,*b) for b in rows])
            db.execute("DELETE FROM quarters WHERE s=? AND t<?",(s,new[0][0]))
        with FEED_LOCK:MTF_CACHE[s]=new

def quarter_tail(rows,cut):
    z={b[0]:b for b in rows if b[0]<cut}
    out=[]
    for t in range(cut-Q,cut-(MTF_BARS+1)*Q,-Q):
        if t not in z:break
        out.append(z[t])
    return list(reversed(out))

def mtf_repair(s):
    global BLOCK_UNTIL,BLOCK_REASON
    if now()<BLOCK_UNTIL:return False
    cut=now()//Q*Q
    with FEED_LOCK:have={b[0] for b in MTF_CACHE.get(s,[])}
    missing=[t for t in range(cut-MTF_BARS*Q,cut,Q) if t not in have]
    if not missing:return False
    start=min(missing);limit=(cut-start)//Q
    url="https://fapi.binance.com/fapi/v1/klines?"+urlencode(dict(symbol=s,interval="15m",startTime=start,endTime=cut-1,limit=limit))
    REPAIR_STATE["requests"]+=1
    try:
        with urllib.request.urlopen(urllib.request.Request(url,headers={"User-Agent":"TolgaFuturesMTF/2.0"}),timeout=12) as resp:raw=json.load(resp)
    except urllib.error.HTTPError as e:
        if e.code in (418,429,403,451):
            BLOCK_UNTIL=block_for(e.headers,e.read(4096).decode("utf-8","replace"),418 if e.code in (403,451) else e.code,now())
            BLOCK_REASON="Binance REST "+str(e.code)
            REPAIR_STATE.update(phase="blocked",error=BLOCK_REASON)
            persist_block()
            return False
        raise
    if not isinstance(raw,list):raise ValueError("REST response invalid")
    rows=[]
    for x in raw:
        t=int(x[0]);b=(t,*map(float,x[1:6]))
        if not start<=t<cut or t%Q or int(x[6])!=t+Q-1 or not all(math.isfinite(v) for v in b) or min(b[1:5])<=0 or b[5]<0 or b[2]<max(b[1],b[4]) or b[3]>min(b[1],b[4]) or b[2]<b[3]:raise ValueError("REST invalid OHLCV")
        rows.append(b)
    merge_quarters(s,rows)
    with FEED_LOCK:ready=len(quarter_tail(MTF_CACHE.get(s,[]),cut))==MTF_BARS
    if ready:REPAIR_STATE["repaired"]+=1
    return True

def mtf_repair_worker():
    while True:
        cut=now()//Q*Q
        with FEED_LOCK:missing=[s for s in COINS if len(quarter_tail(MTF_CACHE.get(s,[]),cut))<MTF_BARS]
        REPAIR_STATE.update(remaining=len(missing),phase="blocked" if now()<BLOCK_UNTIL else "repairing" if missing else "ready")
        if now()<BLOCK_UNTIL:
            REPAIR_WAKE.wait(min(60,max(1,(BLOCK_UNTIL-now())/1000)));REPAIR_WAKE.clear();continue
        for s in missing:
            if now()<BLOCK_UNTIL:break
            try:
                if mtf_repair(s):
                    with FEED_LOCK:ready=len(quarter_tail(MTF_CACHE.get(s,[]),now()//Q*Q))==MTF_BARS
                    if ready:REPAIR_STATE["remaining"]=max(0,REPAIR_STATE["remaining"]-1)
                    if REPAIR_STATE["requests"]%25==0:print("MTF_REPAIR",json.dumps(dict(REPAIR_STATE)),flush=True)
            except Exception as e:
                REPAIR_STATE["error"]=str(e)[:160]
                print("mtf repair",s,str(e)[:160],flush=True)
            time.sleep(1.2)
        REPAIR_WAKE.wait(15 if missing else 30);REPAIR_WAKE.clear()

def aggregate_quarters(rows,n):
    out=[];step=n*Q
    for i in range(len(rows)-n+1):
        z=rows[i:i+n]
        if z[0][0]%step or any(b[0]!=z[0][0]+j*Q for j,b in enumerate(z)):continue
        out.append((z[0][0],z[0][1],max(b[2] for b in z),min(b[3] for b in z),z[-1][4],sum(b[5] for b in z)))
    return out

def mtf_features(rows):
    close=[b[4] for b in rows]
    e9=ema(close,9);e21=ema(close,21);e50=ema(close,50)
    atr=gain=loss=0.
    for i,b in enumerate(rows):
        prev=close[i-1] if i else b[1];tr=max(b[2]-b[3],abs(b[2]-prev),abs(b[3]-prev))
        atr=tr if not i else (13*atr+tr)/14
        if i:
            gain=(13*gain+max(0,b[4]-prev))/14
            loss=(13*loss+max(0,prev-b[4]))/14
    rsi=100-100/(1+gain/loss) if loss else (100 if gain else 50)
    v=sum(b[5] for b in rows[-21:-1])/20
    return dict(c=close[-1],e9=e9,e21=e21,e50=e50,atr=atr,rsi=rsi,mom=close[-1]-close[-4],body=close[-1]-rows[-1][1],vol=rows[-1][5]/v if v else 0)

def alignment(f,d):
    return 20*sum((d*(f["e9"]-f["e21"])>0,d*(f["c"]-f["e21"])>0,d*f["mom"]>0,d*(f["rsi"]-50)>0,d*f["body"]>0))

def pivot_levels(rows,d):
    j=2 if d>0 else 3
    return [b[j] for i,b in enumerate(rows) if 2<=i<len(rows)-2 and all(d*b[j]>=d*rows[k][j] for k in (i-2,i-1,i+1,i+2))]

def mtf_evaluate(q,cut,live=None):
    if len(q)!=MTF_BARS or q[-1][0]!=cut-Q or any(b[0]-a[0]!=Q for a,b in zip(q,q[1:])):raise ValueError("Eksik 15dk mum")
    h=aggregate_quarters(q,4);m=aggregate_quarters(q,2)
    if len(h)<50 or len(m)<100 or h[-1][0]+H!=cut//H*H or m[-1][0]+2*Q!=cut//(2*Q)*(2*Q):raise ValueError("Eksik 30dk/1s mum")
    f=[mtf_features(z) for z in (q,m,h)]
    a,b,k=f;p=a["c"]
    if min(x["atr"] for x in f)<=0:raise ValueError("ATR geçersiz")
    regime="UP" if k["e9"]>k["e21"] and k["c"]>k["e21"] else "DOWN" if k["e9"]<k["e21"] and k["c"]<k["e21"] else "RANGE"
    row=dict(status="NO_SIGNAL",reason="Üç zaman dilimi aynı yönde teyit vermedi",price=live[4] if live else p,regime=regime,volume_ratio=a["vol"],cutoff=cut,mtf=True,bars15=len(q),bars30=len(m),bars60=len(h))
    possible=[]
    for d in (1,-1):
        scores=[alignment(x,d) for x in f]
        if min(scores)<60 or any(d*(x["e9"]-x["e21"])<=0 or d*(x["c"]-x["e21"])<=0 for x in (b,k)):continue
        if d*a["body"]<=0 or d*a["mom"]<=0 or a["vol"]<.8:continue
        if d*(p-a["e9"])>1.5*a["atr"]:continue
        score=round(.35*scores[0]+.30*scores[1]+.35*scores[2])
        possible.append((score,d,scores))
    if not possible:return row
    score,d,scores=max(possible)
    row.update(score=score,tf_scores=dict(m15=scores[0],m30=scores[1],h1=scores[2]))
    swing=min(x[3] for x in q[-12:]) if d>0 else max(x[2] for x in q[-12:])
    sl=swing-d*.25*a["atr"];risk=d*(p-sl)
    levels=[v for v in pivot_levels(m,d)+pivot_levels(h,d) if d*(v-p)>.25*a["atr"]]
    if not levels or risk<=0 or not .002<=risk/p<=.055:
        row["reason"]="Yapısal destek/direnç veya stop mesafesi uygun değil";return row
    target=min(levels,key=lambda v:d*(v-p))-d*.1*a["atr"];reward=d*(target-p)
    if min(p,sl,target)<=0 or reward/risk<1.3:
        row["reason"]="İlk yapısal hedefte risk/ödül 1.3 altında";return row
    status="DISCOVERY"
    if live is None:status="REFERENCE_ONLY"
    elif (live[3]<=sl or live[2]>=target) if d>0 else (live[2]>=sl or live[3]<=target):status="LEVEL_TOUCHED"
    elif abs(live[4]-p)>.35*risk or d*(live[4]-sl)<=0 or d*(target-live[4])<=0:status="REFERENCE_ONLY"
    row.update(status=status,side="LONG" if d>0 else "SHORT",entry=p,sl=sl,tp=target,rr=reward/risk,reference_risk_pct=100*risk/p,target_pct=100*reward/p,reason="15dk + 30dk + 1s kapanış teyidi; puan olasılık değildir")
    return row

def scan(manual=False):
    if not LOCK.acquire(timeout=10 if manual else 0):return None
    started=now()
    try:
        cut=now()//Q*Q;rows=[];errors={};quotes={};diagnostics={}
        for idx,s in enumerate(COINS):
            with FEED_LOCK:
                stamp,live=LIVE.get(s,(0,None));hist=MTF_CACHE.get(s,[])[:]
            fresh=bool(live and now()-stamp<=30000 and live[0]==cut)
            if fresh:quotes[s]=live[4]
            tail=quarter_tail(hist,cut)
            d=dict(bars=len(tail),asof=tail[-1][0]+Q if tail else 0,live=fresh,status="WAIT_HISTORY")
            if len(tail)==MTF_BARS:
                try:
                    row=mtf_evaluate(tail,cut,live if fresh else None)
                    row.update(symbol=s,tested=False)
                    rows.append(row);d.update(status="READY",trend1=row["regime"])
                except Exception as e:
                    d.update(status="ERROR",error=str(e)[:160])
                    if len(errors)<10:errors[s]=str(e)[:160]
            diagnostics[s]=d
            if manual:JOB.update(checked=idx+1,analyzed=len(rows),historical=0,symbol=s)
        if now()//Q*Q!=cut:return None
        rows.sort(key=lambda x:(x["status"]!="DISCOVERY",-x.get("score",0),-x.get("rr",0),x["symbol"]))
        missing=len(COINS)-len(rows)
        active=[x for x in rows if x["status"]=="DISCOVERY"]
        result=dict(checked=len(COINS),analyzed=len(rows),historical=0,stream_count=len(quotes),history_missing=missing,stream_missing=len(COINS)-len(quotes),duration_ms=now()-started,new=0,discovery=len(active))
        STATE.update(status="ok" if not missing else "partial" if rows or quotes else "connecting",rows=rows,diagnostics=diagnostics,errors=errors,updated=now(),cutoff=cut,retry_at=0,rest_retry_at=BLOCK_UNTIL if now()<BLOCK_UNTIL else 0,source="Binance closed 15m / aggregated 30m / 1h",archive=dict(ARCHIVE_STATE),repair=dict(REPAIR_STATE),storage="postgres" if PG_URL else "local sqlite",stream_at=STREAM_AT,stream_count=len(quotes),live_quotes=quotes,history_ready=len(rows),analyzed=len(rows),historical=0,universe=list(COINS),total=len(COINS),universe_asof=UNIVERSE["asof"],ws_groups=len(GROUPS),scan_phase="complete",scan_duration_ms=now()-started,history_missing=missing,stream_missing=len(COINS)-len(quotes))
        return result
    finally:LOCK.release()


def deep_job():
    # Keep the manual scan open while the conservative repair worker is making progress.
    deadline=time.monotonic()+2700
    result=None
    try:
        while True:
            JOB.update(phase="analyzing",checked=0,round=JOB["round"]+1)
            result=scan(manual=True)
            if result and result["analyzed"]==len(COINS):break
            if time.monotonic()>=deadline:break
            if now()<BLOCK_UNTIL:
                JOB["partial_reason"]="Binance REST engeli; güncel mumlar tamamlanamadı."
                break
            if result and REPAIR_STATE["phase"]=="ready" and ARCHIVE_STATE["phase"]=="cycle complete" and result["history_missing"]==0 and JOB["round"]>=3:
                JOB["partial_reason"]="Bazı sözleşmelerde güncel WebSocket verisi alınamadı."
                break
            JOB.update(phase="waiting_data",repair_remaining=REPAIR_STATE["remaining"])
            for _ in range(10):
                if time.monotonic()>=deadline:break
                time.sleep(1)
        if result:
            result["elapsed_ms"]=now()-JOB["started"]
            result["partial_reason"]=JOB.get("partial_reason","Tam canlı kapsam sağlanmadı" if result["analyzed"]<len(COINS) else "")
            STATE.update(manual_result=result,manual_at=now())
            JOB.update(result=result,phase="complete" if result["analyzed"]==len(COINS) else "partial")
            print("DEEP_SCAN",json.dumps(result),flush=True)
        else:JOB.update(phase="error",error="Saat değişimi veya tarama çakışması; tekrar deneyin")
    except Exception as e:
        JOB.update(phase="error",error=str(e)[:160])
        print("DEEP_SCAN_ERROR",str(e),flush=True)
    finally:
        with JOB_LOCK:JOB["running"]=False

def start_job():
    with JOB_LOCK:
        if JOB["running"]:return dict(JOB)
        ident=JOB["id"]+1
        JOB.clear()
        JOB.update(id=ident,running=True,phase="queued",checked=0,total=len(COINS),round=0,analyzed=0,historical=0,started=now())
        REPAIR_WAKE.set()
        threading.Thread(target=deep_job,daemon=True).start()
        return dict(JOB)

def worker():
    while True:
        try:
            if not JOB["running"]:
                result=scan()
                if result and (not STATE.get("first_report") and result["stream_count"]>=min(100,len(COINS)) or result["analyzed"]!=STATE.get("reported_coverage",-1) and now()-STATE.get("coverage_log_at",0)>=60000):
                    STATE.update(first_report=True,reported_coverage=result["analyzed"],coverage_log_at=now())
                    print("AUTO_SCAN_READY",json.dumps(result),flush=True)
        except Exception as e:print("AUTO_SCAN_ERROR",str(e)[:160],flush=True)
        WAKE.wait(15)
        WAKE.clear()

PAGE=r"""<!doctype html><html lang="tr"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta name="theme-color" content="#0a101b"><title>Tolga Futures | Sweep V2.0 MTF</title><style>
*{box-sizing:border-box}body{margin:0;background:#0a101b;color:#eef4fc;font:14px/1.5 system-ui,-apple-system,sans-serif}main{max-width:1040px;margin:auto;padding:20px 16px 48px}header,.flex{display:flex;justify-content:space-between;align-items:center;gap:10px;flex-wrap:wrap}.brand{font-weight:800;font-size:24px;letter-spacing:-1px}.sub,.muted{color:#93a5bd;font-size:12px}.pill{border:1px solid #30415b;border-radius:20px;padding:5px 10px;font-size:11px;font-weight:700;color:#b9c8dd}.green{color:#4ee4ac}.red{color:#ff7c88}.amber{color:#f8bf65}.blue{color:#8bb6ff}.panel{border:1px solid #24344a;border-radius:16px;background:#121d2d;padding:16px;margin-top:14px}.hero{background:linear-gradient(135deg,#172c43,#101b2c 65%)}h1,h2,p{margin:0}h1{font-size:25px;letter-spacing:-.7px;margin:7px 0}h2{font-size:16px;margin:20px 0 8px}.eyebrow{font-size:10px;font-weight:800;letter-spacing:1.7px;color:#9bb3cf}.big{font-weight:800;font-size:28px;font-variant-numeric:tabular-nums;letter-spacing:-.7px}.grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:10px}.metric{background:#101a29;border:1px solid #283950;border-radius:12px;padding:12px}.metric strong{display:block;font-size:21px;margin-top:4px;font-variant-numeric:tabular-nums}.metric .muted{font-size:11px}button{width:100%;border:0;border-radius:10px;padding:13px;font:inherit;font-weight:800;background:#4ee4ac;color:#072719;cursor:pointer;margin-top:12px}button:disabled{background:#27364a;color:#a1b0c4;cursor:default}.coin{margin-top:9px;padding:13px;border:1px solid #283950;border-radius:12px;background:#101a29}.coinname{font-size:17px;font-weight:800}.coinicon{display:inline-grid;place-items:center;background:#26374e;border-radius:10px;width:35px;height:35px;margin-right:9px;color:#bcd8ff;font-size:13px;vertical-align:middle}.levels{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:6px;margin-top:10px}.levels div{background:#0a1220;border-radius:8px;padding:8px;overflow-wrap:anywhere}.levels strong{display:block;font-variant-numeric:tabular-nums;font-size:13px}.notice{font-size:12px;color:#a9bad0;margin-top:10px}.bar{height:5px;border-radius:5px;background:#26364c;margin:12px 0;overflow:hidden}.bar i{display:block;height:100%;width:0%;background:#f8bf65}.chart{width:100%;height:100px;margin:10px 0 0}.footer{text-align:center;color:#8093ae;font-size:11px;padding:20px 0}.error{white-space:pre-wrap;overflow-wrap:anywhere;font-size:11px;color:#f8bf65}.tag{font-size:11px;font-weight:700;padding:4px 7px;border-radius:6px;background:#1c2c40}.sp{margin-top:8px} @media(min-width:700px){.grid{grid-template-columns:repeat(4,minmax(0,1fr))}.layout{display:grid;grid-template-columns:1.3fr 1fr;gap:14px}.layout h2{margin-top:14px}}
</style></head><body><main><header><div><div class="brand">TOLGA<span class="green"> FUTURES</span></div><div class="sub">SWEEP ENGINE · V2.0 MTF</div></div><span class="pill" id="connection">BAĞLANIYOR</span></header>
<section class="panel hero"><div class="eyebrow">CANLI RADAR · SANAL İZLEME</div><h1 id="headline">Veri bekleniyor</h1><p id="explain" class="muted">Binance · 15 dk / 30 dk / 1 saat kapanış teyidi</p><div class="sp"><div class="big amber" id="timer">—</div><div class="muted" id="retry"></div></div><div class="bar" id="progress" hidden><i></i></div><button id="scan">Detaylı Tara</button><div id="jobstatus" class="notice" role="status" aria-live="polite">Tarama başlatılmadı.</div><div class="metric sp"><span class="muted">ÜÇ ZAMAN DİLİMİ · TAM KAPSAM</span><strong id="historical">—</strong></div><div class="flex sp"><span class="muted" id="updated">Son tarama: —</span><span class="muted" id="coverage">0 / 522 coin</span></div><div id="errors" class="error"></div><p id="scanresult" class="notice" aria-live="polite"></p><div class="grid sp"><div class="metric"><span class="muted">MUM EKSİĞİ</span><strong id="missingHistory">—</strong></div><div class="metric"><span class="muted">AKIŞ EKSİĞİ</span><strong id="missingStream">—</strong></div></div></section>
<div class="grid sp"><div class="metric"><span class="muted">BTC / USDT</span><strong id="btc">—</strong></div><div class="metric"><span class="muted">BTC 1S TREND</span><strong id="btctrend" style="font-size:15px">—</strong></div><div class="metric"><span class="muted">3/3 TEYİTLİ ADAY</span><strong id="fresh" class="green">—</strong></div><div class="metric"><span class="muted">LONG / SHORT</span><strong id="sides">—</strong></div><div class="metric"><span class="muted">KEŞİF ADAYI</span><strong id="discovery">—</strong></div><div class="metric"><span class="muted">CANLI VERİ</span><strong id="streamcount">—</strong></div></div>
<div class="layout"><div><h2>AKTİF SİNYALLER <span class="muted">· USDT-M sürekli</span></h2><div id="signalSummary" class="notice"></div><div class="flex sp"><input id="search" placeholder="Coin ara (BTC, SOL...)" style="background:#101a29;color:#eef4fc;border:1px solid #30415b;border-radius:8px;padding:10px;flex:1;min-width:100px"><select id="filter" style="background:#101a29;color:#eef4fc;padding:10px;border:1px solid #30415b;border-radius:8px"><option value="signals">Aktif sinyaller</option><option value="long">LONG adayları</option><option value="short">SHORT adayları</option><option value="discovery">Keşif adayları</option><option value="all">Tüm coinler (isteğe bağlı)</option></select></div><div id="rows"></div><button id="more" hidden>Daha fazla göster</button><p class="notice">Yalnızca kapanmış mumla hesaplanan referanslar gösterilir. Geç giriş ve TP/SL görülen adaylar yeni sinyal sayılmaz. Canlı işlem geçmişi henüz kaydedilmiyor.</p></div>
<div><h2>Önceki motorun backtesti (V2.0 değil)</h2><section class="panel" style="margin-top:0"><div class="eyebrow">1 EYLÜL – 9 ARALIK 2026</div><div class="big green">+%34,87</div><div class="muted">1.000 $ → 1.348,72 $ · geçmiş simülasyon</div><svg class="chart" viewBox="0 0 300 90" role="img" aria-label="Geçmiş simülasyon portföyü 1000 dolardan 1348,72 dolara çıktı"><path d="M0 78H300M0 40H300" stroke="#293b50" fill="none"/><path d="M0 78L75 73L150 25L225 8L300 0V90H0Z" fill="#4ee4ac" opacity=".09"/><path d="M0 78L75 73L150 25L225 8L300 0" stroke="#4ee4ac" stroke-width="2.5" fill="none" vector-effect="non-scaling-stroke"/></svg><div class="flex muted"><span>Eyl</span><span>Eki</span><span>Kas</span><span>Ara</span></div><div class="grid sp"><div class="metric"><span class="muted">Başarı</span><strong>%48,94</strong></div><div class="metric"><span class="muted">Düşüş</span><strong>%3,75</strong></div><div class="metric"><span class="muted">İşlem</span><strong>94</strong></div><div class="metric"><span class="muted">Kâr faktörü</span><strong>2,33</strong></div></div><p class="notice">Sadece ETH, AVAX ve XRP portföy testi. Coin seçimi geçmiş veriye dayanıyor. Bu değerler canlı getiri veya bağımsız gelecek testi değildir.</p></section></div></div><div class="footer">TOLGA FUTURES · Public market data · Emir açmaz</div></main>
<script>
const $=id=>document.getElementById(id),coins=['ETHUSDT','AVAXUSDT','XRPUSDT'],names={ETHUSDT:'ETH',AVAXUSDT:'AVAX',XRPUSDT:'XRP'};let state=null,scanBusy=false,limit=12,lastManual="",job=null;
const fmt=x=>Number.isFinite(x)?Number(x).toLocaleString('tr-TR',{maximumSignificantDigits:7}):'—';
const dt=x=>new Date(x).toLocaleString('tr-TR',{timeZone:'Europe/Istanbul'});
function el(tag,cls,txt){let e=document.createElement(tag);if(cls)e.className=cls;if(txt!==undefined)e.textContent=txt;return e}
function render(){let s=state||{status:'starting',rows:[],errors:{}},blocked=s.status==='cooldown',stale=!!(s.updated&&Date.now()-s.updated>180000),valid=!blocked&&!stale&&(s.status==='ok'||s.status==='partial'),rows=valid?s.rows:[],fresh=rows.filter(r=>r.status==='DISCOVERY');$('connection').textContent=blocked?'API BEKLEME':valid?(s.analyzed?'RADAR AKTİF':'AKIŞ AKTİF'):'WS BAĞLANIYOR';$('connection').className='pill '+(blocked?'amber':valid?'green':'muted');$('headline').textContent=blocked?'Binance erişim beklemesi':valid?(s.analyzed?(fresh.length?'Yeni referans mevcut':'WebSocket radar çalışıyor'):'Canlı akış var · geçmiş mum bekleniyor'):'Canlı veri bekleniyor';$('explain').textContent=blocked?'418 koruması aktif · yeni istek gönderilmiyor':valid?('Tüm USDT-M · '+(s.analyzed||0)+' analiz hazır'):'WebSocket verisi ve kapanmış mumlar doğrulanana kadar sinyal yok.';$('retry').textContent=s.rest_retry_at?'REST onarım beklemesi: '+dt(s.rest_retry_at)+' · WebSocket ayrı akış':'';if(false&&s.archive){$('retry').textContent+=' | Arşiv: '+s.archive.symbols+'/'+(s.total||522)+' · '+s.archive.files+' dosya · '+s.archive.phase+' | '+(s.storage==='postgres'?'Kalıcı DB':'Yerel geçici DB');}if(s.repair){$('retry').textContent+=' | REST: '+({blocked:'engelli',repairing:'eksik mumlar onarılıyor',ready:'hazır'}[s.repair.phase]||s.repair.phase)+' · '+s.repair.remaining+' coin eksik';}$('timer').textContent=blocked?'—':valid?(s.analyzed?'ANALİZ':'VERİ AKIŞI'):'—';$('scan').disabled=scanBusy||!!job?.running;$('scan').textContent=job?.running?'Detaylı tarama sürüyor…':scanBusy?'Başlatılıyor…':'Detaylı Tara';$('historical').textContent=(s.analyzed||0)+' / '+(s.total||522);$('updated').textContent='Son tarama: '+(s.updated?dt(s.updated):'—');$('coverage').textContent=(s.analyzed||0)+' / '+(s.total||522)+' analiz';$('streamcount').textContent=(s.stream_count||0)+' / '+(s.total||522);$('discovery').textContent=valid&&s.analyzed?rows.filter(x=>x.status==='DISCOVERY').length:'—';$('fresh').textContent=valid&&s.analyzed?fresh.length:'—';$('sides').textContent=valid&&s.analyzed?fresh.filter(x=>x.side==='LONG').length+' / '+fresh.filter(x=>x.side==='SHORT').length:'—';$('errors').textContent=blocked?'':Object.values(s.errors||{}).join(' · ');$('missingHistory').textContent=Number.isInteger(s.history_missing)?s.history_missing:'—';$('missingStream').textContent=Number.isInteger(s.stream_missing)?s.stream_missing:'—';$('scanresult').textContent=job?.running?'240 kapanmış 15dk mumdan 30dk ve 1s hesaplanıyor; eksik veri onarılıyor.':lastManual||((s.analyzed||0)===0?'Sinyal yok sonucu değil: henüz analiz için yeterli veri bulunamadı.':'');$('rows').replaceChildren();let universe=s.universe||coins,q=$('search').value.trim().toUpperCase(),f=$('filter').value,bySymbol=new Map(rows.map(r=>[r.symbol,r]));const active=rows.filter(r=>['NEW_REFERENCE','DISCOVERY'].includes(r.status));const rank=(a,b)=>(b.score||0)-(a.score||0)||(b.rr||0)-(a.rr||0)||b.volume_ratio-a.volume_ratio;const longs=active.filter(r=>r.side==='LONG').sort(rank),shorts=active.filter(r=>r.side==='SHORT').sort(rank);$('btc').textContent=fmt(s.live_quotes?.BTCUSDT);const btc=s.diagnostics?.BTCUSDT,tr=x=>({UP:'Yükseliş',DOWN:'Düşüş',RANGE:'Yatay'}[x]||'—');$('btctrend').textContent=btc?.status==='READY'?tr(btc.trend1):'Güncel veri bekleniyor';$('signalSummary').textContent='LONG '+longs.length+' · SHORT '+shorts.length+' | '+(s.analyzed||0)+'/'+(s.total||522)+' canlı analiz';let ordered=q?[...new Set([...rows.map(r=>r.symbol),...universe])].filter(x=>x.includes(q.replace('/',''))):f==='all'?universe:f==='discovery'?active.filter(r=>r.status==='DISCOVERY').sort(rank).map(r=>r.symbol):f==='long'?longs.map(r=>r.symbol):f==='short'?shorts.map(r=>r.symbol):[...longs.slice(0,3),...shorts.slice(0,3)].map(r=>r.symbol);$('more').hidden=ordered.length<=limit;if(!ordered.length){$('rows').append(el('p','notice',q?'Eşleşen coin yok.':(s.analyzed||0)===(s.total||522)?'Şu anda koşulları sağlayan aktif sinyal yok.':'Aktif sinyal yok; tüm piyasa henüz analiz edilmedi.'));}
for(let symbol of ordered.slice(0,limit)){let r=rows.find(x=>x.symbol===symbol),box=el('article','coin'),top=el('div','flex'),name=el('div','coinname');name.append(el('span','coinicon',(names[symbol]||symbol.replace(/USDT$/,'')).slice(0,5)),document.createTextNode(symbol.replace(/USDT$/,'')+'/USDT'));top.append(name,el('span','tag '+(r?.side==='LONG'?'green':r?.side==='SHORT'?'red':'muted'),r?.side||'—'));box.append(top);const d=s.diagnostics?.[symbol];if(!r){const p=valid?s.live_quotes?.[symbol]:undefined;if(Number.isFinite(p))box.append(el('strong','sp',fmt(p)));box.append(el('p','notice',blocked?'API beklemede · veri yok':Number.isFinite(p)?'Canlı fiyat mevcut · 240 kapanmış 15dk mum bekleniyor':'Güncel WebSocket verisi bekleniyor'));}else{box.append(el('div','flex sp'));box.lastChild.append(el('strong','',fmt(r.price)),el('span','muted',({UP:'Yükselen',DOWN:'Düşen',RANGE:'Yatay'}[r.regime])+' · '+r.volume_ratio.toFixed(2)+'x hacim'));box.append(el('p','notice',({NO_SIGNAL:'Sinyal yok',NEW_REFERENCE:'Yeni referans · kağıt izleme',DISCOVERY:'3/3 teyitli deneysel aday',REFERENCE_ONLY:'Geç giriş · takip dışı',LEVEL_TOUCHED:'TP/SL seviyesi görüldü · takip dışı'}[r.status])));if(r.reason)box.append(el('p','notice','Filtre: '+r.reason));if(r.tf_scores){box.append(el('p','notice','15dk %'+r.tf_scores.m15+' · 30dk %'+r.tf_scores.m30+' · 1s %'+r.tf_scores.h1+' | Teknik uyum %'+r.score+' (kazanma olasılığı değil)'));}if(!r.tested)box.append(el('p','notice','Deneysel · V2.0 MTF geçmiş testi henüz yapılmadı.'));if(r.side){let levels=el('div','levels');for(let [label,value,cls] of [['Giriş ref.',r.entry,''],['TP',r.tp,'green'],['SL',r.sl,'red']]){let a=el('div');a.append(el('span','muted',label),el('strong',cls,fmt(value)));levels.append(a)}box.append(levels,el('p','notice','Risk / ödül: 1 : '+r.rr.toFixed(2)+' · TP %'+fmt(r.target_pct)+' · SL %'+fmt(r.reference_risk_pct)))}}if(d&&(q||f==='all')){box.append(el('p','notice','Kesintisiz kapanmış mum: '+(d.bars??'—')+' · '+(d.asof?dt(d.asof):'tarih yok')+(d.gap_hours?' · '+d.gap_hours+' saat eksik':'')));if(Number.isFinite(d.rsi)){const tr=x=>({UP:'Yükselen',DOWN:'Düşen',RANGE:'Yatay'}[x]||'—');box.append(el('p','notice',(d.status==='READY'?'Güncel teknik analiz':'GEÇMİŞ ANALİZ · CANLI SİNYAL DEĞİL')+' · 1s '+tr(d.trend1)+' / 4s '+tr(d.trend4)));box.append(el('p','notice','RSI '+fmt(d.rsi)+' · ATR %'+fmt(d.atr_pct)+' · Hacim '+fmt(d.volume_ratio)+'x'));box.append(el('p','notice','EMA20 '+fmt(d.ema20)+' · EMA50 '+fmt(d.ema50)));box.append(el('p','notice','24s destek '+fmt(d.support)+' · direnç '+fmt(d.resistance)+' | 48s destek '+fmt(d.support48)+' · direnç '+fmt(d.resistance48)));}}$('rows').append(box)}tick()}
function tick(){if(state?.status==='cooldown'&&state.retry_at){let n=Math.max(0,Math.ceil((state.retry_at-Date.now())/1000));$('timer').textContent=[Math.floor(n/3600),Math.floor(n%3600/60),n%60].map(x=>String(x).padStart(2,'0')).join(':');}}
function drawJob(){const p=$('progress'),line=$('jobstatus');if(!job||!job.id){p.hidden=true;return}p.hidden=false;p.firstElementChild.style.width=Math.min(100,100*(job.analyzed||0)/(job.total||522))+'%';const phase={queued:'Başlatıldı',analyzing:'Analiz ediliyor',waiting_data:'Güncel mumlar tamamlanıyor',complete:'Tamamlandı',partial:'Kısmi tamamlandı',error:'Hata'}[job.phase]||job.phase;line.textContent=phase+' · '+(job.checked||0)+'/'+(job.total||522)+' kontrol · '+(job.analyzed||0)+' canlı analiz · '+(job.historical||0)+' geçmiş analiz'+(job.running?' · '+(job.symbol||''):'');if(job.result&&!job.running){const q=job.result;lastManual=q.analyzed+'/'+q.checked+' canlı analiz · '+q.historical+' geçmiş analiz · '+q.history_missing+' mum eksiği · '+q.stream_missing+' akış eksiği · '+((q.elapsed_ms||q.duration_ms)/1000).toFixed(1)+' sn'+(job.phase==='partial'?' | '+(q.partial_reason||'Tam kapsama sağlanmadı.'):'')}if(job.error)lastManual=job.error;}
async function load(){try{let r=await fetch('/api/status',{cache:'no-store'});if(!r.ok)throw Error('HTTP '+r.status);state=await r.json();job=state.job||job;drawJob();render()}catch(e){$('jobstatus').textContent='Bağlantı hatası: '+e.message;}}
async function startScan(){if(scanBusy||job?.running)return;scanBusy=true;$('scan').disabled=true;$('jobstatus').textContent='Tarama isteği gönderildi…';$('progress').hidden=false;try{const res=await fetch('/api/scan',{method:'POST'});if(!res.ok)throw Error('HTTP '+res.status);job=await res.json();drawJob();await load()}catch(e){lastManual='Tarama hatası: '+e.message;$('jobstatus').textContent=lastManual;}finally{scanBusy=false;render()}}
$('scan').onclick=startScan;$('search').oninput=$('filter').onchange=()=>{limit=12;render()};$('more').onclick=()=>{limit+=12;render()};render();load();setInterval(load,2000);setInterval(tick,1000);
</script></body></html>"""
class Handler(BaseHTTPRequestHandler):
    def send(self,code,body,kind):
        self.send_response(code);self.send_header("Content-Type",kind);self.send_header("Cache-Control","no-store");self.end_headers();self.wfile.write(body.encode())
    def do_HEAD(self):
        self.send_response(200 if urlsplit(self.path).path in ("/","/health","/api/status") else 404)
        self.end_headers()
    def do_GET(self):
        if urlsplit(self.path).path=="/health":self.send(200,"ok","text/plain")
        elif urlsplit(self.path).path=="/api/status":self.send(200,json.dumps(dict(STATE,job=dict(JOB),repair=dict(REPAIR_STATE),archive=dict(ARCHIVE_STATE),rest_retry_at=BLOCK_UNTIL if now()<BLOCK_UNTIL else 0),allow_nan=False),"application/json")
        elif urlsplit(self.path).path=="/":self.send(200,PAGE,"text/html; charset=utf-8")
        else:self.send(404,"not found","text/plain")
    def do_POST(self):
        if urlsplit(self.path).path=="/api/scan":
            self.send(202,json.dumps(start_job()),"application/json")
        else:self.send(404,"not found","text/plain")
def self_test():
    cutoff=400*H
    k=[(i*H,100,101,99,100,1000) for i in range(401)]
    assert evaluate(k,cutoff)["status"]=="NO_SIGNAL"
    d=detail_history(k[:-1],cutoff)
    assert d["bars"]==400 and d["asof"]==cutoff and d["rsi"]==50 and d["support"]==99
    assert detail_history(k[:10],cutoff)["bars"]==10
    assert repair_span({cutoff-H,cutoff-3*H},cutoff)==(cutoff-3*H,3)
    assert repair_span(set(),cutoff) is None
    g=detail_history(k[:350]+k[390:400],cutoff)
    assert g["bars"]==350 and g["asof"]==350*H and g["recent_bars"]==10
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
    sample=io.BytesIO()
    with zipfile.ZipFile(sample,"w") as z:z.writestr("sample.csv","open_time,open,high,low,close,volume,close_time\n0,100,101,99,100,5,3599999\n")
    assert parse_archive(sample.getvalue(),0,H)==[(0,100.,101.,99.,100.,5.)]
    assert parse_archive(sample.getvalue(),H,2*H)==[]
    assert all(all(b[0]-a[0]==H for a,b in zip(v,v[1:])) for v in BOOTSTRAP_SEED.values())
    for p in Path(__file__).parent.glob("sweep_seed_20261211_12*.json"):
        for rows in json.loads(p.read_text()).values():
            assert rows and all(b[0]-a[0]==H for a,b in zip(rows,rows[1:]))
    q=[(i*Q,100+i*.02,100.2+i*.02,99.8+i*.02,100.05+i*.02,1000) for i in range(MTF_BARS)]
    assert len(aggregate_quarters(q,2))==120 and len(aggregate_quarters(q,4))==60
    assert len(aggregate_quarters(q[1:],4))==59
    assert len(quarter_tail(q,MTF_BARS*Q))==MTF_BARS
    assert len(quarter_tail(q[:-1],MTF_BARS*Q))==0
    assert mtf_evaluate(q,MTF_BARS*Q)["mtf"]
    try:mtf_evaluate(q[:-1],MTF_BARS*Q)
    except ValueError:pass
    else:raise AssertionError("missing quarter accepted")
    print("self-test passed; universe",len(COINS),"groups",len(GROUPS),"seeded",len(refreshed))
if __name__=="__main__":
    if "--self-test" in sys.argv:self_test()
    else:
        initialize();mtf_init()
        for i,group in enumerate(GROUPS):
            threading.Thread(target=stream_worker,args=(i,group),daemon=True).start()
        threading.Thread(target=mtf_repair_worker,daemon=True).start()
        threading.Thread(target=worker,daemon=True).start()
        ThreadingHTTPServer(("0.0.0.0",int(os.getenv("PORT","8080"))),Handler).serve_forever()
