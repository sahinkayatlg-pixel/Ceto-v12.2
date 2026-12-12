"""One public-market data client for Guardian and Pump. No credentials/orders."""
import datetime, json, os, time, threading, urllib.request, urllib.error, sqlite3
from urllib.parse import urlsplit, parse_qs, urlencode
from collections import OrderedDict
from pathlib import Path

# Preserve the known 418 window across this rollout; do not probe an active ban.
INITIAL_HOLD=datetime.datetime(2026,12,6,10,7,tzinfo=datetime.timezone.utc).timestamp() # latest observed 418 at 09:02 UTC; conservative minimum
LOCK=threading.RLock()
TICK_LOCK=threading.Lock()
BAR_LOCK=threading.RLock()
WANTED=set()
BUDGET_UNTIL=0.0
CACHE=OrderedDict()
BARS=OrderedDict()
TICKS={}
STATS=dict(requests=0,hits=0,used_weight=None,ws=False,kline_ws=False,kline_events=0,subscriptions=0)
LAST=0.0
BASE=None
DATA_DIR=Path(os.getenv("CETO_MARKET_DIR","data"))
COOLDOWN_FILE=DATA_DIR/"market_cooldown.json"
DISK=None
DISK_LOCK=threading.RLock()
MAX_KEYS=96  # SQLite is the full cache; RAM holds only a small hot set.
MAX_BARS_PER_KEY=260
STEP={"5m":300000,"15m":900000,"1h":3600000,"4h":14400000,"1d":86400000}

def remaining():
    return max(0,int(BASE.COOLDOWN-time.time()+.999))

def hold(until):
    BASE.COOLDOWN=max(BASE.COOLDOWN,until)
    try:
        COOLDOWN_FILE.parent.mkdir(parents=True,exist_ok=True)
        tmp=COOLDOWN_FILE.with_suffix(".tmp")
        tmp.write_text(json.dumps({"until":BASE.COOLDOWN}));tmp.replace(COOLDOWN_FILE)
    except OSError:pass

def check():
    if remaining():raise RuntimeError("Binance API bekleme: %d sn"%remaining())

def retry_deadline(headers,body,code,now):
    default=3600 if code==418 else 120
    try:wait=max(60,float(headers.get("Retry-After",default)))
    except (TypeError,ValueError):wait=default
    # Binance futures error body can include a millisecond ban deadline.
    import re
    m=re.search(r"banned until\s+(\d{13})",body,re.I)
    return max(now+wait,int(m.group(1))/1000 if m else 0)+5

def network(path):
    global LAST,BUDGET_UNTIL
    check()
    # Serial request gate; at most ~100 calls/min, even across both engines.
    time.sleep(max(0,1.0-(time.monotonic()-LAST),BUDGET_UNTIL-time.monotonic()))
    check()
    LAST=time.monotonic()
    STATS["requests"]+=1
    try:
        with urllib.request.urlopen("https://fapi.binance.com"+path,timeout=15) as r:
            data=json.load(r)
            raw=r.headers.get("X-MBX-USED-WEIGHT-1M")
            if raw is not None:
                try:
                    weight=int(raw);STATS["used_weight"]=weight
                    if weight>=1000:BUDGET_UNTIL=time.monotonic()+65
                except ValueError:pass
            return data
    except urllib.error.HTTPError as e:
        if e.code in (418,429):
            try:body=e.read(2048).decode("utf-8","replace")
            except Exception:body=""
            hold(retry_deadline(e.headers,body,e.code,time.time()))
            raise RuntimeError("Binance HTTP %d; bekleme %d sn"%(e.code,remaining())) from e
        raise

def put(cache,key,value,limit):
    cache[key]=value;cache.move_to_end(key)
    while len(cache)>limit:cache.popitem(last=False)

def disk_init():
    global DISK
    DATA_DIR.mkdir(parents=True,exist_ok=True)
    DISK=DATA_DIR/"market.sqlite"
    with sqlite3.connect(DISK,timeout=15) as db:
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("CREATE TABLE IF NOT EXISTS candles(s TEXT,i TEXT,t INTEGER,row TEXT,PRIMARY KEY(s,i,t))")
        db.execute("CREATE TABLE IF NOT EXISTS metadata(path TEXT PRIMARY KEY,saved REAL,value TEXT)")
        db.execute("DELETE FROM candles WHERE i NOT IN (\'4h\',\'1d\') AND t<?",(int(time.time()*1000)-30*86400000,))
        db.execute("DELETE FROM candles WHERE i IN (\'4h\',\'1d\') AND t<?",(int(time.time()*1000)-240*86400000,))

def disk_read(key,start,cutoff):
    if DISK is None:return {}
    with DISK_LOCK,sqlite3.connect(DISK,timeout=15) as db:
        rows=db.execute("SELECT t,row FROM candles WHERE s=? AND i=? AND t>=? AND t<? ORDER BY t",key+(start,cutoff)).fetchall()
    return {t:json.loads(row) for t,row in rows}

def keep_hot(key,rows):
    # Called under BAR_LOCK. Preserve newer websocket rows and cap every path.
    hot=dict(rows);hot.update(BARS.get(key,{}))
    put(BARS,key,{t:hot[t] for t in sorted(hot)[-MAX_BARS_PER_KEY:]},MAX_KEYS)

def disk_write(key,rows):
    if DISK is None or not rows:return
    with DISK_LOCK,sqlite3.connect(DISK,timeout=15) as db:
        db.executemany("INSERT OR REPLACE INTO candles VALUES(?,?,?,?)",[(key[0],key[1],int(b[0]),json.dumps(b,separators=(",",":"))) for b in rows])
        db.execute("DELETE FROM candles WHERE s=? AND i=? AND t NOT IN (SELECT t FROM candles WHERE s=? AND i=? ORDER BY t DESC LIMIT 1500)",key+key)

def disk_metadata(path,data=None):
    if DISK is None:return None
    with DISK_LOCK,sqlite3.connect(DISK,timeout=15) as db:
        if data is not None:
            db.execute("INSERT OR REPLACE INTO metadata VALUES(?,?,?)",(path,time.time(),json.dumps(data,separators=(",",":"))))
        else:
            row=db.execute("SELECT saved,value FROM metadata WHERE path=?",(path,)).fetchone()
            if row and 0<=time.time()-row[0]<3600:return json.loads(row[1])
    return None

def cached_bars(path,q):
    symbol=q["symbol"][0]; interval=q["interval"][0]
    step=STEP[interval]; end=int(q["endTime"][0]); limit=int(q.get("limit",["500"])[0])
    cutoff=end+1; start=int(q.get("startTime",[str(cutoff-limit*step)])[0])
    start=max(start,cutoff-limit*step)
    if start%step or cutoff%step or start>=cutoff or limit>1500:return network(path)
    key=(symbol,interval)
    with BAR_LOCK:
        if interval in ("5m","15m","1h") and len(WANTED)<900:WANTED.add(key)
        old=dict(BARS.get(key,{}))
    expected=list(range(start,cutoff,step))
    if any(t not in old for t in expected):
        # An evicted or partial RAM series is recovered from disk before REST.
        persisted=disk_read(key,start,cutoff)
        persisted.update(old);old=persisted
    with BAR_LOCK:
        old.update(BARS.get(key,{}))
        if old:keep_hot(key,old)
    missing=[t for t in expected if t not in old]
    if not missing:
        STATS["hits"]+=1;return [old[t] for t in expected]
    # Fetch only the missing range if it is continuous, otherwise original request.
    if len(missing)<len(expected) and missing[-1]-missing[0]==(len(missing)-1)*step:
        args=dict(symbol=symbol,interval=interval,startTime=missing[0],endTime=missing[-1]+step-1,limit=len(missing))
        raw=network("/fapi/v1/klines?"+urlencode(args))
    else:raw=network(path)
    with BAR_LOCK:
        merged=dict(BARS.get(key,{}));merged.update(old)
        for b in raw:
            if int(b[6])<cutoff:merged[int(b[0])]=b
        # Retain actual closed candles only; never fill gaps synthetically.
        put(BARS,key,{t:merged[t] for t in sorted(merged)[-MAX_BARS_PER_KEY:]},MAX_KEYS)
    disk_write(key,[b for b in raw if int(b[6])<cutoff])
    return [merged[t] for t in expected if t in merged]

def get(path):
    with LOCK:
        check()
        u=urlsplit(path);q=parse_qs(u.query)
        if u.path=="/fapi/v1/klines" and q.get("interval",[""])[0] in STEP and "endTime" in q:
            return cached_bars(path,q)
        ttl=3600 if u.path=="/fapi/v1/exchangeInfo" else 60 if u.path=="/fapi/v1/ticker/24hr" else 240
        old=CACHE.get(path)
        if old and time.monotonic()-old[0]<ttl:
            STATS["hits"]+=1
            if u.path=="/fapi/v1/ticker/24hr":
                with TICK_LOCK:
                    # Only overlay recent events on the complete REST snapshot.
                    return [dict(x,**TICKS[x["symbol"]][1]) if x["symbol"] in TICKS and time.time()-TICKS[x["symbol"]][0]<10 else x for x in old[1]]
            return old[1]
        if u.path=="/fapi/v1/exchangeInfo":
            data=disk_metadata(path)
            if data is not None:
                STATS["hits"]+=1;put(CACHE,path,(time.monotonic()-3590,data),256);return data
        data=network(path)
        if u.path=="/fapi/v1/exchangeInfo":disk_metadata(path,data)
        put(CACHE,path,(time.monotonic(),data),256)
        return data

def ticker_worker():
    import websocket
    delay=5
    while True:
        if remaining():
            time.sleep(min(60,max(1,remaining())));continue
        # Wait for a successful REST exchange-info request before opening WS.
        with LOCK:ready="/fapi/v1/exchangeInfo" in CACHE
        if not ready:time.sleep(10);continue
        def on_message(ws,raw):
            try:
                obj=json.loads(raw);items=obj.get("data",[]) if isinstance(obj,dict) else obj
                if not isinstance(items,list):return
                with TICK_LOCK:
                    for t in items:
                        if all(k in t for k in ("s","c","q","P","E")) and abs(time.time()-int(t["E"])/1000)<15:
                            TICKS[t["s"]]=(time.time(),{"lastPrice":t["c"],"quoteVolume":t["q"],"priceChangePercent":t["P"]})
                    STATS["ws"]=True
                if remaining():ws.close()
            except (ValueError,TypeError,KeyError):pass
        try:
            app=websocket.WebSocketApp("wss://fstream.binance.com/market/ws/!ticker@arr",on_message=on_message)
            app.run_forever(ping_interval=30,ping_timeout=10)
        except Exception as e:print("Market WS:",e,flush=True)
        finally:
            with TICK_LOCK:STATS["ws"]=False;TICKS.clear()
        time.sleep(delay);delay=min(120,delay*2)

def ingest_kline(obj):
    k=obj.get("data",obj).get("k",{})
    if not k.get("x") or k.get("i") not in STEP:return False
    key=(k["s"],k["i"]);t=int(k["t"]);end=int(k["T"])
    if t%STEP[key[1]] or end!=t+STEP[key[1]]-1 or end>=int(time.time()*1000):return False
    row=[t,k["o"],k["h"],k["l"],k["c"],k["v"],end,k["q"],k["n"],k["V"],k["Q"],"0"]
    with BAR_LOCK:
        if key not in WANTED:return False
        old=dict(BARS.get(key,{}));old[t]=row
        put(BARS,key,{x:old[x] for x in sorted(old)[-MAX_BARS_PER_KEY:]},MAX_KEYS)
        STATS["kline_events"]+=1
    disk_write(key,[row])
    return True

def kline_worker():
    import websocket
    delay=5
    while True:
        if remaining():
            time.sleep(min(60,max(1,remaining())));continue
        with BAR_LOCK:ready=bool(WANTED)
        if not ready:time.sleep(5);continue
        ws=None
        try:
            ws=websocket.create_connection("wss://fstream.binance.com/market/stream",timeout=5)
            subscribed=set();rid=0;last_sub=0;last_rx=time.monotonic()
            STATS["kline_ws"]=True
            while not remaining():
                if time.monotonic()-last_sub>=5:
                    with BAR_LOCK:new=sorted(WANTED-subscribed)[:100]
                    if new:
                        rid+=1
                        ws.send(json.dumps({"method":"SUBSCRIBE","params":[s.lower()+"@kline_"+i for s,i in new],"id":rid}))
                        subscribed.update(new);STATS["subscriptions"]=len(subscribed)
                    last_sub=time.monotonic()
                try:
                    raw=ws.recv()
                    if not raw:raise RuntimeError("Kline WS closed")
                    last_rx=time.monotonic()
                    obj=json.loads(raw)
                    if isinstance(obj,dict):
                        if "code" in obj and "msg" in obj:raise RuntimeError(str(obj))
                        ingest_kline(obj)
                    delay=5
                except websocket.WebSocketTimeoutException:
                    if time.monotonic()-last_rx>90:raise RuntimeError("Kline WS silent")
        except Exception as e:print("Market kline WS:",e,flush=True)
        finally:
            STATS["kline_ws"]=False;STATS["subscriptions"]=0
            if ws:
                try:ws.close()
                except Exception:pass
        time.sleep(delay);delay=min(120,delay*2)

def status():
    return dict(STATS,cooldown_seconds=remaining(),budget_wait_seconds=max(0,int(BUDGET_UNTIL-time.monotonic())),cached_series=len(BARS),cached_requests=len(CACHE),persistent_cache=DISK is not None)

def install(base):
    global BASE
    BASE=base
    disk_init()
    try:until=float(json.loads(COOLDOWN_FILE.read_text())["until"])
    except (OSError,ValueError,KeyError,TypeError):until=0
    base.COOLDOWN=max(base.COOLDOWN,INITIAL_HOLD,until)
    base.get=get
    threading.Thread(target=ticker_worker,daemon=True).start()
    threading.Thread(target=kline_worker,daemon=True).start()

def selftest():
    global BASE,network
    from types import SimpleNamespace
    old_base,old_network=BASE,network
    BASE=SimpleNamespace(COOLDOWN=0)
    calls=[]
    def fake(path):
        calls.append(path)
        q=parse_qs(urlsplit(path).query)
        end=int(q["endTime"][0])+1; n=int(q["limit"][0]); start=int(q.get("startTime",[str(end-n*300000)])[0])
        return [[t,"1","2","0.5","1","1",t+299999,"1",1,"1","1","0"] for t in range(start,end,300000)][-n:]
    try:
        network=fake
        q="/fapi/v1/klines?symbol=TEST&interval=5m&limit=3&endTime="
        assert len(get(q+"899999"))==3
        assert len(get(q+"899999"))==3 and len(calls)==1
        assert len(get(q+"1199999"))==3 and "limit=1" in calls[-1]
        assert ingest_kline({"k":{"s":"TEST","i":"5m","x":True,"t":1200000,"T":1499999,"o":"1","h":"2","l":"0.5","c":"1","v":"1","q":"1","n":1,"V":"1","Q":"1"}})
        assert len(get(q+"1499999"))==3 and len(calls)==2
        assert not ingest_kline({"k":{"x":False,"i":"5m"}})
        # Regression: bounded hot cache even for a large disk-restored series.
        with BAR_LOCK:
            for i in range(MAX_KEYS+5):keep_hot((str(i),"5m"),{t:[t] for t in range(MAX_BARS_PER_KEY+5)})
            assert len(BARS)==MAX_KEYS and all(len(rows)<=MAX_BARS_PER_KEY for rows in BARS.values())
        # A partial hot hit must restore older requested bars from SQLite, not REST.
        import tempfile
        global DISK
        saved_disk=DISK
        try:
            with tempfile.TemporaryDirectory() as folder:
                DISK=Path(folder)/"test.sqlite"
                with sqlite3.connect(DISK) as db:db.execute("CREATE TABLE candles(s TEXT,i TEXT,t INTEGER,row TEXT,PRIMARY KEY(s,i,t))")
                key=("TEST","5m");rows=[[t,"1","2","0.5","1","1",t+299999,"1",1,"1","1","0"] for t in range(0,900000,300000)]
                disk_write(key,rows)
                with BAR_LOCK:keep_hot(key,{rows[-1][0]:rows[-1]})
                before=len(calls)
                assert get(q+"899999")==rows and len(calls)==before
        finally:DISK=saved_disk
        assert retry_deadline({"Retry-After":"180"},"",418,100)==285
        assert retry_deadline({},"IP banned until 2000000000000",418,100)>=2000000000
        BASE.COOLDOWN=time.time()+60
        try:get(q+"1199999");raise AssertionError("cooldown bypassed")
        except RuntimeError:pass
    finally:
        BASE,network=old_base,old_network;CACHE.clear();BARS.clear();WANTED.clear()
    print("SHARED MARKET SELFTEST PASS")
