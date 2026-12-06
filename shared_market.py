"""One public-market data client for Guardian and Pump. No credentials/orders."""
import datetime, json, os, time, threading, urllib.request, urllib.error
from urllib.parse import urlsplit, parse_qs, urlencode
from collections import OrderedDict
from pathlib import Path

# Preserve the known 418 window across this rollout; do not probe an active ban.
INITIAL_HOLD=datetime.datetime(2026,12,6,5,49,tzinfo=datetime.timezone.utc).timestamp()
LOCK=threading.RLock()
TICK_LOCK=threading.Lock()
CACHE=OrderedDict()
BARS=OrderedDict()
TICKS={}
STATS=dict(requests=0,hits=0,used_weight=None,ws=False)
LAST=0.0
BASE=None
COOLDOWN_FILE=Path("data/market_cooldown.json")
MAX_KEYS=1800
STEP={"5m":300000,"15m":900000,"1h":3600000}

def remaining():
    return max(0,int(BASE.COOLDOWN-time.time()+.999))

def hold(until):
    BASE.COOLDOWN=max(BASE.COOLDOWN,until)
    try:
        COOLDOWN_FILE.parent.mkdir(parents=True,exist_ok=True)
        COOLDOWN_FILE.write_text(json.dumps({"until":BASE.COOLDOWN}))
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
    global LAST
    check()
    # Serial request gate; at most ~100 calls/min, even across both engines.
    time.sleep(max(0,.65-(time.monotonic()-LAST)))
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
                    if weight>=1200:hold(time.time()+65)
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

def cached_bars(path,q):
    symbol=q["symbol"][0]; interval=q["interval"][0]
    step=STEP[interval]; end=int(q["endTime"][0]); limit=int(q.get("limit",["500"])[0])
    cutoff=end+1; start=int(q.get("startTime",[str(cutoff-limit*step)])[0])
    start=max(start,cutoff-limit*step)
    if start%step or cutoff%step or start>=cutoff or limit>1500:return network(path)
    key=(symbol,interval); old=BARS.get(key,{})
    expected=list(range(start,cutoff,step))
    missing=[t for t in expected if t not in old]
    if not missing:
        STATS["hits"]+=1;return [old[t] for t in expected]
    # Fetch only the missing range if it is continuous, otherwise original request.
    if len(missing)<len(expected) and missing[-1]-missing[0]==(len(missing)-1)*step:
        args=dict(symbol=symbol,interval=interval,startTime=missing[0],endTime=missing[-1]+step-1,limit=len(missing))
        raw=network("/fapi/v1/klines?"+urlencode(args))
    else:raw=network(path)
    merged=dict(old)
    for b in raw:
        if int(b[6])<cutoff:merged[int(b[0])]=b
    # Keep only the latest bounded window; do not fabricate missing candles.
    put(BARS,key,{t:merged[t] for t in sorted(merged)[-max(260,min(1500,limit)): ]},MAX_KEYS)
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
        data=network(path)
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

def status():
    with LOCK:return dict(STATS,cooldown_seconds=remaining(),cached_series=len(BARS),cached_requests=len(CACHE))

def install(base):
    global BASE
    BASE=base
    try:until=float(json.loads(COOLDOWN_FILE.read_text())["until"])
    except (OSError,ValueError,KeyError,TypeError):until=0
    base.COOLDOWN=max(base.COOLDOWN,INITIAL_HOLD,until)
    base.get=get
    threading.Thread(target=ticker_worker,daemon=True).start()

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
        assert retry_deadline({"Retry-After":"180"},"",418,100)==285
        assert retry_deadline({},"IP banned until 2000000000000",418,100)>=2000000000
        BASE.COOLDOWN=time.time()+60
        try:get(q+"1199999");raise AssertionError("cooldown bypassed")
        except RuntimeError:pass
    finally:
        BASE,network=old_base,old_network;CACHE.clear();BARS.clear()
    print("SHARED MARKET SELFTEST PASS")
