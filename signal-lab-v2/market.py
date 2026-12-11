import os,time,threading,requests,math,json
import websocket
from pathlib import Path
from collections import deque
from datetime import datetime,timezone
from email.utils import parsedate_to_datetime
from engine import frame,STEP,prepare
BASE=os.getenv('BINANCE_BASE','https://fapi.binance.com').rstrip('/')
lock=threading.Lock(); cache_lock=threading.Lock(); next_at=0.; soft_until=0.; cache={}; local=threading.local()
WEIGHT_CAP=max(100,min(1200,int(os.getenv('BINANCE_WEIGHT_CAP','400'))))
LOCAL_CAP=240
weights=deque()
WS_URL='wss://fstream.binance.com/market/stream'
WS_TTL=3600
stream_lock=threading.RLock()
stream_rows={}
stream_jobs={}
stream_until=0.
stream_denied=os.getenv('BINANCE_ACCESS_PAUSED')=='1'
access_message='Binance HTTP 451: Bölgesel erişim kısıtlaması. İzinli veri kaynağı gerekli.' if stream_denied else ''
def access_denial(): return access_message
stream_last=0.
stream_connections=0
stream_hits=0
rest_hits=0
def stream_status():
    with stream_lock:
        return dict(connections=stream_connections,last_event=int(stream_last*1000),ws_hits=stream_hits,rest_hits=rest_hits,blocked=stream_denied)
def merge_rows(*parts):
    merged={int(row[0]):row for part in parts for row in part}
    return [merged[k] for k in sorted(merged)]
def accept_event(message,allowed):
    global stream_last
    obj=json.loads(message); evt=obj.get('data',obj)
    if not isinstance(evt,dict) or evt.get('e')!='kline': return
    k=evt['k']; key=(evt['s'],k['i'])
    if key not in allowed or not k['x']: return
    if evt.get('st',1)!=1: return
    row=[k['t'],k['o'],k['h'],k['l'],k['c'],k['v'],k['T']]
    with stream_lock:
        stream_last=time.time()
        stream_rows[key]=merge_rows(stream_rows.get(key,[]),[row])[-32:]
def stream_worker(keys):
    global stream_connections,stream_denied
    allowed=set(keys); fails=0
    while fails<4 and time.monotonic()<stream_until and not cooldown_remaining() and not stream_denied:
        ws=None; connected=False; started=time.monotonic()
        try:
            ws=websocket.create_connection(WS_URL,timeout=15)
            ws.send(json.dumps({'method':'SUBSCRIBE','params':[s.lower()+'@kline_'+tf for s,tf in keys],'id':1}))
            with stream_lock: stream_connections+=1
            connected=True
            while time.monotonic()<stream_until and not cooldown_remaining() and not stream_denied:
                try: msg=ws.recv()
                except websocket.WebSocketTimeoutException: continue
                if not msg: raise ConnectionError('WebSocket closed')
                accept_event(msg,allowed)
        except websocket.WebSocketBadStatusException as e:
            status=getattr(e,'status_code',0)
            print(f'WebSocket HTTP {status}',flush=True)
            if status in (403,451,418,429):
                with stream_lock: stream_denied=True
                if status in (418,429):
                    with lock:
                        raw=(getattr(e,'resp_headers',{}) or {}).get('retry-after')
                        try: seconds=max(float(raw),3600 if status==418 else 60)
                        except (ValueError,TypeError): seconds=3600 if status==418 else 60
                        save_block(seconds+2)
                break
        except Exception as e:
            print('WebSocket stream:',type(e).__name__,flush=True)
        finally:
            if connected:
                with stream_lock: stream_connections-=1
            if ws:
                try: ws.close(timeout=1)
                except Exception: pass
        if stream_denied or cooldown_remaining() or time.monotonic()>=stream_until: break
        fails=0 if time.monotonic()-started>120 else fails+1
        time.sleep(min(120,15*2**fails))
def ensure_streams(symbols):
    global stream_until
    if cooldown_remaining() or stream_denied: return
    with stream_lock:
        stream_until=time.monotonic()+WS_TTL
        for i in range(0,len(symbols),100):
            keys=tuple((s,tf) for s in sorted(symbols[i:i+100]) for tf in ('15m','4h','1d'))
            # Keep existing subscriptions; do not duplicate them on another scan.
            if any(t.is_alive() for t in stream_jobs.values()): break
        else:
            for i in range(0,len(symbols),100):
                keys=tuple((s,tf) for s in sorted(symbols[i:i+100]) for tf in ('15m','4h','1d'))
                thread=threading.Thread(target=stream_worker,args=(keys,),daemon=True)
                stream_jobs[i]=thread; thread.start()
def fresh_rows(rows,now,ms):
    if not rows: return False
    ends=[int(r[6]) for r in rows]
    return ends[-1]==(now//ms)*ms-1 and all(int(b[0])-int(a[0])==ms for a,b in zip(rows,rows[1:]))

def request_weight(path,params):
    if path.endswith('/klines'):
        n=int(params.get('limit',500)); return 1 if n<100 else 2 if n<500 else 5 if n<=1000 else 10
    if path.endswith('/ticker/24hr'): return 1 if 'symbol' in params else 40
    if path.endswith('/ticker/price'): return 1 if 'symbol' in params else 2
    return 10
STATE_FILE=Path(os.getenv('DATA_DIR',str(Path(__file__).parent/'data')))/'binance-cooldown.json'
# The recorded Render IP restriction belongs to Render only. Honor
# real Retry-After and any locally persisted block on every deployment.
blocked=datetime(2026,12,12,9,2,50,tzinfo=timezone.utc).timestamp() if os.getenv('RENDER') else 0.0
try: blocked=max(blocked,float(json.loads(STATE_FILE.read_text())['until']))
except (OSError,ValueError,TypeError,KeyError): pass
def cooldown_remaining(): return math.ceil(max(0,blocked-time.time()))
def save_block(seconds):
    global blocked
    blocked=max(blocked,time.time()+seconds)
    try:
        STATE_FILE.parent.mkdir(parents=True,exist_ok=True)
        tmp=STATE_FILE.with_suffix('.tmp'); tmp.write_text(json.dumps({'until':blocked})); tmp.replace(STATE_FILE)
    except OSError as e: print('Cooldown storage:',type(e).__name__,flush=True)
# One shared outbound request lane for scan and position monitor.
GAP=max(0.8,float(os.getenv('BINANCE_REQUEST_GAP','0.8')))
def cooldown_status():
    if access_denial(): return access_denial()
    remaining=cooldown_remaining()
    if remaining: return f'Binance erişim/kota engeli: {remaining} sn. Tarama durdu; süre bitince yeniden başlatın.'
    remaining=math.ceil(max(0,soft_until-time.monotonic()))
    return f'Kota koruması: {remaining} sn; tarama devam edecek.' if remaining else ''
def retry_seconds(r,fallback):
    raw=r.headers.get('Retry-After')
    if raw:
        try: return max(fallback,float(raw))
        except ValueError:
            try: return max(fallback,parsedate_to_datetime(raw).timestamp()-time.time())
            except Exception: pass
    return fallback
def get(path,**params):
    global next_at,soft_until,access_message,stream_denied
    transient=0; throttles=0
    if not hasattr(local,'session'): local.session=requests.Session()
    while True:
        with lock:
            if access_denial(): raise RuntimeError(access_denial())
            if cooldown_remaining(): raise RuntimeError('Binance HTTP 418/429: '+cooldown_status())
            tick=time.monotonic()
            while weights and tick-weights[0][0]>=60: weights.popleft()
            cost=request_weight(path,params)
            budget_wait=max(0,weights[0][0]+60-tick) if weights and sum(w for _,w in weights)+cost>LOCAL_CAP else 0
            wait=max(0,next_at-tick,soft_until-tick,budget_wait)
            if wait<=0:
                weights.append((tick,cost))
                try:
                    r=local.session.get(BASE+path,params=params,timeout=12)
                except requests.RequestException:
                    transient+=1
                    next_at=time.monotonic()+max(GAP,transient)
                    if transient>=3: raise
                    continue
                next_at=time.monotonic()+GAP
                if r.status_code in (418,429):
                    throttles+=1
                    sec=retry_seconds(r,min(900,60*2**min(throttles-1,4)) if r.status_code==429 else 3600)
                    # Binance can report an absolute ban expiry in its JSON error.
                    if r.status_code==418:
                        try:
                            import re
                            match=re.search(r'banned until (\d+)',str(r.json()),re.I)
                            if match: sec=max(sec,int(match.group(1))/1000-time.time()+2)
                        except Exception: pass
                    save_block(sec+2)
                    print(f'Binance HTTP {r.status_code}; stop requests for {sec:.0f}s',flush=True)
                    raise RuntimeError(f'Binance HTTP {r.status_code}: '+cooldown_status())
                if r.status_code in (403,451):
                    stream_denied=True
                    try: detail=str(r.json().get('msg') or r.json().get('message') or '')[:220]
                    except (ValueError,AttributeError): detail='Borsa HTTP erişim isteğini reddetti'
                    print(f'Binance access denied HTTP {r.status_code} {path}: {detail}',flush=True)
                    access_message=f'Binance HTTP {r.status_code}: erişim reddedildi. {detail}'
                    raise RuntimeError(access_message)
                if path.endswith('/exchangeInfo'):
                    print(f'Binance exchangeInfo HTTP {r.status_code}',flush=True)
                if r.status_code>=500 and transient<2:
                    transient+=1; next_at=time.monotonic()+2; continue
                r.raise_for_status(); data=r.json()
                try: used=int(r.headers.get('X-MBX-USED-WEIGHT-1M','0'))
                except (ValueError,TypeError): used=0
                if used>=WEIGHT_CAP:
                    soft_until=time.monotonic()+62-(time.time()%60)
                    print(f'Binance shared IP weight {used}; protective pause',flush=True)
                if isinstance(data,dict) and 'code' in data and data['code']<0: raise RuntimeError(str(data))
                return data
        time.sleep(min(wait,2))
def universe():
    info=get('/fapi/v1/exchangeInfo'); tick=get('/fapi/v1/ticker/24hr')
    volumes={v['symbol']:float(v['quoteVolume']) for v in tick}; valid=[s['symbol'] for s in info['symbols'] if s['status']=='TRADING' and s['contractType']=='PERPETUAL' and s['quoteAsset']=='USDT']
    symbols=sorted(valid,key=lambda s:volumes.get(s,0),reverse=True)
    ensure_streams(symbols)
    return symbols,volumes
def klines(symbol,tf,limit=499,**kw): return get('/fapi/v1/klines',symbol=symbol,interval=tf,limit=limit,**kw)
def live(symbol,now=None,all_frames=False):
    now=int(time.time()*1000) if now is None else now; data=[]
    for tf,ms,n in [('15m',STEP,499),('4h',16*STEP,180),('1d',96*STEP,180)]:
        global stream_hits,rest_hits
        key=(symbol,tf); bucket=now//ms
        with cache_lock: previous=cache.get(key)
        with stream_lock: pushed=list(stream_rows.get(key,[]))
        # Never reuse an unclosed REST candle as if it were a closed candle.
        old=[r for r in previous[1] if int(r[6])<previous[0]*ms] if previous else []
        closed=[r for r in merge_rows(old,pushed) if int(r[6])<now][-n:]
        if previous and fresh_rows(closed,now,ms):
            rows=closed
            if pushed and int(pushed[-1][6])==int(rows[-1][6]):
                with stream_lock: stream_hits+=1
        else:
            delta=bucket-previous[0] if previous else n
            if previous and 0<delta<min(97,n-1):
                fresh=klines(symbol,tf,delta+2,endTime=now)
                rows=merge_rows(old,fresh,pushed)
            else:
                rows=merge_rows(klines(symbol,tf,n,endTime=now),pushed)
            rows=[r for r in rows if int(r[6])<now][-n:]
            with stream_lock: rest_hits+=1
        if not fresh_rows(rows,now,ms):
            raise RuntimeError('Mum verisi eksik veya güncel değil')
        with cache_lock:
            current=cache.get(key)
            if not current or current[0]<=bucket: cache[key]=(bucket,rows)
            if len(cache)>4000: cache.pop(next(iter(cache)))
        data.append(frame(rows,now))
    if any(d.empty or now-int(d.end.iloc[-1])>ms+120000 for d,ms in zip(data,[STEP,16*STEP,96*STEP])): raise RuntimeError('Mum verisi güncel değil')
    if any(len(d)>1 and (d.index.to_series().diff().dropna()!=ms).any() for d,ms in zip(data,[STEP,16*STEP,96*STEP])): raise RuntimeError('Eksik mum dizisi')
    return {tf:prepare(*data,trigger=tf) for tf in (15,30,60)} if all_frames else prepare(*data)
def history(symbol,days=90,trigger=15):
    now=int(time.time()*1000); start=now-(days+7)*96*STEP; frames=[]
    for tf,ms,begin in [('15m',STEP,start),('4h',16*STEP,start-80*96*STEP),('1d',96*STEP,start-150*96*STEP)]:
        rows=[]; cursor=begin
        while cursor<now:
            part=klines(symbol,tf,499,startTime=cursor,endTime=now)
            if not part: break
            rows.extend(part); nxt=int(part[-1][0])+ms
            if nxt<=cursor: break
            cursor=nxt
        frames.append(frame(rows,now))
    return prepare(*frames,trigger=trigger)
