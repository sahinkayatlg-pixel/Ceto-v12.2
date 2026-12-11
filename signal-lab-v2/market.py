import os,time,threading,requests,math,json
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
    global next_at,soft_until
    transient=0; throttles=0
    if not hasattr(local,'session'): local.session=requests.Session()
    while True:
        with lock:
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
                    try: detail=str(r.json().get('msg') or r.json().get('message') or '')[:220]
                    except (ValueError,AttributeError): detail='Borsa HTTP erişim isteğini reddetti'
                    print(f'Binance access denied HTTP {r.status_code} {path}: {detail}',flush=True)
                    raise RuntimeError(f'Binance HTTP {r.status_code}: erişim reddedildi. {detail}')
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
    return sorted(valid,key=lambda s:volumes.get(s,0),reverse=True),volumes
def klines(symbol,tf,limit=499,**kw): return get('/fapi/v1/klines',symbol=symbol,interval=tf,limit=limit,**kw)
def live(symbol,now=None,all_frames=False):
    now=int(time.time()*1000) if now is None else now; data=[]
    for tf,ms,n in [('15m',STEP,499),('4h',16*STEP,180),('1d',96*STEP,180)]:
        key=(symbol,tf); bucket=now//ms
        with cache_lock: previous=cache.get(key)
        if previous and previous[0]==bucket:
            rows=previous[1]
        else:
            delta=bucket-previous[0] if previous else n
            if previous and 0<delta<min(97,n-1):
                fresh=klines(symbol,tf,delta+2,endTime=now)
                merged={int(row[0]):row for row in previous[1]+fresh}
                rows=[merged[k] for k in sorted(merged)][-n:]
            else: rows=klines(symbol,tf,n,endTime=now)
            check=frame(rows,now)
            if check.empty or int(check.end.iloc[-1]) < bucket*ms-1 or (len(check)>1 and (check.index.to_series().diff().dropna()!=ms).any()):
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
