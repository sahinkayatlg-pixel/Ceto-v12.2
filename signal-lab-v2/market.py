import os,time,threading,requests,math
from email.utils import parsedate_to_datetime
from engine import frame,STEP,prepare
BASE=os.getenv('BINANCE_BASE','https://fapi.binance.com').rstrip('/')
lock=threading.Lock(); next_at=0.; blocked=0.; cache={}; local=threading.local()
# One shared outbound request lane for scan and position monitor.
GAP=max(0.8,float(os.getenv('BINANCE_REQUEST_GAP','0.8')))
def cooldown_status():
    remaining=math.ceil(max(0,blocked-time.monotonic()))
    return f'Binance kota beklemesi: {remaining} sn; tarama kaldığı yerden otomatik devam edecek' if remaining else ''
def retry_seconds(r,fallback):
    raw=r.headers.get('Retry-After')
    if raw:
        try: return max(fallback,float(raw))
        except ValueError:
            try: return max(fallback,parsedate_to_datetime(raw).timestamp()-time.time())
            except Exception: pass
    return fallback
def get(path,**params):
    global next_at,blocked
    transient=0; throttles=0
    if not hasattr(local,'session'): local.session=requests.Session()
    while True:
        with lock:
            wait=max(0,next_at-time.monotonic(),blocked-time.monotonic())
            if wait<=0:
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
                    sec=retry_seconds(r,min(900,60*2**min(throttles-1,4)) if r.status_code==429 else 300)
                    # Binance can report an absolute ban expiry in its JSON error.
                    if r.status_code==418:
                        try:
                            import re
                            match=re.search(r'banned until (\d+)',str(r.json()),re.I)
                            if match: sec=max(sec,int(match.group(1))/1000-time.time()+2)
                        except Exception: pass
                    blocked=max(blocked,time.monotonic()+sec)
                    print(f'Binance HTTP {r.status_code}; pause {sec:.0f}s; automatic retry',flush=True)
                    if throttles>=8: raise RuntimeError(f'Binance HTTP {r.status_code}: tekrar deneme sınırı aşıldı')
                    continue
                if r.status_code in (403,451): raise RuntimeError(f'Binance HTTP {r.status_code}: erişim engeli')
                if r.status_code>=500 and transient<2:
                    transient+=1; next_at=time.monotonic()+2; continue
                r.raise_for_status(); data=r.json()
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
        key=(symbol,tf,now//ms); rows=cache.get(key)
        if rows is None:
            rows=klines(symbol,tf,n,endTime=now); cache[key]=rows
            if len(cache)>3500: cache.clear()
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
