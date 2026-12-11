import os,time,threading,requests
from engine import frame,STEP,prepare
BASE=os.getenv('BINANCE_BASE','https://fapi.binance.com').rstrip('/')
lock=threading.Lock(); next_at=0.; blocked=0.; cache={}; local=threading.local()
def get(path,**params):
    global next_at,blocked
    for attempt in range(3):
        with lock:
            wait=max(0,next_at-time.monotonic(),blocked-time.monotonic())
            if wait>120: raise RuntimeError('Binance bekleme süresi aktif; tekrar denemeyin')
            next_at=time.monotonic()+wait+.17
        time.sleep(wait)
        if not hasattr(local,'session'): local.session=requests.Session()
        try: r=local.session.get(BASE+path,params=params,timeout=12)
        except requests.RequestException:
            if attempt==2: raise
            time.sleep(1+attempt); continue
        if r.status_code in (418,429):
            try: sec=max(60,float(r.headers.get('Retry-After',60)))
            except ValueError: sec=120
            with lock: blocked=max(blocked,time.monotonic()+sec)
            raise RuntimeError(f'Binance HTTP {r.status_code}: tarama durdurulmalı; {sec:.0f} sn bekleme')
        if r.status_code in (403,451): raise RuntimeError(f'Binance HTTP {r.status_code}: erişim engeli')
        if r.status_code>=500 and attempt<2: time.sleep(2); continue
        r.raise_for_status(); data=r.json()
        if isinstance(data,dict) and 'code' in data and data['code']<0: raise RuntimeError(str(data))
        return data
    raise RuntimeError('Veri alınamadı')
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
