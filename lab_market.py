"""Signal Lab adapter: one existing Guardian market client and disk cache."""
import time
from urllib.parse import urlencode
import shared_market as market
from lab_engine import frame,prepare,STEP,features,aggregate,aligned

def get(path,**params):
    if path=='/fapi/v1/ticker/price':
        return [{'symbol':x['symbol'],'price':x['lastPrice']} for x in market.get('/fapi/v1/ticker/24hr')]
    return market.get(path+('?' + urlencode(params) if params else ''))

def cooldown_remaining():
    return market.remaining() if market.BASE is not None else 0

def cooldown_status():
    n=cooldown_remaining()
    return f'Ortak Binance kota beklemesi: {n} sn. Tarama durdu.' if n else ''

def stream_status():
    if market.BASE is None:return {}
    s=market.status()
    return dict(connections=int(bool(s['ws']))+int(bool(s['kline_ws'])),ws_hits=s['hits'],rest_hits=s['requests'],last_event=0,blocked=bool(s['cooldown_seconds']))

def universe():
    info=get('/fapi/v1/exchangeInfo')
    tick=get('/fapi/v1/ticker/24hr')
    volumes={x['symbol']:float(x['quoteVolume']) for x in tick}
    syms=[x['symbol'] for x in info['symbols'] if x['status']=='TRADING' and x['contractType']=='PERPETUAL' and x['quoteAsset']=='USDT' and x.get('underlyingType')=='COIN']
    return sorted(syms,key=lambda s:volumes.get(s,0),reverse=True),volumes

def live(symbol,now=None,all_frames=False):
    now=int(time.time()*1000) if now is None else now
    data=[]
    for tf,ms,n in [('15m',STEP,499),('4h',16*STEP,180),('1d',96*STEP,180)]:
        cut=now//ms*ms
        rows=get('/fapi/v1/klines',symbol=symbol,interval=tf,limit=n,endTime=cut-1)
        d=frame(rows,cut)
        if len(d)<65 or int(d.end.iloc[-1])!=cut-1 or (d.index.to_series().diff().dropna()!=ms).any():
            raise RuntimeError(f'{tf}: eksik veya güncel olmayan kapanmış mum')
        data.append(d)
    return {tf:prepare(*data,trigger=tf) for tf in (15,30,60)} if all_frames else prepare(*data)

def radar_row(symbol,now):
    """Same 15m feature and 30m alignment as full scan; no 4h/day calls."""
    cut=now//STEP*STEP
    d=frame(get('/fapi/v1/klines',symbol=symbol,interval='15m',limit=499,endTime=cut-1),cut)
    if len(d)<125 or int(d.end.iloc[-1])!=cut-1 or (d.index.to_series().diff().dropna()!=STEP).any():
        raise RuntimeError('15 dk radar verisi eksik')
    return aligned(features(d),aggregate(d,2),'m30_').iloc[-1]

def closed_since(symbol,start,now,limit=499):
    cut=now//STEP*STEP
    if start>=cut:return [],cut
    end=min(cut,start+limit*STEP)
    rows=get('/fapi/v1/klines',symbol=symbol,interval='15m',startTime=start,endTime=end-1,limit=(end-start)//STEP)
    rows=sorted((r for r in rows if start<=int(r[0])<end and int(r[6])<cut),key=lambda r:int(r[0]))
    if len(rows)!=(end-start)//STEP or any(int(r[0])!=start+i*STEP or int(r[6])!=start+(i+1)*STEP-1 for i,r in enumerate(rows)):
        raise RuntimeError('TP/SL kontrolü için kapanmış mum dizisi eksik')
    return rows,cut

def btc_direction(now):
    out={}
    for tf,ms in [('4h',16*STEP),('1d',96*STEP)]:
        cut=now//ms*ms
        d=frame(get('/fapi/v1/klines',symbol='BTCUSDT',interval=tf,limit=180,endTime=cut-1),cut)
        if len(d)<65 or int(d.end.iloc[-1])!=cut-1 or (d.index.to_series().diff().dropna()!=ms).any():
            raise RuntimeError('BTC '+tf+' verisi eksik')
        z=features(d).iloc[-1]
        label='YÜKSELİŞ' if z.c>z.e>z.s else 'DÜŞÜŞ' if z.c<z.e<z.s else 'YATAY / KARMA'
        out[tf]=dict(direction=label,asof=cut)
    return out
