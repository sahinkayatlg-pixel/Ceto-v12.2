"""Independent, read-only early anomaly radar. Scores are uncalibrated."""
import math
from statistics import median
from concurrent.futures import ThreadPoolExecutor, as_completed

F = 'https://fapi.binance.com'
SPANS = {'1m':60000,'5m':300000,'15m':900000}

def closed(raw, interval, cutoff, minimum):
    end = cutoff // SPANS[interval] * SPANS[interval]
    rows = [r for r in raw if int(r[6]) < end]
    if len(rows) < minimum or int(rows[-1][6]) != end-1:
        raise ValueError('Eksik kapanmış mum: '+interval)
    if any(int(b[0])-int(a[0]) != SPANS[interval] for a,b in zip(rows,rows[1:])):
        raise ValueError('Mum dizisinde boşluk: '+interval)
    return rows

def candles(get, symbol, interval, cutoff, limit):
    end = cutoff // SPANS[interval] * SPANS[interval]
    return closed(get(F,'/fapi/v1/klines',symbol=symbol,interval=interval,
                      endTime=end-1,limit=limit), interval, cutoff, limit)

def features(rows):
    last=rows[-1]; prev=rows[-25:-1]
    price=float(last[4]); start=float(last[1]); v=float(last[7])
    base=median(float(x[7]) for x in prev)
    if min(price,start,base,v)<=0: raise ValueError('Geçersiz hacim/fiyat')
    return {'price':price,'volume':v,'rvol':v/base,
            'buy':float(last[10])/v,
            'change5':100*(price/start-1),
            'change60':100*(price/float(rows[-13][4])-1),
            'breakout':price>max(float(x[2]) for x in prev),
            'end':int(last[6])+1}

def radar_features(rows, btc_change60):
    x=features(rows)
    if len(rows)<27: raise ValueError('Hacim devamlılığı için veri eksik')
    previous=max(features(rows[:-1])['rvol'],features(rows[:-2])['rvol'])
    return dict(x,prev_rvol=previous,btc_change60=btc_change60)

def detector(x, oi):
    # Experimental filters tested on the same historical sample, not validated out of sample.
    prev=x.get('prev_rvol'); btc=x.get('btc_change60')
    if x['change60']>=25 or x['change5']>=12: return 'GEÇ HAREKET / RİSK'
    if prev is None or btc is None or oi is None: return 'EKSİK VERİ'
    c=x['change60']; r=x['rvol']
    if not (0<x['change5']<12 and 0<=c<15): return '—'
    confirm=oi>=5 or x['buy']>=.55
    if r>=10 and prev>=2 and c>btc:
        return 'PATLAMA DEDEKTÖRÜ' if confirm else 'HACİM ANOMALİSİ'
    if r>=3 and prev>=1.5 and c>=1 and c-btc>=2 and confirm:
        return 'ERKEN KEŞİF'
    return '—'

def potential(x):
    return detector(x,5) in ('PATLAMA DEDEKTÖRÜ','ERKEN KEŞİF')

def base_score(x):
    v=x['rvol']; b=x['buy']; c=x['change5']
    return ((25 if v>=3 else 15 if v>=2 else 8 if v>=1.5 else 0)
          + (20 if b>=.60 else 12 if b>=.55 else 0)
          + (10 if x['breakout'] and c>0 else 4 if c>0 else 0))

def enrich(get, symbol, x, cutoff):
    errors=[]; oi=None; funding=None; m1=None; m15=None
    try:
        a=candles(get,symbol,'1m',cutoff,6)
        m1=100*(float(a[-1][4])/float(a[-4][4])-1)
    except Exception as e: errors.append('1m: '+str(e))
    try:
        a=candles(get,symbol,'15m',cutoff,9)
        m15=100*(float(a[-1][4])/float(a[-2][4])-1)
    except Exception as e: errors.append('15m: '+str(e))
    try:
        a=get(F,'/futures/data/openInterestHist',symbol=symbol,period='5m',limit=12,endTime=cutoff)
        a=sorted((r for r in a if int(r['timestamp'])<=cutoff),key=lambda r:int(r['timestamp']))
        if len(a)<4 or cutoff-int(a[-1]['timestamp'])>600000 or int(a[-1]['timestamp'])-int(a[-4]['timestamp'])!=900000:
            raise ValueError('OI verisi eski/eksik')
        oi=100*(float(a[-1]['sumOpenInterest'])/float(a[-4]['sumOpenInterest'])-1)
    except Exception as e: errors.append('OI: '+str(e))
    try:
        a=get(F,'/fapi/v1/fundingRate',symbol=symbol,limit=1,endTime=cutoff)
        if not a or not 0<=cutoff-int(a[-1]['fundingTime'])<=9*3600000:
            raise ValueError('Funding eski/eksik')
        funding=100*float(a[-1]['fundingRate'])
    except Exception as e: errors.append('Funding: '+str(e))
    score=base_score(x)
    score+=5 if m15 is not None and m15>0 and m1 is not None and m1>0 else 0
    score+=20 if oi is not None and oi>=8 else 12 if oi is not None and oi>=3 else 0
    score+=10 if funding is not None and funding<=-.03 else 0
    # 90 points available. News and liquidation feeds not implemented.
    extended=x['change60']>=25 or x['change5']>=12
    if extended: label='GEÇ HAREKET / RİSK'
    elif errors: label='EKSİK VERİ / İNCELE'
    elif score>=80: label='ÖNCELİKLİ İNCELE'
    elif score>=65: label='ANORMAL HAREKET'
    elif score>=50: label='İZLE'
    else: label='ZAYIF'
    return dict(x,symbol=symbol,score=score,oi=oi,funding=funding,m1=m1,m15=m15,
                label=label,errors=errors,extended=extended,detector=detector(x,oi))

def run_radar(get, limit, state, lock):
    try:
        cutoff=int(get(F,'/fapi/v1/time')['serverTime'])//300000*300000
        info=get(F,'/fapi/v1/exchangeInfo')
        syms=[r['symbol'] for r in info['symbols'] if r.get('status')=='TRADING'
              and r.get('contractType')=='PERPETUAL' and r.get('quoteAsset')=='USDT']
        if limit:
            tick=get(F,'/fapi/v1/ticker/24hr')
            vols={r['symbol']:float(r['quoteVolume']) for r in tick}
            syms=sorted(syms,key=lambda s:vols.get(s,0),reverse=True)[:limit]
        else: syms.sort()
        with lock: state.update(total=len(syms),cutoff=cutoff,message='5 dk ön tarama')
        try:
            btc=candles(get,'BTCUSDT','5m',cutoff,27)
            btc_change60=100*(float(btc[-1][4])/float(btc[-13][4])-1)
        except Exception as e:
            btc_change60=None
            with lock: state['errors'].append({'symbol':'BTCUSDT','error':str(e)})
        candidates=[]
        with ThreadPoolExecutor(max_workers=6) as pool:
            jobs={pool.submit(lambda s:radar_features(candles(get,s,'5m',cutoff,27),btc_change60),s):s for s in syms}
            for f in as_completed(jobs):
                s=jobs[f]
                try:
                    x=f.result()
                    if x['rvol']>=1.5 and x['change5']>0:
                        candidates.append((s,x))
                except Exception as e:
                    with lock: state['errors'].append({'symbol':s,'error':str(e)})
                finally:
                    with lock: state['done']+=1
        candidates.sort(key=lambda t:(potential(t[1]),base_score(t[1]),t[1]['rvol']),reverse=True)
        selected=candidates[:25]
        with lock: state.update(candidates=len(candidates),enrich_total=len(selected),message='Adaylar detaylı inceleniyor')
        with ThreadPoolExecutor(max_workers=5) as pool:
            jobs={pool.submit(enrich,get,s,x,cutoff):s for s,x in selected}
            for f in as_completed(jobs):
                try:
                    row=f.result()
                    with lock: state['rows'].append(row)
                except Exception as e:
                    with lock: state['errors'].append({'symbol':jobs[f],'error':str(e)})
                finally:
                    with lock: state['enrich_done']+=1
        with lock: state['message']='Tarama tamamlandı; sonuçlar kapanış anına aittir.'
    except Exception as e:
        with lock: state['message']='Radar başarısız: '+str(e)
    finally:
        with lock: state['running']=False

def initial_state():
    return dict(running=False,done=0,total=0,candidates=0,enrich_total=0,enrich_done=0,
                cutoff=None,rows=[],errors=[],message='Radar taraması başlatılmadı.')
