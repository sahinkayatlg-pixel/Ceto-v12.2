"""Parallel setup candidates. Scores are heuristic, NOT calibrated probabilities."""
from bisect import bisect_right
from engine import continuous
from math import floor, isfinite

MOTORS=('PULLBACK','SWEEP','RETEST','MOMENTUM','RANGE')
def evaluate(symbol,h,f,btc1,btc4,tick,minqty,live=None):
    if min(len(h),len(f),len(btc4),len(btc1))<110: raise ValueError('Yetersiz mum')
    for arr,span in ((h,3600000),(f,14400000),(btc1,3600000),(btc4,14400000)):
        if not continuous(arr,span): raise ValueError('Eksik mum')
    i=len(h)-1; b=h[i]; p=h[i-1]; c=b['c']; a=b['atr']
    if a<=0 or c<=0: raise ValueError('Geçersiz ATR/fiyat')
    def hi(i,n): return max(x['h'] for x in h[i-n+1:i+1])
    def lo(i,n): return min(x['l'] for x in h[i-n+1:i+1])
    ft=[x['end'] for x in f]; btc_times=[x['end'] for x in btc4]; ht=[x['end'] for x in btc1]
    def context(k):
        x=h[k]; j=bisect_right(ft,x['t']-1)-1; t=bisect_right(btc_times,x['t']-1)-1; u=bisect_right(ht,x['end'])-1
        if j<3 or t<0 or u<0: raise ValueError('4S eşleşmesi yok')
        return f[j],f[j-3],btc4[t],btc1[u]
    q,qo,bt,bc=context(i)
    path=sum(abs(h[k]['c']-h[k-1]['c']) for k in range(i-48,i))
    er=abs(p['c']-h[i-49]['c'])/max(path,1e-30)
    wick=sum(1-abs(x['c']-x['o'])/max(x['h']-x['l'],tick) for x in h[i-48:i])/48
    compact=hi(i-1,12)-lo(i-1,12)<=3.0*p['atr']
    regime='SIKIŞMA' if compact else 'TREND' if er>=.28 and p['adx']>=20 else 'İĞNELİ' if wick>=.58 else 'YATAY/BELİRSİZ'
    vr=b['v']/max(b['vol'],1e-30); r=b['rsi']; rng=max(b['h']-b['l'],tick)
    motors={m:[] for m in MOTORS}; eligible=[]
    for d in (1,-1):
        L=d==1
        side='LONG' if L else 'SHORT'
        loc=(c-b['l'])/rng if L else (b['h']-c)/rng
        htfd=d*(q['c']-q['e50'])>0
        trend4=htfd and d*(q['e50']-qo['e50'])>0
        market=d*(bt['c']-bt['e50'])>0
        safe=d*(bc['c']-bc['o'])>=-.6*bc['atr']
        btc1ok=d*(bc['c']-bc['e20'])>0
        body=d*(c-b['o'])>0; ext=d*(c-b['e20'])/a
        near=0<=ext<=1.2
        quality=body and loc>=.65 and rng<=2*a and vr>=.85 and 35<=r<=65 and safe
        confirm=c>p['h'] if L else c<p['l']
        touch=(lo(i-1,3)<=p['e20']+.2*a and lo(i-1,3)>=p['e50']-.6*a) if L else (hi(i-1,3)>=p['e20']-.2*a and hi(i-1,3)<=p['e50']+.6*a)
        pull=trend4 and market and d*(b['e20']-b['e50'])>0 and d*(b['e20']-h[i-3]['e20'])>0 and touch and near and quality and confirm and d*(r-p['rsi'])>0
        lvl=lo(i-2,12) if L else hi(i-2,12)
        sweep=(p['l']<lvl<p['c'] and p['c']-p['l']>=.55*(p['h']-p['l'])) if L else (p['h']>lvl>p['c'] and p['h']-p['c']>=.55*(p['h']-p['l']))
        reversal=sweep and quality and confirm and d*(r-p['rsi'])>0 and -.5<=ext<=1.3 and d*(q['c']-q['e50'])>=-q['atr'] and btc1ok
        retest=False
        for k in range(i-1,i-7,-1):
            x=h[k]; z=h[k-1]; kq,kqo,kbt,kbc=context(k); ka=x['atr']; kr=max(x['h']-x['l'],tick)
            level=hi(k-1,12) if L else lo(k-1,12)
            tight=hi(k-1,12)-lo(k-1,12)<=4.5*z['atr']
            strong=(x['c']-x['l'])/kr if L else (x['h']-x['c'])/kr
            armed=tight and d*(kq['c']-kq['e50'])>0 and d*(kq['e50']-kqo['e50'])>0 and d*(kbt['c']-kbt['e50'])>0 and d*(x['c']-x['o'])>0 and strong>=.7 and x['v']>=x['vol']*1.3 and kr<=2.5*ka and d*(x['c']-level)>0
            if not armed: continue
            invalid=any(d*(y['c']-level)<-.5*y['atr'] for y in h[k+1:i])
            touched=(b['l']<=level+.25*a and c>level) if L else (b['h']>=level-.25*a and c<level)
            if not invalid and touched and quality and near and trend4 and market:
                retest=True; break
        momentum=trend4 and market and body and loc>=.75 and rng<=2*a and 1.2<=vr and .15<=ext<=1.2 and (50<=r<=68 if L else 32<=r<=50) and b['adx']>=23 and safe and (c>hi(i-1,8) if L else c<lo(i-1,8))
        rangelevel=lo(i-1,20) if L else hi(i-1,20)
        rangehit=b['l']<=rangelevel+.2*a and c>rangelevel if L else b['h']>=rangelevel-.2*a and c<rangelevel
        range_rev=er<=.23 and b['adx']<=22 and rangehit and body and loc>=.7 and rng<=2*a and vr>=1 and safe and (r<45 and r>p['rsi'] if L else r>55 and r<p['rsi']) and d*(q['c']-q['e50'])>=-q['atr'] and btc1ok
        triggers=dict(PULLBACK=pull,SWEEP=reversal,RETEST=retest,MOMENTUM=momentum,RANGE=range_rev)
        for m,on in triggers.items():
            if not on: continue
            preferred=(m=='PULLBACK' and regime=='TREND') or (m=='SWEEP' and regime=='İĞNELİ') or (m=='RETEST' and regime=='SIKIŞMA') or (m=='MOMENTUM' and regime=='TREND') or (m=='RANGE' and regime=='YATAY/BELİRSİZ')
            score=25+15*htfd+10*market+10*(d*(b['dp']-b['dm'])>0)+10*(vr>=1)+10*(0<=ext<=1)+10*(loc>=.7)+5*btc1ok+5*preferred
            stop=lo(i,4)-.25*a if L else hi(i,4)+.25*a
            dist=d*(c-stop); risk=0; reason=None
            if not (dist>2*tick and dist<=3.5*a and dist/c<=.045): reason='Stop mesafesi'
            else:
                qty=min(165/c,4/dist); risk=qty*dist
                if qty<minqty or risk*2.125-.165<2: reason='Minimum miktar/getiri'
                if reason is None and (live is None or not isfinite(live) or live<=0): reason='Güncel fiyat yok'
                elif reason is None and (d*(live-c)>.35*dist or d*(live-c)<-.5*dist): reason='Fiyat girişten uzak'
            if score<65 and reason is None: reason='Skor <65'
            cand=dict(motor=m,side=side,score=int(score),reason=reason,stop=stop,tp1=c+d*dist*1.25,tp2=c+d*dist*3,risk=risk)
            motors[m].append(cand)
            if reason is None: eligible.append(cand)
    eligible.sort(key=lambda x:(-x['score'],MOTORS.index(x['motor'])))
    best=eligible[0] if eligible else None
    conflict=bool(best and any(x['side']!=best['side'] and best['score']-x['score']<10 for x in eligible))
    if conflict: best=None
    result=dict(symbol=symbol,side=best['side'] if best else 'BEKLE',setup=best['motor'] if best else '—',score=best['score'] if best else None,regime=regime,er=round(er,3),wick=round(wick,3),price=c,live=live,stop=best['stop'] if best else None,tp1=best['tp1'] if best else None,tp2=best['tp2'] if best else None,risk=best['risk'] if best else None,qty=best['risk']/abs(c-best['stop']) if best else None,adx=b['adx'],rsi=r,volume=vr,end=b['end'],rejected='Ters yön çatışması' if conflict else None,motors=motors)
    return result
