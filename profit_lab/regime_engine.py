"""Forward-only paper ensemble. No order functions.
BTC regime is an experimental causal routing rule, not a validated backtest.
All entry decisions use closed 1h candles; 4h and daily use previous completed groups.
"""
from math import isfinite
from profit_engine_v1 import HOUR, btc_direction_allowed

def ema(p,x,n):
    return x if p is None else p+(x-p)*2/(n+1)

def parse(raw):
    b=[(int(x[0]),*map(float,x[1:6]),float(x[9])) for x in raw]
    if len(b)<3000 or any(y[0]-x[0]!=HOUR for x,y in zip(b,b[1:])):
        raise ValueError("Need 3000 contiguous closed hourly candles")
    if any(not all(isfinite(z) for z in x[1:]) or min(x[1:5])<=0 or x[5]<0 or x[6]<0 or x[6]>x[5]+1e-8 for x in b):
        raise ValueError("Invalid candle")
    return b

def features(b):
    e20=e50=f4=s4=de=dc=g4=gd=atr=prev=None
    for i,(t,o,h,l,c,v,buy) in enumerate(b):
        t4,td=t//(4*HOUR),t//(24*HOUR)
        if g4 is not None and g4[0]!=t4:
            f4=ema(f4,g4[1],20);s4=ema(s4,g4[1],50)
        if gd is not None and gd[0]!=td:
            dc=gd[1];de=ema(de,dc,20)
        g4,gd=(t4,c),(td,c)
        e20=ema(e20,c,20);e50=ema(e50,c,50)
        tr=h-l if prev is None else max(h-l,abs(h-prev),abs(l-prev))
        atr=tr if atr is None else (13*atr+tr)/14
        prev=c
        yield e20,e50,f4,s4,de,dc,atr

def classify(r48,f4,s4,dc,de):
    if None in (r48,f4,s4,dc,de): return "MIXED"
    if abs(r48)<=.03: return "RANGE"
    if r48>0 and f4>s4 and dc>de: return "UP"
    if r48<0 and f4<s4 and dc<de: return "DOWN"
    return "MIXED"

def btc_map(raw):
    b=parse(raw); out={}
    for i,(e20,e50,f4,s4,de,dc,atr) in enumerate(features(b)):
        if i<48: continue
        c=b[i][4];r12=c/b[i-12][4]-1;r48=c/b[i-48][4]-1
        out[b[i][0]]=(classify(r48,f4,s4,dc,de),r12,r48)
    return out

def select(regime,base,long1,long2):
    # A single trade per symbol; if both long methods agree use L2 breakout.
    if regime=="UP": return long2 or long1
    if regime=="DOWN": return base if base and base[0]==-1 else None
    if regime=="RANGE": return base
    return None

def entry(b,i,f,market):
    t,o,h,l,c,v,buy=b[i]
    e20,e50,f4,s4,de,dc,atr=f
    if i<50 or not atr or None in (f4,s4,de,dc) or market is None: return None
    regime,mom,r48=market
    va=sum(x[5] for x in b[i-20:i])/20
    lo=min(x[3] for x in b[i-5:i+1]);hi=max(x[2] for x in b[i-5:i+1])
    p3=b[i-3:i]
    def setup(d,sl,motor,low,high,min_target):
        r=d*(c-sl)
        if not low*atr<=r<=high*atr or 2*r/c<min_target: return None
        if not btc_direction_allowed(d,mom): return None
        return d,c,sl,r,motor,regime
    base=l1=l2=None
    if v>=va and abs(c-e20)<=2*atr:
        d=1 if f4>s4 and dc>de and c>e20 and lo<=e20 and c>max(x[2] for x in p3) else -1 if f4<s4 and dc<de and c<e20 and hi>=e20 and c<min(x[3] for x in p3) else 0
        if d:
            base=setup(d,lo-.25*atr if d==1 else hi+.25*atr,"SHORT-2R" if regime=="DOWN" else "RANGE-2R",.7,3,.004)
    if regime=="UP" and f4>s4 and dc>de and e20>e50 and v>0 and c>o and c>=l+.65*(h-l) and buy/v>=.5:
        lo8=min(x[3] for x in b[i-7:i+1])
        if v>=.9*va and lo8<=e20+.25*atr and c>e20 and c>max(x[2] for x in p3) and c-e20<=1.5*atr:
            l1=setup(1,min(lo8-.35*atr,e20-1.2*atr),"LONG-L1",1,4,.006)
        resistance=max(x[2] for x in b[i-25:i-1])
        if v>=1.2*va and b[i-1][4]>resistance and l<=resistance+.35*atr and c>resistance and c-resistance<=1.2*atr:
            l2=setup(1,min(l,b[i-1][3],resistance)-.5*atr,"LONG-L2",1,4,.006)
    return select(regime,base,l1,l2)

def replay(klines,start_ms,current_price,observed_high,observed_low,*,symbol,market):
    b=parse(klines);pos=None;hit1=False;trades=[]
    for i,f in enumerate(features(b)):
        t,o,h,l,c,v,buy=b[i]
        if pos:
            d,e,sl,r,motor,regime,born=pos
            tp1=e+d*r;tp2=e+d*2*r
            stop=l<=sl if d==1 else h>=sl
            target=h>=tp2 if d==1 else l<=tp2
            if stop or target:
                ex=(min(o,sl) if d==1 else max(o,sl)) if stop else tp2
                trades.append(dict(entry_time=born+HOUR,exit_bar=t,side="LONG" if d==1 else "SHORT",entry=e,tp1=tp1,tp2=tp2,sl=sl,net_r=(d*(ex-e)-.0014*e)/r,exit="SL" if stop else "TP2",hit1=hit1 or not stop,motor=motor,regime=regime))
                pos=None;hit1=False
                continue
            if h>=tp1 if d==1 else l<=tp1: hit1=True
        if pos or t<start_ms: continue
        setup=entry(b,i,f,market.get(t))
        if setup:
            pos=(*setup,t);hit1=False
    candidate=None
    if pos:
        d,e,sl,r,motor,regime,born=pos;tp1=e+d*r;tp=e+d*2*r
        age=(b[-1][0]-born)//HOUR
        verified=all(x is not None and isfinite(x) for x in (current_price,observed_high,observed_low)) and observed_low<=current_price<=observed_high
        touched=verified and (observed_low<=sl or observed_high>=tp1 if d==1 else observed_high>=sl or observed_low<=tp1)
        prior=market.get(b[-1][0])
        allowed=prior is not None and btc_direction_allowed(d,prior[1])
        fresh=bool(verified and not hit1 and not touched and allowed and age<=3 and abs(current_price-e)<=.25*r)
        candidate=dict(side="LONG" if d==1 else "SHORT",entry=e,tp=tp,tp1=tp1,sl=sl,entry_time=born+HOUR,hit1=hit1 or bool(verified and (observed_high>=tp1 if d==1 else observed_low<=tp1)),current_price=current_price,age_bars=age,fresh=fresh,status="FRESH" if fresh else "UNVERIFIED" if not verified else "TOUCHED" if touched or hit1 else "BTC_BLOCKED" if not allowed else "STALE",motor=motor,regime=regime)
    return dict(trades=trades,candidate=candidate,blocked_btc=0)
