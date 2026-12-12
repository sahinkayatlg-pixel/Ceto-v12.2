"""Experimental 1h baseline, isolated from production. No orders or exchange calls.
Input: symbol, contiguous closed Binance 1h klines (>=3000), aligned closed BTC
1h klines for altcoins, optional current
price and observed high/low since the final closed candle. Ambiguous exit -> SL.
"""
from math import isfinite

HOUR = 3600000

def btc_direction_allowed(side, momentum):
    return momentum is not None and isfinite(momentum) and side*momentum >= 0

def replay(klines, start_ms, current_price=None, observed_high=None, observed_low=None, *, symbol, btc_klines=None):
    # BTC itself keeps the original entry model; altcoins require aligned BTC data.
    is_btc = symbol.upper() in ("BTCUSDT", "BTCUSDT.P")
    btc = {int(x[0]): float(x[4]) for x in (btc_klines or [])}
    def btc_momentum(t):
        if any(t-k*HOUR not in btc for k in range(13)):
            return None
        values = [btc[t-k*HOUR] for k in range(13)]
        if not all(isfinite(x) and x>0 for x in values):
            return None
        return values[0]/values[12]-1
    def allowed(side,t):
        return is_btc or btc_direction_allowed(side,btc_momentum(t))
    blocked_btc=0
    b = [(int(x[0]), *map(float, x[1:6])) for x in klines]
    if len(b)<3000 or any(y[0]-x[0]!=HOUR for x,y in zip(b,b[1:])):
        raise ValueError("Need >=3000 contiguous CLOSED hourly candles")
    if any(not all(isfinite(z) for z in x[1:]) or min(x[1:5])<=0 or x[5]<0 for x in b):
        raise ValueError("Invalid candle")
    def ema(p,x,n):
        return x if p is None else p+(x-p)*2/(n+1)
    e20=e4a=e4b=ed=dc=atr=prev=g4=gd=pos=None
    equity=peak=100.0
    drawdown=0.0
    trades=[]
    hit1=False
    for i,(t,o,h,l,c,v) in enumerate(b):
        t4,td=t//(4*HOUR),t//(24*HOUR)
        if g4 is not None and g4[0]!=t4:
            e4a=ema(e4a,g4[1],20)
            e4b=ema(e4b,g4[1],50)
        if gd is not None and gd[0]!=td:
            dc=gd[1]
            ed=ema(ed,dc,20)
        g4,gd=(t4,c),(td,c)
        e20=ema(e20,c,20)
        tr=h-l if prev is None else max(h-l,abs(h-prev),abs(l-prev))
        atr=tr if atr is None else (atr*13+tr)/14
        prev=c
        if pos:
            d,e,sl,tp,r,born=pos
            stop=l<=sl if d==1 else h>=sl
            target=h>=tp if d==1 else l<=tp
            if stop or target:
                x=(min(o,sl) if d==1 else max(o,sl)) if stop else tp
                ret=d*(x-e)/e-0.0014
                equity*=1+0.1*ret
                peak=max(peak,equity)
                drawdown=max(drawdown,(peak-equity)/peak*100)
                trades.append({"entry_time":born+HOUR,"exit_bar":t,"side":"LONG" if d==1 else "SHORT","entry":e,"tp1":e+d*r,"tp2":tp,"sl":sl,"return":ret,"net_r":(d*(x-e)-0.0014*e)/r,"exit":"SL" if stop else "TP2","hit1":hit1 or not stop})
                pos=None
                hit1=False
                continue
            if (h>=e+r if d==1 else l<=e-r):
                hit1=True
        if t<start_ms or i<50 or pos or ed is None:
            continue
        recent=b[i-5:i+1]
        lo=min(x[3] for x in recent)
        hi=max(x[2] for x in recent)
        va=sum(x[5] for x in b[i-20:i])/20
        if v<va or abs(c-e20)>2*atr:
            continue
        d=1 if e4a>e4b and dc>ed and c>e20 and lo<=e20 and c>max(x[2] for x in b[i-3:i]) else -1 if e4a<e4b and dc<ed and c<e20 and hi>=e20 and c<min(x[3] for x in b[i-3:i]) else 0
        if not d:
            continue
        sl=lo-.25*atr if d==1 else hi+.25*atr
        r=d*(c-sl)
        if not .7*atr<=r<=3*atr or 2*r/c<.004:
            continue
        if not allowed(d,t):
            blocked_btc+=1
            continue
        pos=(d,c,sl,c+d*2*r,r,t)
        hit1=False
    candidate=None
    if pos:
        d,e,sl,tp,r,born=pos
        age=(b[-1][0]-born)//HOUR
        # Never label an unverified intrabar opportunity fresh.
        verified=all(x is not None and isfinite(x) for x in (current_price,observed_high,observed_low))
        if verified:
            verified=observed_low<=current_price<=observed_high
        tp1=e+d*r
        untouched=verified and not hit1 and (observed_low>sl and observed_high<tp1 if d==1 else observed_high<sl and observed_low>tp1)
        btc_ok=allowed(d,b[-1][0])
        fresh=bool(untouched and btc_ok and age<=3 and abs(current_price-e)<=.25*r)
        candidate={"side":"LONG" if d==1 else "SHORT","entry":e,"tp":tp,"sl":sl,"entry_time":born+HOUR,"tp1":tp1,"hit1":hit1 or bool(verified and (observed_high>=tp1 if d==1 else observed_low<=tp1)),"current_price":current_price,"age_bars":age,"fresh":fresh,"status":"FRESH" if fresh else "UNVERIFIED" if not verified else "TOUCHED" if not untouched else "BTC_BLOCKED" if not btc_ok else "STALE"}
    return {"net_closed_pct":equity-100,"closed_drawdown_pct":drawdown,"trades":trades,"candidate":candidate,"blocked_btc":blocked_btc}

if __name__=="__main__":
    import json,sys
    data=json.load(sys.stdin)
    print(json.dumps(replay(**data),ensure_ascii=False))
