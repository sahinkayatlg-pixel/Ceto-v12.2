"""Guardian V5.2 LAB experimental public-data paper scanner. No trading API."""
import guardian_v4 as v4
import os, sys, time, math, threading, json
from urllib.parse import urlencode
H=v4.H
Q=H//4
FEE=v4.FEE
SLIP=v4.SLIP
v4.DB=os.getenv("CETO_V52_DB","data/guardian_v52.sqlite")
STOP_MULT=1.25
MIN_STOP_ATR=1.75
MIN_GROSS_RR=1.25
MAX_STOP_PCT=.045*STOP_MULT
REVISION='V16.7-F-PAPER'
PAPER_EQUITY=1000.0
MAX_ACTIVE_F=4
RISK_F=.005
MAX_NEW_PER_SCAN=3
# Experimental paper-only revision: B quarantined until independent validation.
LEGACY_RISK=4.0
CAP=250.0
REGIME={"kind":"neutral","label":"Piyasa verisi bekleniyor","cutoff":0}
BTC_SNAPSHOT={}
def mean(a):return sum(a)/len(a)
def ema(a,n):return v4.ema(a,n)
def atr(a):return mean([max(b[2]-b[3],abs(b[2]-a[i-1][4]),abs(b[3]-a[i-1][4])) for i,b in enumerate(a) if i>=len(a)-14])
def features(a,cutoff):
    a=[b for b in a if b[0]+H<=cutoff][-240:]
    if len(a)<205 or a[-1][0]!=cutoff-H or any(y[0]-x[0]!=H for x,y in zip(a,a[1:])):return None
    g={}
    for b in a:g.setdefault(b[0]//(4*H),[]).append(b)
    f=[b[-1][4] for b in g.values() if len(b)==4]
    if len(f)<50:return None
    h=[b[4] for b in a];c=h[-1];e=ema(h,20);e50=ema(h,50);f20=ema(f,20);f50=ema(f,50)
    d=-1 if e<e50 and f20<f50 else 1 if e>e50 and f20>f50 else 0
    A=atr(a)
    if A<=0:return None
    fast=fast_direction(h,e,e50,A)
    return dict(a=a,c=c,e=e,e50=e50,f20=f20,d=d,fast=fast,A=A,vol=a[-1][5]/max(1e-12,mean([b[5] for b in a[-21:-1]])),slope=f20-ema(f[:-3],20),lo=min(b[3] for b in a[-24:]),hi=max(b[2] for b in a[-24:]))
def fast_direction(h,e,e50,A):
    if len(h)<25 or A<=0:return 0
    c=h[-1]
    for d in (1,-1):
        if d*(e-e50)>0 and d*(c-e)>.25*A and d*(c-h[-5])>A and d*(c-h[-13])>1.5*A:
            return d
    return 0
def regime(f):
    if not f:return 0
    d=f["d"]
    return d if d and d*(f["c"]-f["e"])>=0 and d*f["slope"]>=.15*f["A"] and abs(f["e"]-f["e50"])>=.35*f["A"] else 0
def structural_stop(entry,d,A,qa,a,q):
    if d not in (-1,1) or min(entry,A,qa)<=0:return None
    # Only already closed bars; confirmed swing requires two bars on each side.
    levels=[]
    ix=3 if d>0 else 2
    for rows in (a[-48:],q[-40:]):
        for i in range(2,len(rows)-2):
            p=rows[i][ix];near=rows[i-2:i]+rows[i+1:i+3]
            if all(d*(x[ix]-p)>0 for x in near):levels.append(p)
        # Established recent range extremes provide a structural fallback.
        for n in (5,12,24):
            if len(rows)>=n:
                levels.append((min if d>0 else max)(b[ix] for b in rows[-n:]))
    buffer=max(.20*A,.35*qa)
    choices=[]
    for level in levels:
        distance=d*(entry-level)
        # Never tighten a structural stop to a fixed dollar budget.
        if distance<.55*A:continue
        sl=level-d*buffer
        risk=d*(entry-sl)
        if sl>0 and risk/entry<=MAX_STOP_PCT:choices.append((risk,sl))
    return min(choices)[1] if choices else None

def stop_geometry(entry,d,A,qa,base_risk,a,q,engine):
    if d not in (-1,1) or min(entry,A,qa,base_risk)<=0:return None
    sl=structural_stop(entry,d,A,qa,a,q)
    if sl is None:return None
    risk=abs(entry-sl)
    # Targets are derived from the actual structural stop, not the preliminary ATR estimate.
    if risk<.75*A or 2*base_risk/risk<MIN_GROSS_RR:return None
    tp1=entry+d*2*risk;tp2=entry+d*3*risk
    if min(sl,tp1,tp2)<=0:return None
    def net(px):return d*(px*(1-d*SLIP)-entry*(1+d*SLIP))/entry-FEE*(1+px/entry)
    loss=-net(sl)
    if loss<=0 or (.5*net(tp1)+.5*net(tp2))/loss<1.8:return None
    return sl,tp1,tp2

def clamp(x):return max(0.,min(1.,x))
def market_context(btc,fs,total):
    valid=[f for f in fs if f]
    if not btc or len(valid)<max(1,.75*total):return None
    up=sum(f["d"]==1 for f in valid)/len(valid)
    down=sum(f["d"]==-1 for f in valid)/len(valid)
    b=regime(btc)
    breadth=1 if up>=.55 and up-down>=.20 else -1 if down>=.55 and down-up>=.20 else 0
    fu=sum(f.get("fast",0)==1 for f in valid)/len(valid)
    fd=sum(f.get("fast",0)==-1 for f in valid)/len(valid)
    fb=1 if fu>=.20 and fu-fd>=.15 else -1 if fd>=.20 and fd-fu>=.15 else 0
    bf=btc.get("fast",0)
    # Fast recovery confirmed by broad participation; not a claim of long-term reversal.
    transition=bf if bf and bf==fb and (b!=bf or breadth!=bf) else 0
    direction=transition or (b if b and breadth==b and bf!=-b else 0)
    return dict(direction=direction,btc=b,breadth=breadth,up=up,down=down,transition=transition,fast_btc=bf,fast_up=fu,fast_down=fd)
def coin_direction(f,ctx):
    fast=f.get("fast",0);slow=f["d"]
    if ctx.get("transition") and fast==ctx["transition"]:return fast
    if fast and fast==-slow:return 0
    return slow
def relative_strength(f,btc,d):
    a=f["a"];b=btc["a"]
    if len(a)<25 or len(b)<25:return None
    def ret(rows,n):return 100*(rows[-1][4]/rows[-1-n][4]-1)
    return [(d*ret(a,n),d*(ret(a,n)-ret(b,n))) for n in (4,12,24)]
def discovery(f,btc):
    # Discovery only: no 4h EMA alignment or mandatory 24h outperformance.
    if not f or not btc:return []
    a=f["a"];A=f["A"];c=f["c"]
    if len(a)<25 or A<=0:return []
    out=[]
    for d in (1,-1):
        r=relative_strength(f,btc,d)
        if not r:continue
        recent=d*(c-a[-2][4]);four=d*(c-a[-5][4])
        if (f.get("fast")==d or f["d"]==d or
            (four>.45*A and recent>-.25*A) or
            (recent>.35*A and d*(c-f["e"])>0) or
            (four>0 and r[0][1]>.35 and recent>0)):
            out.append(d)
    return out
def final_direction(f,btc,ctx,d,q,bq=None):
    if len(q)<40 or not bq or len(bq)<40 or q[-1][0]!=bq[-1][0]:return None
    qa=atr(q);A=f["A"];c=q[-1][4];cl=[b[4] for b in q];bl=[b[4] for b in bq]
    if qa<=0:return None
    e9=ema(cl,9);e21=ema(cl,21)
    # A pullback can be negative over 1h without invalidating a 2-3h trend.
    if d*(e9-e21)<=0 or d*(c-e9)<=0 or d*(c-cl[-9])<.2*qa:return None
    def change(xs,n):return 100*(xs[-1]/xs[-1-n]-1)
    own2=d*change(cl,8);own4=d*change(cl,16)
    rel2=d*(change(cl,8)-change(bl,8));rel4=d*(change(cl,16)-change(bl,16))
    btc_fast=0
    be9=ema(bl,9);be21=ema(bl,21);ba=atr(bq)
    for side in (1,-1):
        if side*(be9-be21)>0 and side*(bl[-1]-bl[-9])>.35*ba:btc_fast=side
    market_side=ctx["direction"] or btc_fast
    opposing=market_side==-d or btc_fast==-d
    if opposing:
        # A genuine counter-market coin must rise/fall on its own, not merely outperform.
        if own2<=0 or own4<=0 or rel2<.40 or rel4<.65:return None
        if mean([b[5] for b in q[-4:]])<1.05*mean([b[5] for b in q[-24:-4]]):return None
        return "Ayrışma",17
    if market_side==d and (own4>0 or f["d"]==d or f.get("fast")==d):
        return "Trend / tepki",20
    if own2>0 and own4>0 and rel2>=.15 and rel4>=.25:return "Bağımsız yön",18
    # In a flat market, a persistent coin trend remains eligible even if BTC is also flat.
    if market_side==0 and own4>0 and f["d"]==d:return "Yatay trend",18
    return None
def direction_gate(f,btc,ctx):
    d=coin_direction(f,ctx)
    if not d or d*(f["c"]-f["e50"])<=0:return None
    if d*f["slope"]<=0 and not (ctx.get("transition")==d and f.get("fast")==d):return None
    relative=relative_strength(f,btc,d)
    if relative is None:return None
    if ctx["direction"]==d:
        if relative[0][0]<=0 or relative[1][0]<=0:return None
        return ("Tepki" if ctx.get("transition")==d else "Trend"),18
    if ctx.get("fast_btc")==-d and not ctx.get("transition"):return None
    counter=ctx["btc"]==-d or ctx["breadth"]==-d or ctx.get("transition")==-d
    limits=(.6,1.5,3.) if counter else (.4,1.,2.)
    if any(own<=0 or rel<limit for (own,rel),limit in zip(relative,limits)):return None
    if f["vol"]<(1.3 if counter else 1.1) or d*(f["c"]-f["e"])<=0:return None
    return "Ayrışma",16 if counter else 17
def entry_setup(q,d,A):
    if len(q)<40 or A<=0:return None
    qa=atr(q);last=q[-1];prev=q[-2]
    if qa<=0:return None
    c=last[4];qe=ema([b[4] for b in q],9);qe21=ema([b[4] for b in q],21)
    prev_e=ema([b[4] for b in q[:-1]],9)
    span=last[2]-last[3];body=d*(c-last[1])
    if span<=0 or body<.12*qa or body/span<.25 or d*(qe-qe21)<=0 or d*(c-qe)<=0:return None
    if (last[2]-c if d>0 else c-last[3])/span>.40:return None
    if d*(c-qe)>1.25*qa or body>1.5*qa:return None
    vol=last[5]/max(1e-12,mean([b[5] for b in q[-21:-1]]))
    if vol<.85:return None
    older=q[-16:-4]
    level=max(b[2] for b in older) if d>0 else min(b[3] for b in older)
    broke=any(d*(b[4]-level)>.1*qa for b in q[-4:-1])
    retest=min(b[3] for b in q[-2:]) if d>0 else max(b[2] for b in q[-2:])
    if broke and abs(retest-level)<=.5*qa and .05*qa<d*(c-level)<=.9*qa and vol>=1.05:
        return "Retest",level,qa,vol,30
    touch=min(b[3] for b in q[-3:]) if d>0 else max(b[2] for b in q[-3:])
    # Confirm recovery from the EMA zone; do not require an unusually large breakout candle.
    if abs(touch-prev_e)<=.65*qa and d*(c-prev[4])>.05*qa and d*(c-qe)>.05*qa:
        return "Pullback",qe,qa,vol,29
    return None
def entry_fresh(r,price):
    if price<=0:return False
    d=r["d"];entry=r["entry"];qa=r["entry_qa"]
    delta=d*(price-entry)
    return -.15*qa<=delta<=.75*qa and abs(price-entry)/entry<=.005 and d*(r["tp1"]-price)>.6*qa
def candidate(s,f,q,btc,live,cutoff,ctx,quarter,reasons=None,bq=None):
    def reject(reason):
        if reasons is not None:reasons[reason]=reasons.get(reason,0)+1
        return None
    if not f or not btc or not ctx or len(q)<40 or live<=0:return reject("Eksik veri")
    q=q[-40:]
    if q[-1][0]!=quarter-Q or any(y[0]-x[0]!=Q for x,y in zip(q,q[1:])):return reject("Eksik veri")
    A=f["A"];a=f["a"];best=None;failed=[]
    directions=discovery(f,btc)
    if not directions:return reject("Ön tarama: momentum yok")
    for d in directions:
        gate=final_direction(f,btc,ctx,d,q,bq)
        if gate is None:failed.append("Yön / ayrışma teyidi");continue
        mode,market_score=gate
        setup=entry_setup(q,d,A)
        if not setup:failed.append("15dk giriş teyidi");continue
        engine,entry,qa,vol,entry_score=setup
        c=q[-1][4]
        if d*(c-f["e"])>1.5*A or d*(c-f["e"])<-.4*A:failed.append("Geç giriş / EMA uzaklığı");continue
        base=max(1.1*A,d*(entry-(min(b[3] for b in q[-8:])-.15*qa if d>0 else max(b[2] for b in q[-8:])+.15*qa)))
        if not .003<=base/entry<=.045:failed.append("Stop mesafesi");continue
        geometry=stop_geometry(entry,d,A,qa,base,a,q,engine)
        if not geometry:failed.append("Stop / risk-getiri");continue
        sl,tp1,tp2=geometry
        room=d*((f["hi"] if d>0 else f["lo"])-entry)
        if room<abs(tp2-entry):failed.append("Hedef için alan yok");continue
        strength=relative_strength(f,btc,d)
        coin_score=17+4*clamp(d*f["slope"]/A)+4*clamp(d*(c-q[-9][4])/A)
        volume_score=11+4*clamp((vol-.85)/.8)
        risk_score=6+4*clamp((2*base/abs(entry-sl)-MIN_GROSS_RR)/.35)
        score=round(entry_score+market_score+coin_score+volume_score+risk_score)
        if score<(85 if "ayrışma" in mode.lower() else 82):failed.append("Puan yetersiz");continue
        rr=dict(symbol=s,d=d,score=score,entry=entry,sl=sl,tp1=tp1,tp2=tp2,engine=mode+" / "+engine,cutoff=cutoff,price=live,market_regime=ctx["direction"],entry_atr=A,entry_qa=qa)
        if not entry_fresh(rr,live):failed.append("Giriş fiyatı kaçtı");continue
        if best is None or score>best["score"]:best=rr
    if best:return best
    stages=["Yön / ayrışma teyidi","15dk giriş teyidi","Geç giriş / EMA uzaklığı","Stop mesafesi","Stop / risk-getiri","Hedef için alan yok","Puan yetersiz","Giriş fiyatı kaçtı"]
    return reject(max(failed,key=lambda x:stages.index(x)) if failed else "Ön tarama: momentum yok")
def alternative_entry(s,f,q,ctx,quarter,bq,live,reasons=None):
    # B: the independently tested 15m EMA pullback / relative strength model.
    def reject(reason):
        if reasons is not None:
            key="B: "+reason;reasons[key]=reasons.get(key,0)+1
        return None
    if not f or not ctx or len(q)<40 or not bq or len(bq)<40 or live<=0:return reject("Eksik veri")
    q=q[-40:];bq=bq[-40:]
    if any(rows[-1][0]!=quarter-Q or any(y[0]-x[0]!=Q for x,y in zip(rows,rows[1:])) for rows in (q,bq)):return reject("Eksik veri")
    A=f["A"];qa=atr(q)
    if min(A,qa)<=0:return reject("ATR")
    cl=[b[4] for b in q];bc=[b[4] for b in bq]
    c=cl[-1];e9=ema(cl,9);e21=ema(cl,21);last=q[-1];prev=q[-2]
    d=1 if e9>e21 else -1
    if d*(c-cl[-9])<.2*qa or d*(c-e9)<0 or d*(c-e9)>1.25*qa or d*(c-prev[4])<=0 or d*(c-last[1])<=0:return reject("Momentum")
    touch=min(b[3] for b in q[-3:]) if d>0 else max(b[2] for b in q[-3:])
    if abs(touch-ema(cl[:-1],9))>.65*qa:return reject("Pullback")
    def change(x,n):return 100*(x[-1]/x[-1-n]-1)
    bf=1 if ema(bc,9)>ema(bc,21) else -1
    rel2=d*(change(cl,8)-change(bc,8));rel4=d*(change(cl,16)-change(bc,16))
    if bf!=d and (rel2<.4 or rel4<.65):return reject("Ayrışma")
    entry=c;base=1.1*A
    if not .003<=base/entry<=.045:return reject("Risk")
    geometry=stop_geometry(entry,d,A,qa,base,f["a"],q,"EMA Pullback")
    if geometry is None:return reject("Destek / direnç ve risk-getiri")
    sl,tp1,tp2=geometry
    # Ranking only, not a calibrated win probability; no extra score cutoff on B.
    score=round(82+4*clamp(d*(c-cl[-9])/A)+4*clamp((last[5]/max(1e-12,mean([b[5] for b in q[-21:-1]]))-.85)/.8))
    rr=dict(symbol=s,d=d,score=score,entry=entry,sl=sl,tp1=tp1,tp2=tp2,engine="B / EMA Pullback",cutoff=f["a"][-1][0]+H,price=live,market_regime=ctx["direction"],entry_atr=A,entry_qa=qa,model="B")
    if not entry_fresh(rr,live):return reject("Giriş fiyatı kaçtı")
    return rr

def dual_candidate(s,f,q,btc,live,cutoff,ctx,quarter,reasons=None,bq=None):
    # Keep A unchanged. B is a fallback, never a second position in the same coin.
    a=candidate(s,f,q,btc,live,cutoff,ctx,quarter,reasons=reasons,bq=bq)
    if a:
        a["engine"]="A / "+a["engine"];a["model"]="A"
        return a
    return None  # B is quarantined; a failed A gate cannot be bypassed.

def f_setup(sym,f,q,btc,bq,ctx,cut):
    model='F_RELATIVE'
    c=q[-1][4];A=f["A"];qa=atr(q)
    if min(c,A,qa)<=0:return None
    if model=="A_BASE":
        return candidate(sym,f,q,btc,c,cut,ctx,cut,bq=bq)
    cl=[x[4] for x in q];e9=ema(cl,9);e21=ema(cl,21);last=q[-1]
    d=1 if e9>e21 else -1
    if model in ("D_ALIGNED","E_REVERSAL","F_RELATIVE"):
        bc=[x[4] for x in bq];be9=ema(bc,9);be21=ema(bc,21)
        vol=last[5]/max(1e-12,mean([x[5] for x in q[-21:-1]]))
        def pct(x,n):return 100*(x[-1]/x[-1-n]-1)
        body=abs(last[4]-last[1]);span=last[2]-last[3]
        if span<=0 or body/span<.25 or body>1.5*qa or vol<1.1:return None
        if (last[2]-c if d>0 else c-last[3])/span>.4:return None
        if d*(c-e9)<=0 or d*(c-e9)>1.15*qa or d*(c-last[1])<=0:return None
        if model=="D_ALIGNED":
            if ctx["direction"]!=d or f["d"]!=d or d*(be9-be21)<=0 or d*(f["c"]-f["e"])<=0:return None
            z=entry_setup(q,d,A)
            if not z or z[0]!="Pullback":return None
            entry=z[1]
            if d*(c-cl[-9])<.5*qa:return None
        elif model=="E_REVERSAL":
            # A completed failed breakdown/breakout followed by a reclaim, not a blind countertrend.
            if ctx["direction"]==-d or d*(be9-be21)<0:return None
            old=q[-25:-5]
            level=min(x[3] for x in old) if d>0 else max(x[2] for x in old)
            swept=min(x[3] for x in q[-5:-1]) if d>0 else max(x[2] for x in q[-5:-1])
            if d*(swept-level)>-.15*qa or not .05*qa<d*(c-level)<1.0*qa:return None
            if d*(c-cl[-2])<.2*qa:return None
            entry=level
        else:
            if ctx["direction"]==-d or d*(be9-be21)<0:return None
            if d*pct(cl,8)<.35 or d*pct(cl,16)<.6 or d*(pct(cl,8)-pct(bc,8))<.35 or d*(pct(cl,16)-pct(bc,16))<.6:return None
            if f["fast"] not in (d,0) or d*(c-f["e"])>1.3*A:return None
            z=entry_setup(q,d,A)
            if not z:return None
            entry=z[1]
        sl=structural_stop(entry,d,A,qa,f["a"],q)
        if sl is None:return None
        risk=abs(entry-sl)
        if not .006<=risk/entry<=.04 or risk<.75*A:return None
        p1=entry+d*1.5*risk;p2=entry+d*6*risk
        if min(p1,p2)<=0:return None
        room=d*((f["hi"] if d>0 else f["lo"])-entry)
        if model!="F_RELATIVE" and room<1.5*risk:return None
        r=dict(symbol=sym,d=d,entry=entry,sl=sl,tp1=p1,tp2=p2,score=round(60+min(18,vol*6)+min(12,max(0,6*d*(pct(cl,8)-pct(bc,8))))),entry_qa=qa)
        return r if entry_fresh(r,c) else None
    return None

def f_candidate(s,f,q,btc,live,cutoff,ctx,quarter,reasons=None,bq=None):
    if not f or not btc or not ctx or not bq or live<=0:return None
    q=q[-40:];bq=bq[-40:]
    if any(len(z)!=40 or z[-1][0]!=quarter-Q or any(y[0]-x[0]!=Q for x,y in zip(z,z[1:])) for z in (q,bq)):return None
    r=f_setup(s,f,q,btc,bq,ctx,quarter)
    if r and entry_fresh(r,live):
        r.update(engine="F / Relative strength",model="F",market_regime=ctx["direction"],price=live)
        return r
    if reasons is not None:reasons["F: Filtre / giriş reddi"]=reasons.get("F: Filtre / giriş reddi",0)+1
    return None

def f_portfolio(c):
    rows=c.execute("SELECT p.status,p.pnl,p.d,p.entry,m.nom,f.mark,p.hit FROM paper p JOIN f_state f ON f.s=p.s AND f.t=p.t JOIN metadata m ON m.s=p.s AND m.t=p.t").fetchall()
    closed=sum(x[1] for x in rows if x[0] in ("STOP","TP2","TIME"))
    reserved=sum(x[4] for x in rows if x[0] in ("WAIT","OPEN"))
    floating=0.
    for status,pnl,d,e,nom,mark,hit in rows:
        if status=="OPEN":
            floating+=pnl+nom*(.5 if hit else 1)*(d*(mark*(1-d*SLIP)-e*(1+d*SLIP))/e-FEE*(1+mark/e))
    return dict(equity=PAPER_EQUITY+closed+floating,cash=PAPER_EQUITY+closed-reserved,realized_pct=100*closed/PAPER_EQUITY,return_pct=100*(closed+floating)/PAPER_EQUITY,active=sum(x[0] in ("WAIT","OPEN") for x in rows))


VARIANTS=("F1","F2","F3")
ANTI_REV="V16.8-ANTI-WICK"
FIVE=Q//3
def wick_stop(entry,d,sl,A,qa,hourly,quarter,model):
    # Quantile of adverse wick lengths, in price units, from closed bars only.
    def q85(rows):
        vals=sorted(max(0,min(b[1],b[4])-b[3] if d>0 else b[2]-max(b[1],b[4])) for b in rows)
        return vals[math.ceil(.85*len(vals))-1] if vals else 0.
    raw=max(.20*A,.50*qa,q85(quarter[-40:]),.65*q85(hourly[-48:]))
    if model=="F3":raw*=.75
    extra=min(raw,.5*abs(entry-sl))
    return sl-d*extra
def stop_fill(d,o,h,l,close,hard,soft=None):
    # Hard stop takes precedence in ambiguous bars; soft stop exits at close.
    if d*((l if d>0 else h)-hard)<=0:return min(o,hard) if d>0 else max(o,hard)
    if soft is not None and d*(close-soft)<=0:return close
    return None
def variant_fresh(r,price):
    if r["model"]=="F1":return entry_fresh(r,price)
    if price<=0:return False
    d=r["d"];e=r["entry"];qa=r["entry_qa"]
    limit=.9 if r["model"]=="F2" else 1.1
    return -.15*qa<=d*(price-e)<=limit*qa and abs(price-e)/e<=.0075 and d*(r["tp1"]-price)>.6*qa

def recent_retest(q,d,qa,e9,e21):
    # Completed impulse within the last three bars, followed by a controlled retest.
    # No entry on a lone adverse candle, a broken EMA21, or an extended move.
    if len(q)<24 or qa<=0:return False
    c=q[-1][4]
    if not 0<d*(c-e9)<=1.15*qa or d*(c-e21)<=0:return False
    if d*(c-q[-5][4])<.20*qa:return False
    if d*(c-q[-2][4])<-.35*qa:return False
    base=max(1e-12,mean([b[5] for b in q[-24:-3]]))
    impulses=[b for b in q[-3:] if b[2]>b[3] and .10*qa<=d*(b[4]-b[1])<=1.5*qa and d*(b[4]-b[1])/(b[2]-b[3])>=.25 and b[5]>=.95*base]
    if not impulses:return False
    # Require an actual touch of the EMA9 zone without breaking EMA21 by more than noise.
    touch=min(b[3] for b in q[-3:]) if d>0 else max(b[2] for b in q[-3:])
    return abs(touch-e9)<=.85*qa and d*(touch-e21)>=-.40*qa

def variant_candidate(model,s,f,q,btc,live,cutoff,ctx,quarter,reasons=None,bq=None):
    def reject(reason):
        if reasons is not None:
            key=model+": "+reason;reasons[key]=reasons.get(key,0)+1
        return None
    if not f or not btc or not ctx or not bq or live<=0:return reject("Eksik veri")
    q=q[-40:];bq=bq[-40:]
    if any(len(z)!=40 or z[-1][0]!=quarter-Q or any(y[0]-x[0]!=Q for x,y in zip(z,z[1:])) for z in (q,bq)):return reject("Mum eksik")
    if model=="F1":
        r=f_candidate(s,f,q,btc,live,cutoff,ctx,quarter,bq=bq)
        if not r:return reject("Katı filtre")
        r.update(model=model,engine=model+" / Katı",anti_revision=ANTI_REV)
        return r
    cl=[x[4] for x in q];bc=[x[4] for x in bq]
    c=cl[-1];A=f["A"];qa=atr(q)
    if min(c,A,qa)<=0:return reject("ATR")
    e9=ema(cl,9);e21=ema(cl,21);last=q[-1];d=1 if e9>e21 else -1
    def pct(a,n):return 100*(a[-1]/a[-1-n]-1)
    vol=last[5]/max(1e-12,mean([x[5] for x in q[-21:-1]]))
    span=last[2]-last[3];body=d*(c-last[1])
    direct=span>0 and .08*qa<=body<=1.5*qa and body/span>=.18 and (last[2]-c if d>0 else c-last[3])/span<=.5
    retest=recent_retest(q,d,qa,e9,e21)
    if not direct and not retest:return reject("Mum / 3 mum retest teyidi")
    if not 0<d*(c-e9)<=1.25*qa:return reject("Gecikmiş giriş")
    if retest:vol=max(vol,mean([x[5] for x in q[-3:]])/max(1e-12,mean([x[5] for x in q[-23:-3]])))
    if ctx["direction"]==-d or f["fast"] not in (d,0):return reject("Piyasa yönü")
    own8=d*pct(cl,8);own16=d*pct(cl,16)
    rs8=d*(pct(cl,8)-pct(bc,8));rs16=d*(pct(cl,16)-pct(bc,16))
    if model=="F2":
        aligned=ctx["direction"]==d and f["d"]==d
        strength=(min(own8,rs8)>=.2 and min(own16,rs16)>=.35) or (aligned and own8>=.35 and own16>=.60 and rs8>=-.35 and rs16>=-.60)
        if d*(ema(bc,9)-ema(bc,21))<0 or not strength or vol<.9:return reject("Göreceli güç / hacim")
        z=entry_setup(q,d,A)
        if not z and not retest:return reject("Retest / pullback")
        entry=z[1] if z else e9
    else:
        # Earlier recovery of short-term momentum; still require relative strength and volume.
        aligned=ctx["direction"]==d and f["fast"]==d
        strength=(own8>=.12 and rs8>=.18 and own16>=0 and rs16>=.15) or (aligned and own8>=.30 and own16>=.45 and rs8>=-.25 and rs16>=-.45)
        if not strength or vol<( .95 if retest else 1.05):return reject("Erken momentum / hacim")
        if not retest and (d*(c-cl[-2])<.12*qa or d*(c-cl[-5])<.25*qa):return reject("İvme")
        touch=min(x[3] for x in q[-4:]) if d>0 else max(x[2] for x in q[-4:])
        if abs(touch-e9)>.95*qa:return reject("EMA teması")
        entry=e9
    if d*(c-f["e"])>1.5*A:return reject("Saatlik uzaklık")
    sl=structural_stop(entry,d,A,qa,f["a"],q)
    if sl is None:return reject("Yapısal stop")
    soft=sl if model=="F3" else None
    sl=wick_stop(entry,d,sl,A,qa,f["a"],q,model)
    risk=abs(entry-sl)
    if sl<=0 or not .006<=risk/entry<=MAX_STOP_PCT or risk<.75*A:return reject("Stop mesafesi")
    tp1=entry+d*1.5*risk;tp2=entry+d*6*risk
    if min(tp1,tp2)<=0:return reject("Hedef")
    # Transparent separate heuristic scores, not probabilities.
    base=56 if model=="F2" else 50
    score=round(min(100,base+min(16,vol*6)+min(16,max(0,rs8*8))+min(8,max(0,rs16*4))+4*(ctx["direction"]==d)+4*(f["d"]==d)))
    if score<(68 if model=="F2" else 65):return reject("Puan")
    r=dict(symbol=s,d=d,entry=entry,sl=sl,tp1=tp1,tp2=tp2,score=score,entry_qa=qa,model=model,engine=model+(" / Dengeli" if model=="F2" else " / Erken"),market_regime=ctx["direction"],price=live,soft_stop=soft,anti_revision=ANTI_REV,setup="3 mum retest" if retest else "Tek mum teyidi")
    return r if variant_fresh(r,c) and variant_fresh(r,live) else reject("Giriş fiyatı")

def variant_init(c):
    c.execute("""CREATE TABLE IF NOT EXISTS variant_paper(model TEXT,s TEXT,t INTEGER,d INTEGER,entry REAL,sl REAL,tp1 REAL,tp2 REAL,score INTEGER,qa REAL,nom REAL,status TEXT,last INTEGER,hit INTEGER DEFAULT 0,pnl REAL DEFAULT 0,trail REAL,mark REAL,PRIMARY KEY(model,s,t))""")
    c.execute("CREATE UNIQUE INDEX IF NOT EXISTS variant_active ON variant_paper(model,s) WHERE status IN ('WAIT','OPEN')")
    c.execute("CREATE TABLE IF NOT EXISTS variant_policy(model TEXT,s TEXT,t INTEGER,revision TEXT,soft REAL,PRIMARY KEY(model,s,t))")
    c.execute("CREATE TABLE IF NOT EXISTS variant_audit(model TEXT,s TEXT,t INTEGER,d INTEGER,tp1 REAL,tp2 REAL,last INTEGER,deadline INTEGER,one INTEGER DEFAULT 0,two INTEGER DEFAULT 0,done INTEGER DEFAULT 0,PRIMARY KEY(model,s,t))")
    c.execute("""INSERT OR IGNORE INTO variant_audit(model,s,t,d,tp1,tp2,last,deadline)
        SELECT model,s,t,d,tp1,tp2,last,last+? FROM variant_paper WHERE status='STOP' AND hit=0 AND last>=?""",(24*H,v4.now()-72*H))

def variant_port(c,model):
    rows=c.execute("SELECT status,pnl,d,entry,nom,mark,hit FROM variant_paper WHERE model=?",(model,)).fetchall()
    closed=[x for x in rows if x[0] in ("STOP","TP2","TIME")]
    realized=sum(x[1] for x in closed);wins=sum(x[1]>0 for x in closed);losses=sum(x[1]<0 for x in closed)
    active=[x for x in rows if x[0] in ("WAIT","OPEN")];reserved=sum(x[4] for x in active)
    floating=sum(pnl+nom*(.5 if hit else 1)*(d*(mark*(1-d*SLIP)-e*(1+d*SLIP))/e-FEE*(1+mark/e)) for status,pnl,d,e,nom,mark,hit in active if status=="OPEN")
    pos=sum(x[1] for x in closed if x[1]>0);neg=-sum(x[1] for x in closed if x[1]<0)
    return dict(equity=PAPER_EQUITY+realized+floating,cash=PAPER_EQUITY+realized-reserved,net=realized,realized_pct=100*realized/PAPER_EQUITY,return_pct=100*(realized+floating)/PAPER_EQUITY,active=len(active),closed=len(closed),wins=wins,losses=losses,win_rate=100*wins/len(closed) if closed else None,pf=pos/neg if neg else None)

def variant_add(r,t):
    m=r["model"]
    with v4.LOCK,v4.db() as c:
        if c.execute("SELECT 1 FROM variant_paper WHERE model=? AND s=? AND status IN ('WAIT','OPEN')",(m,r["symbol"])).fetchone():return False
        p=variant_port(c,m)
        if p["active"]>=MAX_ACTIVE_F:return False
        hour=(t-Q)//H*H
        if c.execute("SELECT count(*) FROM variant_paper WHERE model=? AND t>=? AND t<?",(m,hour+Q,hour+H+Q)).fetchone()[0]>=MAX_NEW_PER_SCAN:return False
        nom=min(p["cash"],.25*p["equity"],RISK_F*p["equity"]/max(.0001,estimated_loss(r["entry"],r["sl"],1,r["d"])))
        if nom<=0:return False
        cur=c.execute("INSERT OR IGNORE INTO variant_paper(model,s,t,d,entry,sl,tp1,tp2,score,qa,nom,status,last,trail,mark) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",(m,r["symbol"],t,r["d"],r["entry"],r["sl"],r["tp1"],r["tp2"],r["score"],r["entry_qa"],nom,"WAIT",t-Q,r["sl"],r["entry"]))
        if cur.rowcount and r.get("anti_revision"):
            c.execute("INSERT INTO variant_policy VALUES(?,?,?,?,?)",(m,r["symbol"],t,r["anti_revision"],r.get("soft_stop")))
        return bool(cur.rowcount)

def variant_advance(s,rows,fives=()):
    history={x[0]:x for x in rows}
    fine={x[0]:x for x in fives}
    with v4.LOCK,v4.db() as c:
        for m,t,d,e,sl,p1,p2,qa,nom,status,last,hit,pnl,trail,mark in c.execute("SELECT model,t,d,entry,sl,tp1,tp2,qa,nom,status,last,hit,pnl,trail,mark FROM variant_paper WHERE s=? AND status IN ('WAIT','OPEN')",(s,)).fetchall():
            policy=c.execute("SELECT revision,soft FROM variant_policy WHERE model=? AND s=? AND t=?",(m,s,t)).fetchone()
            soft=policy[1] if policy else None
            def gain(px,share):return nom*share*(d*(px*(1-d*SLIP)-e*(1+d*SLIP))/e-FEE*(1+px/e))
            for ts,o,h,l,close,v in rows:
                if ts<=last:continue
                if ts!=last+Q:break
                sub=[fine.get(ts+j*FIVE) for j in range(3)] if soft is not None else [(ts,o,h,l,close,v)]
                if not all(sub):break # no synthetic five-minute closes
                last=ts;entered=False
                if soft is not None:
                    for st,so,sh,low,sc,sv in sub:
                        just_entered=False
                        if status=="WAIT":
                            if st>=t+H:status="EXPIRED";break
                            touched=low<=e<=sh
                            if d*(so-p2)>=0 or (not touched and d*((sh if d>0 else low)-p2)>=0):status="MISSED";break
                            if d*(so-sl)<=0 or (not touched and d*((low if d>0 else sh)-sl)<=0):status="INVALID_SL";break
                            if not touched:continue
                            status="OPEN";entered=True;just_entered=True
                        mark=sc
                        px=stop_fill(d,so,sh,low,sc,trail,None if hit else soft)
                        if px is not None:
                            pnl+=gain(px,.5 if hit else 1);status="STOP";break
                        if not hit and not just_entered and d*((sh if d>0 else low)-p1)>=0:
                            pnl+=gain(p1,.5);hit=1;trail=e
                        if hit and d*((sh if d>0 else low)-p2)>=0:
                            pnl+=gain(p2,.5);status="TP2";break
                    if status not in ("WAIT","OPEN"):break
                    if status=="WAIT":continue
                else:
                    if status=="WAIT":
                        if ts>=t+H:status="EXPIRED";break
                        touched=l<=e<=h
                        if d*(o-p2)>=0 or (not touched and d*((h if d>0 else l)-p2)>=0):status="MISSED";break
                        if d*(o-sl)<=0 or (not touched and d*((l if d>0 else h)-sl)<=0):status="INVALID_SL";break
                        if not touched:continue
                        status="OPEN";entered=True
                    mark=close
                    if l<=trail if d>0 else h>=trail:
                        pnl+=gain(min(o,trail) if d>0 else max(o,trail),.5 if hit else 1);status="STOP";break
                    if not hit and not entered and (h>=p1 if d>0 else l<=p1):
                        pnl+=gain(p1,.5);hit=1;trail=e
                    if hit and (h>=p2 if d>0 else l<=p2):
                        pnl+=gain(p2,.5);status="TP2";break
                if not entered:
                    last8=[history.get(ts-j*Q) for j in range(7,-1,-1)]
                    if not hit and ts>=t+4*Q and all(last8) and d*(close-ema([x[4] for x in last8],5))<-.3*qa and d*(close-e)<0:
                        pnl+=gain(close,1);status="TIME";break
                    if hit:
                        recent=[history.get(ts-j*Q) for j in range(1,5)]
                        if all(recent):
                            swing=min(x[3] for x in recent) if d>0 else max(x[2] for x in recent)
                            proposed=swing-d*.2*abs(e-sl)
                            if d*(close-proposed)>0 and d*(proposed-trail)>0:trail=proposed
                if ts>=t+72*H:pnl+=gain(close,.5 if hit else 1);status="TIME";break
            c.execute("UPDATE variant_paper SET status=?,last=?,hit=?,pnl=?,trail=?,mark=? WHERE model=? AND s=? AND t=?",(status,last,hit,pnl,trail,mark,m,s,t))
            if status=="STOP" and not hit:
                c.execute("INSERT OR IGNORE INTO variant_audit(model,s,t,d,tp1,tp2,last,deadline) VALUES(?,?,?,?,?,?,?,?)",(m,s,t,d,p1,p2,last,last+24*H))
        for m,t,d,p1,p2,last,deadline,one,two in c.execute("SELECT model,t,d,tp1,tp2,last,deadline,one,two FROM variant_audit WHERE s=? AND done=0",(s,)).fetchall():
            for ts,o,h,l,close,v in rows:
                if ts<=last:continue
                if ts!=last+Q or ts>deadline:break
                last=ts;best=h if d>0 else l
                one=int(one or d*(best-p1)>=0);two=int(two or d*(best-p2)>=0)
            c.execute("UPDATE variant_audit SET last=?,one=?,two=?,done=? WHERE model=? AND s=? AND t=?",(last,one,two,int(last>=deadline),m,s,t))

def variant_fixed(c):
    def convert(x):
        m,s,t,d,e,sl,p1,p2,score,nom,status,hit,pnl,trail=x
        price=v4.PRICES.get(s)
        policy=c.execute("SELECT revision,soft FROM variant_policy WHERE model=? AND s=? AND t=?",(m,s,t)).fetchone()
        return dict(soft_stop=policy[1] if policy else None,id=m+":"+s+":"+str(t),symbol=s,side="LONG" if d>0 else "SHORT",eligible_at=t,entry=e,sl=sl,effective_sl=trail,tp1=p1,tp2=p2,score=score,nominal=nom,status=status,hit=bool(hit),pnl=pnl,price=price,distance_pct=abs(price-e)/e*100 if price else None,risk_usdt=estimated_loss(e,sl,nom,d),risk_pct=100*abs(e-sl)/e,engine=m,model=m,revision=policy[0] if policy else REVISION,legacy=False)
    cols="model,s,t,d,entry,sl,tp1,tp2,score,nom,status,hit,pnl,trail"
    out={"active":[],"recent":[]}
    for m in VARIANTS:
        out["active"] += [convert(x) for x in c.execute("SELECT "+cols+" FROM variant_paper WHERE model=? AND status IN ('WAIT','OPEN') ORDER BY score DESC,t",(m,))]
        out["recent"] += [convert(x) for x in c.execute("SELECT "+cols+" FROM variant_paper WHERE model=? AND status NOT IN ('WAIT','OPEN') ORDER BY last DESC,t DESC LIMIT 8",(m,))]
    return out

def init():
    v4.init()
    with v4.db() as c:
        c.execute("CREATE TABLE IF NOT EXISTS metadata(s TEXT,t INTEGER,engine TEXT,regime TEXT,nom REAL,PRIMARY KEY(s,t))")
        c.execute("CREATE TABLE IF NOT EXISTS revisions(s TEXT,t INTEGER,revision TEXT NOT NULL,PRIMARY KEY(s,t))")
        c.execute("CREATE TABLE IF NOT EXISTS f_state(s TEXT,t INTEGER,qa REAL,trail REAL,mark REAL,PRIMARY KEY(s,t))")
        variant_init(c)
        c.execute("CREATE TABLE IF NOT EXISTS audit(s TEXT,t INTEGER,d INTEGER,tp1 REAL,tp2 REAL,last INTEGER,deadline INTEGER,one INTEGER DEFAULT 0,two INTEGER DEFAULT 0,done INTEGER DEFAULT 0,PRIMARY KEY(s,t))")
def estimated_loss(entry,sl,nom,d=None):
    if d is None:d=1 if sl<entry else -1
    loss=-d*(sl*(1-d*SLIP)-entry*(1+d*SLIP))/entry+FEE*(1+sl/entry)
    return max(0,nom*loss)
def nominal(entry,sl,d=None):
    # Paper position notional is constant; structural stop determines cash risk.
    return CAP
def add(r,eligible):
    with v4.LOCK,v4.db() as c:
        if c.execute("SELECT 1 FROM paper WHERE s=? AND status IN ('WAIT','OPEN')",(r["symbol"],)).fetchone():return False
        nom=nominal(r["entry"],r["sl"])
        if r.get("model")=="F":
            port=f_portfolio(c)
            if port["active"]>=MAX_ACTIVE_F:return False
            hour=(eligible-Q)//H*H
            if c.execute("SELECT count(*) FROM f_state WHERE t>=? AND t<?",(hour+Q,hour+H+Q)).fetchone()[0]>=MAX_NEW_PER_SCAN:return False
            unit=estimated_loss(r["entry"],r["sl"],1,r["d"])
            nom=min(port["cash"],.25*port["equity"],RISK_F*port["equity"]/max(.0001,unit))
            if nom<=0:return False
        cur=c.execute("INSERT OR IGNORE INTO paper(s,t,d,entry,sl,tp1,tp2,score,status,last) VALUES(?,?,?,?,?,?,?,?,?,?)",(r["symbol"],eligible,r["d"],r["entry"],r["sl"],r["tp1"],r["tp2"],r["score"],"WAIT",eligible-Q))
        if cur.rowcount:
            c.execute("INSERT INTO revisions VALUES(?,?,?)",(r["symbol"],eligible,REVISION))
            c.execute("INSERT INTO metadata VALUES(?,?,?,?,?)",(r["symbol"],eligible,r["engine"],{1:"UP",-1:"DOWN",0:"NEUTRAL"}[r.get("market_regime",r["d"])],nom))
            if r.get("model")=="F":c.execute("INSERT INTO f_state VALUES(?,?,?,?,?)",(r["symbol"],eligible,r["entry_qa"],r["sl"],r["entry"]))
        return bool(cur.rowcount)
def fetchbars(s,interval,limit,cutoff,start=None):
    args=dict(symbol=s,interval=interval,limit=limit,endTime=cutoff-1)
    if start is not None:args["startTime"]=start
    raw=v4.get("/fapi/v1/klines?"+urlencode(args))
    return [(int(b[0]),float(b[1]),float(b[2]),float(b[3]),float(b[4]),float(b[7])) for b in raw if int(b[6])<cutoff]
def advance(s,rows):
    with v4.LOCK,v4.db() as c:
        for t,d,e,sl,tp1,tp2,status,last,hit,pnl in c.execute("SELECT t,d,entry,sl,tp1,tp2,status,last,hit,pnl FROM paper WHERE s=? AND status IN ('WAIT','OPEN')",(s,)).fetchall():
            saved=c.execute("SELECT nom FROM metadata WHERE s=? AND t=?",(s,t)).fetchone()
            nom=saved[0] if saved else min(CAP,LEGACY_RISK*e/abs(e-sl))
            rev=c.execute("SELECT revision FROM revisions WHERE s=? AND t=?",(s,t)).fetchone()
            wait_limit=H if rev and rev[0] in ("V5.3-ENTRY-LAB","V5.3.1-REVERSAL-LAB","V5.3.2-DISCOVERY-LAB","V16.5-BALANCED-LAB","V16.5-DUAL-ENTRY-LAB","V16.5-STRUCTURE-RISK-LAB","V16.6-VALIDATION-LAB",REVISION) else 6*H
            def gain(px,share):return nom*share*(d*(px*(1-d*SLIP)-e*(1+d*SLIP))/e-FEE*(1+px/e))
            fst=c.execute("SELECT qa,trail,mark FROM f_state WHERE s=? AND t=?",(s,t)).fetchone()
            qa,trail,mark=fst if fst else (0,sl,e)
            history={row[0]:row for row in rows}
            for ts,o,h,l,close,vol in rows:
                if ts<=last:continue
                if ts!=last+Q:break
                last=ts;entered=False
                if status=="WAIT":
                    if ts>=t+wait_limit:status="EXPIRED";break
                    touched=l<=e<=h
                    if d*(o-tp2)>=0 or (not touched and d*((h if d>0 else l)-tp2)>=0):status="MISSED";break
                    if d*(o-sl)<=0 or (not touched and d*((l if d>0 else h)-sl)<=0):status="INVALID_SL";break
                    if not touched:continue
                    status="OPEN";entered=True
                mark=close
                effective=trail if fst else (e if hit else sl)
                if l<=effective if d>0 else h>=effective:
                    pnl+=gain(min(o,effective) if d>0 else max(o,effective),.5 if hit else 1);status="STOP"
                    if not hit:c.execute("INSERT OR IGNORE INTO audit(s,t,d,tp1,tp2,last,deadline) VALUES(?,?,?,?,?,?,?)",(s,t,d,tp1,tp2,ts,t+72*H))
                    break
                if not hit and not entered and (h>=tp1 if d>0 else l<=tp1):
                    pnl+=gain(tp1,.5);hit=1
                    if fst:trail=e
                if hit and (h>=tp2 if d>0 else l<=tp2):
                    pnl+=gain(tp2,.5);status="TP2";break
                if fst and not entered:
                    if not hit and ts>=t+4*Q:
                        last8=[history.get(ts-j*Q) for j in range(7,-1,-1)]
                        if all(last8) and d*(close-ema([x[4] for x in last8],5))<-.3*qa and d*(close-e)<0:
                            pnl+=gain(close,1);status="TIME";break
                    if hit:
                        recent=[history.get(ts-j*Q) for j in range(1,5)]
                        if all(recent):
                            swing=min(x[3] for x in recent) if d>0 else max(x[2] for x in recent)
                            proposed=swing-d*.2*abs(e-sl)
                            if d*(close-proposed)>0 and d*(proposed-trail)>0:trail=proposed
                if ts>=t+72*H:
                    pnl+=gain(close,.5 if hit else 1);status="TIME";break
            c.execute("UPDATE paper SET status=?,last=?,hit=?,pnl=? WHERE s=? AND t=?",(status,last,hit,pnl,s,t))
            if fst:c.execute("UPDATE f_state SET trail=?,mark=? WHERE s=? AND t=?",(trail,mark,s,t))
        for t,d,tp1,tp2,last,deadline,one,two,done in c.execute("SELECT t,d,tp1,tp2,last,deadline,one,two,done FROM audit WHERE s=? AND done=0",(s,)).fetchall():
            for ts,o,h,l,close,vol in rows:
                if ts<=last:continue
                if ts!=last+Q:break
                if ts>deadline:done=1;break
                last=ts;best=h if d>0 else l
                one=int(one or d*(best-tp1)>=0);two=int(two or d*(best-tp2)>=0)
                if ts>=deadline:done=1;break
            c.execute("UPDATE audit SET last=?,one=?,two=?,done=? WHERE s=? AND t=?",(last,one,two,done,s,t))
def performance():
    out=ORIGINAL_PERF()
    with v4.db() as c:
        n,one,two=c.execute("SELECT count(*),coalesce(sum(one),0),coalesce(sum(two),0) FROM audit WHERE done=1").fetchone()
        pending=c.execute("SELECT count(*) FROM audit WHERE done=0").fetchone()[0]
        out["stop_audit"]=dict(complete=n,tp1=one,tp2=two,pending=pending)
        out["revisions"]={}
        for revision,n,net,wins,stops in c.execute("SELECT coalesce(r.revision,'V5.2 eski'),count(*),sum(p.pnl),sum(p.pnl>0),sum(p.status='STOP' AND p.hit=0) FROM paper p LEFT JOIN revisions r ON r.s=p.s AND r.t=p.t WHERE p.status IN ('STOP','TP2','TIME') GROUP BY coalesce(r.revision,'V5.2 eski')"):
            out["revisions"][revision]=dict(n=n,net=round(net,2),wins=wins,stops=stops)
        out["engines"]={}
        for engine,n,net,wins in c.execute("SELECT m.engine,count(*),sum(p.pnl),sum(p.pnl>0) FROM paper p JOIN metadata m ON m.s=p.s AND m.t=p.t WHERE p.status IN ('STOP','TP2','TIME') GROUP BY m.engine"):
            out["engines"][engine]=dict(n=n,net=round(net,2),wins=wins)
    out.update(nominal=CAP,target_risk=None,risk_mode="STRUCTURE",max_stop_pct=MAX_STOP_PCT,regime=dict(REGIME))
    return out
def fixed():
    out=ORIGINAL_FIXED()
    with v4.db() as c:
        for r in out["active"]+out["recent"]:
            a=c.execute("SELECT engine,nom FROM metadata WHERE s=? AND t=?",(r["symbol"],r["eligible_at"])).fetchone()
            if a:r.update(engine=a[0],nominal=a[1],effective_sl=r["entry"] if r["hit"] else r["sl"],risk_usdt=round(estimated_loss(r["entry"],r["sl"],a[1]),2),risk_pct=round(100*abs(r["entry"]-r["sl"])/r["entry"],2))
            rev=c.execute("SELECT revision FROM revisions WHERE s=? AND t=?",(r["symbol"],r["eligible_at"])).fetchone()
            fst=c.execute("SELECT trail FROM f_state WHERE s=? AND t=?",(r["symbol"],r["eligible_at"])).fetchone()
            if fst:r["effective_sl"]=fst[0]
            r["revision"]=rev[0] if rev else "V5.2 eski"
            r["legacy"]=True
        vf=variant_fixed(c)
        out["active"]+=vf["active"];out["recent"]+=vf["recent"]
    return out
def scan_universe(universe,tick):
    volumes={x["symbol"]:float(x["quoteVolume"]) for x in tick if x["symbol"] in universe}
    return sorted(universe,key=lambda s:(-volumes.get(s,0),s))

def groups(symbols):
    return [symbols[i::8] for i in range(8)]

def remember_btc(tick):
    for x in tick:
        if x.get("symbol")!="BTCUSDT":continue
        try:
            price=float(x["lastPrice"]);change=float(x["priceChangePercent"])
            stamp=int(x.get("closeTime",0))
            if price>0 and math.isfinite(price) and math.isfinite(change):
                with v4.LOCK:
                    BTC_SNAPSHOT.update(price=price,change=change,asof=stamp,observed=v4.now(),source="REST")
        except (ValueError,TypeError,KeyError):pass
        break

def dashboard():
    with v4.LOCK:btc=dict(BTC_SNAPSHOT)
    with market.TICK_LOCK:
        item=market.TICKS.get("BTCUSDT")
        if item and 0<=time.time()-item[0]<10:
            try:
                p=float(item[1]["lastPrice"]);change=float(item[1]["priceChangePercent"])
                if p>0 and math.isfinite(p) and math.isfinite(change):
                    btc=dict(price=p,change=change,asof=int(item[0]*1000),source="WebSocket")
            except (ValueError,TypeError,KeyError):pass
    def summary(row):
        n,w,l,net=row
        return dict(closed=n,wins=w,losses=l,net=round(net,2),win_rate=round(100*w/n,2) if n else None)
    with v4.db() as c:
        sql="SELECT count(*),coalesce(sum(p.pnl>0),0),coalesce(sum(p.pnl<0),0),coalesce(sum(p.pnl),0) FROM paper p LEFT JOIN revisions r ON r.s=p.s AND r.t=p.t WHERE p.status IN ('STOP','TP2','TIME')"
        alltime=summary(c.execute(sql).fetchone())
        current=summary(c.execute(sql+" AND r.revision=?",(REVISION,)).fetchone())
        current.update(f_portfolio(c))
        variants={m:variant_port(c,m) for m in VARIANTS}
        for m,p in variants.items():
            n,complete,one,two,pone,ptwo=c.execute("SELECT count(*),coalesce(sum(done),0),coalesce(sum(one*done),0),coalesce(sum(two*done),0),coalesce(sum(one),0),coalesce(sum(two),0) FROM variant_audit WHERE model=?",(m,)).fetchone()
            p["stop_audit"]=dict(total=n,complete=complete,tp1=one,tp2=two,observed_tp1=pone,observed_tp2=ptwo,tp1_pct=100*one/complete if complete else None)
            p["anti_closed"]=c.execute("SELECT count(*) FROM variant_paper v JOIN variant_policy p USING(model,s,t) WHERE v.model=? AND v.status IN ('STOP','TP2','TIME')",(m,)).fetchone()[0]
        current=dict(closed=sum(v["closed"] for v in variants.values()),wins=sum(v["wins"] for v in variants.values()),losses=sum(v["losses"] for v in variants.values()),active=sum(v["active"] for v in variants.values()),return_pct=mean([v["return_pct"] for v in variants.values()]),realized_pct=mean([v["realized_pct"] for v in variants.values()]))
        current["win_rate"]=100*current["wins"]/current["closed"] if current["closed"] else None
    return dict(btc=btc,market=dict(REGIME),alltime=alltime,current=current,variants=variants,asof=v4.now())

def collector():
    universe=set();last_hour=None;universe_hour=None
    while True:
        with v4.SCAN_LOCK:
            manual=v4.SCAN_REQUESTED;v4.SCAN_REQUESTED=False;v4.SCAN_EVENT.clear()
        try:
            now=v4.now();cutoff=now//H*H;qc=now//Q*Q
            scan=manual or last_hour!=cutoff
            if scan:
                with v4.SCAN_LOCK:v4.SCAN_STATUS.update(status="running",message="F · Piyasa verileri hazırlanıyor",new=0)
                print(f"{REVISION} SCAN START manual={manual} cutoff={cutoff}",flush=True)
            if not universe or universe_hour!=cutoff:
                ex=v4.get("/fapi/v1/exchangeInfo")
                universe={x["symbol"] for x in ex["symbols"] if x["status"]=="TRADING" and x["quoteAsset"]=="USDT" and x["contractType"]=="PERPETUAL" and x.get("underlyingType")=="COIN"}
                universe_hour=cutoff
            tick=[x for x in v4.get("/fapi/v1/ticker/24hr") if x["symbol"] in universe]
            remember_btc(tick)
            prices={x["symbol"]:float(x["lastPrice"]) for x in tick}
            with v4.LOCK:
                v4.PRICES.clear();v4.PRICES.update(prices)
            if scan:
                with v4.SCAN_LOCK:v4.SCAN_STATUS.update(status="running",message="V16.8.1 Anti-Wick adayları taranıyor…",new=0)
                def load(s):
                    a=v4.history(s)
                    if len(a)<205 or a[-1][0]!=cutoff-H or any(y[0]-x[0]!=H for x,y in zip(a,a[1:])):
                        a=fetchbars(s,"1h",240,cutoff);v4.store(s,a);time.sleep(.2)
                    return features(a,cutoff)
                btc=load("BTCUSDT")
                symbols=scan_universe(universe,tick)
                candidates=[];covered=0;attempted=0;missing=0;detail=0;reasons={};started=time.monotonic()
                def count(reason,n=1):reasons[reason]=reasons.get(reason,0)+n
                v4.STATE.update(phase="scanning",universe=len(universe),covered=0,selected=len(symbols),attempted=0,missing=0,detail=0,rejections={},scan_seconds=0,hourly_done=0,market=dict(REGIME))
                if not btc:raise RuntimeError("BTC geçmişi eksik; sinyal üretilmedi")
                fs={}
                for i,s in enumerate(symbols,1):
                    if v4.now()//H*H!=cutoff:raise RuntimeError("Saat değişti; yeni kapanışta yeniden taranacak")
                    fs[s]=btc if s=="BTCUSDT" else load(s)
                    v4.STATE.update(hourly_done=i,scan_seconds=round(time.monotonic()-started,1))
                    if i==1 or i%10==0 or i==len(symbols):
                        with v4.SCAN_LOCK:v4.SCAN_STATUS.update(message=f"1/2 · Saatlik piyasa yönü {i}/{len(symbols)}")
                    if i%100==0:print(f"{REVISION} hourly {i}/{len(symbols)}",flush=True)
                ctx=market_context(btc,[f for s,f in fs.items() if s!="BTCUSDT"],max(1,len(symbols)-1))
                if ctx is None:raise RuntimeError("Piyasa genişliği için veri yetersiz; sinyal yok")
                md=ctx["direction"]
                label=("Tepki yükselişi" if md>0 else "Tepki düşüşü") if ctx["transition"] else ("Yükseliş" if md>0 else "Düşüş" if md<0 else "Yatay / karışık")
                REGIME.update(kind="up" if md>0 else "down" if md<0 else "neutral",label=label+f" · Hızlı LONG %{ctx['fast_up']*100:.0f} / SHORT %{ctx['fast_down']*100:.0f}",cutoff=cutoff,asof=v4.now(),headline=label,fast_up=ctx["fast_up"],fast_down=ctx["fast_down"])
                v4.STATE.update(market=dict(REGIME))
                btc_quarters={}
                def btc_q(quarter):
                    if quarter not in btc_quarters:btc_quarters[quarter]=fetchbars("BTCUSDT","15m",40,quarter)
                    rows=btc_quarters[quarter]
                    if len(rows)!=40 or rows[-1][0]!=quarter-Q or any(y[0]-x[0]!=Q for x,y in zip(rows,rows[1:])):raise RuntimeError("BTC 15dk veri eksik; sinyal yok")
                    return rows
                for g,group in enumerate(groups(symbols),1):
                    for s in group:
                        if v4.now()//H*H!=cutoff:raise RuntimeError("Saat değişti; yeni kapanışta yeniden taranacak")
                        f=fs[s]
                        if not f or s not in prices:
                            missing+=1;count("Eksik saatlik veri")
                        else:
                            quarter=v4.now()//Q*Q
                            q=fetchbars(s,"15m",40,quarter);time.sleep(.15)
                            if len(q)<40 or q[-1][0]!=quarter-Q or any(y[0]-x[0]!=Q for x,y in zip(q,q[1:])):
                                missing+=1;count("Eksik 15dk veri")
                            else:
                                covered+=1;detail+=1
                                for m in VARIANTS:
                                    r=variant_candidate(m,s,f,q,btc,q[-1][4],cutoff,ctx,quarter,reasons,bq=btc_q(quarter))
                                    if r:candidates.append(r)
                        attempted+=1
                        v4.STATE.update(covered=covered,attempted=attempted,missing=missing,detail=detail,rejections=dict(reasons),scan_seconds=round(time.monotonic()-started,1))
                        with v4.SCAN_LOCK:v4.SCAN_STATUS.update(message=f"2/2 · Grup {g}/8 · {attempted}/{len(symbols)} incelendi · {missing} eksik veri")
                        if attempted%100==0:print(f"{REVISION} detail {attempted}/{len(symbols)}",flush=True)
                fresh_prices={x["symbol"]:float(x["lastPrice"]) for x in v4.get("/fapi/v1/ticker/24hr") if x["symbol"] in universe}
                with v4.LOCK:
                    v4.PRICES.clear();v4.PRICES.update(fresh_prices)
                # Re-evaluate the newest closed candle before discarding a candidate as stale.
                checked=[]
                quarter=v4.now()//Q*Q
                for m in VARIANTS:
                    for old in sorted((r for r in candidates if r["model"]==m),key=lambda r:-r["score"])[:15]:
                        sym=old["symbol"]
                        q=fetchbars(sym,"15m",40,quarter)
                        r=variant_candidate(m,sym,fs[sym],q,btc,fresh_prices.get(sym,0),cutoff,ctx,quarter,reasons,bq=btc_q(quarter))
                        if r:checked.append(r)
                final_prices={x["symbol"]:float(x["lastPrice"]) for x in v4.get("/fapi/v1/ticker/24hr") if x["symbol"] in universe}
                candidates=[r for r in checked if variant_fresh(r,final_prices.get(r["symbol"],0))]
                if len(checked)>len(candidates):count("Son fiyat teyidi",len(checked)-len(candidates))
                if covered<.75*len(symbols):count("Eksik kapsam");candidates=[]
                if v4.now()//Q*Q!=quarter:
                    if candidates:count("Mum değişti",len(candidates))
                    candidates=[]
                if v4.now()//H*H!=cutoff:raise RuntimeError("Saat değişti; tekrar taranacak")
                # No retroactive fills: earliest first complete quarter after scan.
                eligible=(v4.now()//Q+1)*Q
                new=0;models={m:0 for m in VARIANTS}
                for m in VARIANTS:
                    for r in sorted((x for x in candidates if x["model"]==m),key=lambda r:(-r["score"],r["symbol"]))[:MAX_NEW_PER_SCAN]:
                        if variant_add(r,eligible):new+=1;models[m]+=1
                        else:count(m+" Aktif / kota")
                last_hour=cutoff
                with v4.SCAN_LOCK:v4.SCAN_STATUS.update(status="done",message=f"{new} yeni sabit sanal sinyal (F1: {models['F1']} / F2: {models['F2']} / F3: {models['F3']}) · {covered}/{len(symbols)} değerlendirildi · {missing} eksik veri · {REGIME['label']}",last_scan=v4.now(),new=new)
                v4.STATE.update(covered=covered,selected=len(symbols),attempted=attempted,missing=missing,detail=detail,rejections=dict(reasons),scan_seconds=round(time.monotonic()-started,1))
                print(f"{ANTI_REV} entry-v2 scan {attempted}/{len(symbols)} detail={detail} missing={missing} new={new} models={models} seconds={time.monotonic()-started:.1f} reasons={reasons}",flush=True)
            # Backlog cannot block the scan: service current F positions first, then bounded legacy batches.
            qc=v4.now()//Q*Q
            with v4.db() as c:
                live_track=c.execute("SELECT p.s,min(p.last) FROM paper p JOIN f_state f ON f.s=p.s AND f.t=p.t WHERE p.status IN ('WAIT','OPEN') AND p.last+?<? GROUP BY p.s ORDER BY min(p.last)",(Q,qc)).fetchall()
                legacy=c.execute("SELECT p.s,min(p.last) FROM paper p LEFT JOIN f_state f ON f.s=p.s AND f.t=p.t WHERE f.s IS NULL AND p.status IN ('WAIT','OPEN') AND p.last+?<? GROUP BY p.s ORDER BY min(p.last) LIMIT 8",(Q,qc)).fetchall()
                audit_track=c.execute("SELECT s,min(last) FROM audit WHERE done=0 AND last+?<? GROUP BY s ORDER BY min(last) LIMIT 4",(Q,qc)).fetchall()
                variant_track=c.execute("SELECT s,min(last) FROM variant_paper WHERE status IN ('WAIT','OPEN') AND last+?<? GROUP BY s ORDER BY min(last)",(Q,qc)).fetchall()
                anti_track=c.execute("SELECT s,min(last) FROM variant_audit WHERE done=0 AND last+?<? GROUP BY s ORDER BY min(last) LIMIT 8",(Q,qc)).fetchall()
                fine_track=dict(c.execute("SELECT v.s,min(v.last) FROM variant_paper v JOIN variant_policy p USING(model,s,t) WHERE p.soft IS NOT NULL AND v.status IN ('WAIT','OPEN') GROUP BY v.s").fetchall())
            track={}
            for sym,last in variant_track+live_track+legacy+audit_track+anti_track:track[sym]=min(track.get(sym,last),last)
            for sym,last in track.items():
                if v4.SCAN_EVENT.is_set():break
                if sym not in universe:continue
                try:
                    rows=fetchbars(sym,"15m",min(1500,(qc-last)//Q+7),qc,last-7*Q)
                    fine=[]
                    if sym in fine_track and fine_track[sym]+Q<qc:
                        start=fine_track[sym]+Q;end=min(qc,start+500*Q)
                        fine=fetchbars(sym,"5m",(end-start)//FIVE,end,start)
                    variant_advance(sym,rows,fine);advance(sym,rows)
                except Exception as exc:
                    print(f"{REVISION} tracking {sym}: {exc}",flush=True)
                    if v4.COOLDOWN>time.time():break
            with v4.db() as c:c.execute("DELETE FROM bars WHERE t<?",(cutoff-260*H,))
            v4.STATE.update(phase="ready",universe=len(universe),updated=v4.now(),error="",market=dict(REGIME),ws=0)
        except Exception as e:
            v4.STATE.update(phase="degraded",error=str(e))
            with v4.SCAN_LOCK:v4.SCAN_STATUS.update(status="error",message=str(e))
            print(f"{REVISION} collector:",e,flush=True)
        v4.SCAN_EVENT.wait(15)
ORIGINAL_PERF=v4.performance
ORIGINAL_FIXED=v4.fixed_signals
v4.performance=performance
v4.fixed_signals=fixed
v4.PAGE=v4.PAGE.replace("Guardian V4","Guardian V5.3.2 DISCOVERY LAB").replace("sonraki tam saatlik mumdan","sonraki tam 15 dakikalık mumdan").replace(" • Sabit sinyaller"," • ATR + piyasa yapısı stopu · destek / direnç stopu · değişken risk • Sabit sinyaller").replace("['SL',f(a.sl)]","['SL (etkin)',f(a.effective_sl??a.sl)],['Motor',a.engine||'—'],['Nominal',f(a.nominal)],['İlk SL riski',a.risk_usdt==null?'—':a.risk_usdt.toFixed(2)+' USDT'],['SL mesafesi',a.risk_pct==null?'—':a.risk_pct.toFixed(2)+'%']").replace("+' · WS '+d.ws","+' · '+(d.market.label||'Piyasa bekleniyor')").replace("Giriş, yön, puan, TP ve SL değişmez.","Giriş, yön, puan ve TP değişmez; TP1 sonrası etkin SL girişe taşınır.")
v4.PAGE=v4.PAGE.replace(" · Detay '+d.covered+'/'+(d.selected||0)", " · İncelenen '+(d.attempted||0)+'/'+(d.selected||0)+' · Geçerli '+d.covered+' · Eksik '+(d.missing||0)+' · 15dk '+(d.detail||0)")
v4.PAGE=v4.PAGE.replace("a.symbol+' · '+a.side","a.symbol+' · '+a.side+(a.legacy?' · ESKİ SÜRÜM':' · V5.3.2')").replace("render('active',d.fixed.active,fresh)","render('active',d.fixed.active.slice().sort((a,b)=>Number(a.legacy)-Number(b.legacy)||b.score-a.score),fresh)")
v4.PAGE=v4.PAGE.replace("render('active',d.fixed.active.slice()","el('scanmsg').textContent+=' · Süre '+(d.scan_seconds||0)+' sn'+(d.rejections?' · Eleme nedenleri: '+Object.entries(d.rejections).filter(([k,v])=>v>0).map(([k,v])=>k+' '+v).join(' | '):'');render('active',d.fixed.active.slice()")
v4.PERF_PAGE=v4.PERF_PAGE.replace("Guardian Performans","Guardian V5.3.2 DISCOVERY LAB Performans").replace("250 USDT nominal","250 USDT yeni sanal işlem nominali · destek / direnç stopu · değişken risk").replace("let l=el('ledger');","append(g,'p','Stop sonrası TP1 / TP2: '+perf.stop_audit.tp1+' / '+perf.stop_audit.tp2+' | tamamlanan '+perf.stop_audit.complete+' | izlenen '+perf.stop_audit.pending);for(let [k,v] of Object.entries(perf.engines))append(g,'p',k+' | '+v.n+' işlem | '+v.wins+' kârlı | '+money(v.net));for(let [k,v] of Object.entries(perf.revisions))append(g,'p',k+' | '+v.n+' kapanan | '+v.wins+' kârlı | '+v.stops+' TP1 öncesi stop | '+money(v.net));let l=el('ledger');")
# Branding only: strategy and revision history stay unchanged.
v4.PAGE=v4.PAGE.replace("ÇETO Guardian V5.3.2 DISCOVERY LAB","TolgFutures V16.5").replace(" · V5.3.2'"," · V16.5'").replace("</style>",".dashboard{padding:14px;margin:12px 0;background:#172434;border:1px solid #32465b}.market-hero{padding:15px;border-radius:10px;background:#253449;border-left:5px solid #e9b65a;margin-bottom:12px}.market-hero.up{background:#133b31;border-color:#73e2ba}.market-hero.down{background:#40252e;border-color:#ff8989}.market-hero.stale{background:#253449;border-color:#95a5ba}.market-name{display:block;font-size:25px;line-height:1.15;font-weight:850;margin:5px 0}.market-hero.up .market-name{color:#73e2ba}.market-hero.down .market-name{color:#ff8989}.market-hero.neutral .market-name{color:#f2ca80}.dash-grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:9px}.dash-tile{background:#101722;padding:12px;border-radius:9px;min-width:0}.dash-tile b{display:block;font-size:23px;font-variant-numeric:tabular-nums;overflow-wrap:anywhere;margin:4px 0}.dash-tile.wide{grid-column:1/-1}.dash-sub{font-size:12px;color:#abb8cd;line-height:1.45}.dash-positive{color:#73e2ba}.dash-negative{color:#ff8989}.dash-neutral{color:#e5edf7}.breadth{height:7px;background:#46566a;border-radius:7px;display:flex;overflow:hidden;margin-top:8px}.breadth span{display:block;height:100%}.breadth .up{background:#73e2ba}.breadth .down{background:#ff8989}.dash-foot{margin-top:10px;display:flex;justify-content:space-between;gap:8px;flex-wrap:wrap;font-size:13px}</style>",1).replace('<section><button id="scan">',"<section class=\"dashboard\"><div id=\"marketHero\" class=\"market-hero stale\"><small>GENEL PİYASA YÖNÜ</small><b class=\"market-name\" id=\"marketName\">Veri bekleniyor…</b><small id=\"marketBreadth\">BTC + altcoin katılımı</small><div class=\"breadth\"><span id=\"breadthUp\" class=\"up\"></span><span id=\"breadthDown\" class=\"down\"></span></div><div class=\"dash-sub\" id=\"marketTime\"></div></div><div class=\"dash-grid\"><div class=\"dash-tile wide\"><small>BTC / USDT · Binance Futures</small><b id=\"btcPrice\">—</b><span id=\"btcChange\">—</span><div class=\"dash-sub\" id=\"btcTime\">Fiyat bekleniyor</div></div><div class=\"dash-tile\"><small>Geçmiş başarı · Tümü</small><b id=\"allWin\">—</b><div class=\"dash-sub\" id=\"allCount\">Kapanan sanal işlemler</div></div><div class=\"dash-tile\"><small>Geçmiş net kâr · Tümü</small><b id=\"allNet\">—</b><div class=\"dash-sub\">Komisyon / kayma dahil</div></div><div class=\"dash-tile wide\"><small>Aktif algoritma · Ayrı performans</small><b id=\"currentWin\">—</b><div class=\"dash-sub\" id=\"currentCount\">Yeni sürüm sonuçları</div></div></div><div class=\"dash-foot\"><span id=\"dashStatus\">Bağlanıyor…</span><a href=\"/performance\">Detaylı performans →</a></div></section><section><button id=\"scan\">",1).replace("</script>","</script><script>let dashBusy=false;const dashMoney=n=>(n>0?'+':'')+Number(n).toLocaleString('tr-TR',{minimumFractionDigits:2,maximumFractionDigits:2})+' USDT',dashPct=n=>n==null?'—':'%'+Number(n).toLocaleString('tr-TR',{maximumFractionDigits:2}),dashTime=t=>t?new Date(t).toLocaleTimeString('tr-TR'):'—';function dashColor(id,n){el(id).className=n>0?'dash-positive':n<0?'dash-negative':'dash-neutral'}async function refreshDashboard(){if(dashBusy)return;dashBusy=true;try{let response=await fetch('/api/dashboard',{cache:'no-store'});if(!response.ok)throw Error(response.status);let d=await response.json(),m=d.market||{},b=d.btc||{},a=d.alltime,c=d.current;let marketFresh=m.asof&&d.asof-m.asof<1200000&&d.asof-m.cutoff<4500000&&d.asof>=m.asof;el('marketHero').className='market-hero '+(marketFresh?m.kind:'stale');el('marketName').textContent=marketFresh?(m.kind==='up'?'▲ ':m.kind==='down'?'▼ ':'◆ ')+(m.headline||m.label):(m.headline?'ESKİ · '+m.headline:'Veri bekleniyor…');el('marketBreadth').textContent=m.fast_up==null?'BTC + altcoin katılımı':'Hızlı LONG '+dashPct(m.fast_up*100)+' · SHORT '+dashPct(m.fast_down*100);el('breadthUp').style.width=(100*(m.fast_up||0))+'%';el('breadthDown').style.width=(100*(m.fast_down||0))+'%';el('marketTime').textContent=m.asof?'Son piyasa analizi: '+dashTime(m.asof):'';let priceAge=b.asof?d.asof-b.asof:Infinity;el('btcPrice').textContent=b.price==null?'—':Number(b.price).toLocaleString('tr-TR',{minimumFractionDigits:2,maximumFractionDigits:2})+' USDT';el('btcChange').textContent=b.change==null?'—':(b.change>=0?'+':'')+Number(b.change).toFixed(2)+'% · 24s';dashColor('btcChange',b.change);el('btcTime').textContent=b.price==null?'Fiyat bekleniyor':(priceAge>=0&&priceAge<90000?'Güncel':'ESKİ FİYAT')+' · '+b.source+' · '+dashTime(b.asof);el('allWin').textContent=dashPct(a.win_rate);el('allCount').textContent=a.closed+' kapanan · '+a.wins+' kazanç / '+a.losses+' zarar';el('allNet').textContent=dashMoney(a.net);dashColor('allNet',a.net);el('currentWin').textContent=dashPct(c.win_rate);el('currentCount').textContent=c.closed+' kapanan · '+c.wins+' kazanç / '+c.losses+' zarar · '+dashMoney(c.net);el('dashStatus').textContent='Sanal işlem · '+dashTime(d.asof)}catch(e){el('dashStatus').textContent='Bağlantı hatası · veriler güncel olmayabilir';el('marketHero').className='market-hero stale';el('btcTime').textContent='Fiyat güncellenemedi'}finally{dashBusy=false}}refreshDashboard();setInterval(refreshDashboard,5000);</script>",1)
v4.PERF_PAGE=v4.PERF_PAGE.replace("Guardian V5.3.2 DISCOVERY LAB Performans","TolgFutures V16.5 Performans")

v4.PAGE=v4.PAGE.replace("TolgFutures V16.5","TolgFutures V16.6").replace(" · V16.5\u0027"," · V16.6\u0027").replace("Aktif algoritma · Ayrı performans","V16.6 · Doğrulama (sanal)").replace("<section><button id=\"scan\">","<section><strong>V16.6 · TEST MODU</strong><p>B motoru karantinada. Yeni A sinyalleri yalnızca sanal doğrulama içindir; eski kayıtlar korunur. Kârlılık henüz doğrulanmadı.</p></section><section><button id=\"scan\">",1)
v4.PERF_PAGE=v4.PERF_PAGE.replace("TolgFutures V16.5","TolgFutures V16.6")

v4.PAGE=v4.PAGE.replace("TolgFutures V16.6","TolgFutures V16.7 F").replace("V16.6 · TEST MODU","V16.7 F · SANAL TEST").replace("V16.6 · Doğrulama (sanal)","V16.7 F · Portföy getirisi").replace("B motoru karantinada. Yeni A sinyalleri yalnızca sanal doğrulama içindir; eski kayıtlar korunur. Kârlılık henüz doğrulanmadı.","Yalnız F motoru yeni sanal sinyal üretir. 1x, en fazla 4 pozisyon, başlangıç riski %0,5. Eski kayıtlar korunur. Kârlılık doğrulanmadı.").replace("dashMoney(c.net)","dashPct(c.return_pct)").replace(" · V16.6'"," · V16.7 F'")
v4.PERF_PAGE=v4.PERF_PAGE.replace("TolgFutures V16.6","TolgFutures V16.7 F")


# Fresh dashboard cohort; historic paper data remains intact and available in the archive.
v4.PAGE=v4.PAGE.replace("Geçmiş başarı · Tümü","V16.7 F · Başarı").replace("Geçmiş net kâr · Tümü","V16.7 F · Toplam portföy getirisi").replace("V16.7 F · Portföy getirisi","V16.7 F · Kapanan işlemler").replace("a=d.alltime,c=d.current","a=d.current,c=d.current").replace("dashMoney(a.net)","dashPct(a.return_pct)").replace("dashColor('allNet',a.net)","dashColor('allNet',a.return_pct)").replace("dashPct(c.win_rate);el('currentCount')","String(c.closed);el('currentCount')").replace("dashPct(c.return_pct);el('dashStatus')","dashPct(c.realized_pct)+' gerçekleşen';el('dashStatus')").replace("d.fixed.active.slice().sort","d.fixed.active.filter(a=>!a.legacy).sort").replace("render('recent',d.fixed.recent,fresh)","render('recent',d.fixed.recent.filter(a=>!a.legacy),fresh)").replace("Son kapanan / sona eren sinyaller","V16.7 F · Son kapanan / sona eren sinyaller").replace("Sabit aktif sinyaller","V16.7 F · Sabit aktif sinyaller").replace("Sanal gerçekleşen: '+Number(a.pnl).toFixed(2)+' USDT'","Portföye gerçekleşen katkı: '+(Number(a.pnl)/10).toFixed(2)+'%'")
v4.PAGE=v4.PAGE.replace("Detaylı performans →","V16.7 F performansı →")
CURRENT_PERF_PAGE="""<!doctype html><html lang="tr"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>V16.7 F Performans</title><style>body{font:16px system-ui;background:#101722;color:#e5edf7;margin:16px}h1{color:#73e2ba;font-size:24px}a{color:#73e2ba}section{background:#1c2839;padding:16px;border-radius:12px;margin:12px 0}.grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:10px}.tile{background:#101722;border-radius:9px;padding:14px}.tile b{display:block;font-size:24px}small{color:#abb8cd}</style><h1>V16.7 F · Performans</h1><a href="/">← Canlı tarama</a><section><small>Yeni sürümün bağımsız sanal portföyü · 1x · Komisyon ve kayma dahil, fonlama hariç</small><div class="grid" id="metrics"></div><p id="status">Veri bekleniyor…</p></section><p><a href="/performance/archive">Önceki sürümler ve tüm kayıtlar (arşiv) →</a></p><script>const el=id=>document.getElementById(id),pct=n=>n==null?'—':Number(n).toFixed(2)+'%';async function refresh(){try{let r=await fetch('/api/dashboard',{cache:'no-store'});if(!r.ok)throw Error(r.status);let d=await r.json(),c=d.current,m=el('metrics');m.replaceChildren();for(let [k,v] of [['Toplam portföy getirisi',pct(c.return_pct)],['Gerçekleşen getiri',pct(c.realized_pct)],['Başarı',pct(c.win_rate)],['Kapanan işlem',c.closed],['Kazanç / zarar',c.wins+' / '+c.losses],['Aktif / bekleyen',c.active]]){let x=document.createElement('div');x.className='tile';let a=document.createElement('small');a.textContent=k;let b=document.createElement('b');b.textContent=v;x.append(a,b);m.append(x)}el('status').textContent='Sadece V16.7 F · '+new Date(d.asof).toLocaleString()}catch(e){el('status').textContent='Veri okunamadı'}}refresh();setInterval(refresh,5000)</script></html>"""

# Distinct fixed signal sections and independent paper portfolio tiles.
v4.PAGE=v4.PAGE.replace("V16.7 F · Sabit aktif sinyaller","F1 / F2 / F3 · Sabit aktif sinyaller").replace('<div id="active"></div>','<h3>F1 · Katı</h3><div id="activeF1"></div><h3>F2 · Dengeli</h3><div id="activeF2"></div><h3>F3 · Erken</h3><div id="activeF3"></div><div id="active" hidden></div>').replace("render('active',d.fixed.active.filter(a=>!a.legacy).sort((a,b)=>Number(a.legacy)-Number(b.legacy)||b.score-a.score),fresh)","render('active',d.fixed.active.filter(a=>!a.legacy).sort((a,b)=>Number(a.legacy)-Number(b.legacy)||b.score-a.score),fresh);for(let m of ['F1','F2','F3'])render('active'+m,d.fixed.active.filter(a=>a.model===m).sort((a,b)=>b.score-a.score),fresh)").replace("V16.7 F · Başarı","Üç model · Birleşik başarı").replace("V16.7 F · Toplam portföy getirisi","Üç bağımsız portföy · Eşit ağırlıklı getiri").replace("V16.7 F · Kapanan işlemler","Üç model · Kapanan işlemler").replace("Yalnız F motoru yeni sanal sinyal üretir. 1x, en fazla 4 pozisyon, başlangıç riski %0,5. Eski kayıtlar korunur. Kârlılık doğrulanmadı.","F1 katı, F2 dengeli, F3 erken. Her model ayrı sanal portföy ve puan kullanır. Model başına 4 pozisyon, %0,5 başlangıç riski, 1x. F2/F3 henüz doğrulanmadı.").replace("V16.7 F · Son kapanan / sona eren sinyaller","F1 / F2 / F3 · Son kapanan sinyaller")
CURRENT_PERF_PAGE=CURRENT_PERF_PAGE.replace("V16.7 F · Performans","F1 / F2 / F3 · Performans").replace('<div class="grid" id="metrics"></div>','<div class="grid" id="metrics"></div><h2>Motorlara göre bağımsız portföyler</h2><div id="variantMetrics"></div>').replace("el('status').textContent='Sadece V16.7 F", "let vg=el('variantMetrics');vg.replaceChildren();for(let [m,p] of Object.entries(d.variants||{})){let a=document.createElement('p');a.textContent=m+' · Toplam '+pct(p.return_pct)+' · Başarı '+pct(p.win_rate)+' · '+p.closed+' kapanan · '+p.active+' aktif';vg.append(a)}el('status').textContent='Eşit ağırlıklı birleşik sonuç; bağımsız sanal portföyler")
v4.PAGE=v4.PAGE.replace("V16.7 F","V16.8 Anti-Wick").replace("F1 katı, F2 dengeli, F3 erken. Her model ayrı sanal portföy ve puan kullanır. Model başına 4 pozisyon, %0,5 başlangıç riski, 1x. F2/F3 henüz doğrulanmadı.","F1 kontrol · F2 dinamik iğne tamponu · F3 5dk kapanış + sert stop. Model başına 4 pozisyon, %0,5 modellenen başlangıç riski, 1x. Eski sonuçlar korunur; kârlılık doğrulanmadı.").replace("['SL (etkin)',f(a.effective_sl??a.sl)]","['SL (etkin)',f(a.effective_sl??a.sl)],['5dk teyit SL',a.soft_stop!=null&&!a.hit?f(a.soft_stop):'—']").replace("F2 · Dengeli","F2 · Dinamik iğne").replace("F3 · Erken","F3 · 5dk teyit")
CURRENT_PERF_PAGE=CURRENT_PERF_PAGE.replace("V16.7 F","V16.8 Anti-Wick").replace("Yeni sürümün bağımsız sanal portföyü","F1/F2/F3 birikimli sanal portföyler (eski + yeni)").replace("vg.append(a)","vg.append(a);let z=p.stop_audit||{},b=document.createElement('small');b.textContent='V16.8 kapanan: '+(p.anti_closed||0)+' · TP1 öncesi stop sonrası 24s: '+(z.complete||0)+' tamamlanan / '+(z.total||0)+' toplam · TP1 '+(z.tp1||0)+' ('+pct(z.tp1_pct)+') · TP2 '+(z.tp2||0)+' · Şimdiye kadar TP1 gören '+(z.observed_tp1||0);vg.append(b)")
v4.PAGE=v4.PAGE.replace("V16.8 Anti-Wick","V16.8.1 Anti-Wick").replace("F2 dinamik iğne tamponu","F2 3 mum retest + dinamik iğne tamponu").replace("F3 5dk kapanış + sert stop","F3 erken retest + 5dk kapanış + sert stop")
CURRENT_PERF_PAGE=CURRENT_PERF_PAGE.replace("V16.8 Anti-Wick","V16.8.1 Anti-Wick")
def selftest():
    sample=[(i*Q,99.9,100.2,99.7,100,100) for i in range(40)]
    sample[-5:]=[(35*Q,99.9,100.1,99.7,100,100),(36*Q,100,100.6,99.9,100.5,110),(37*Q,100.5,101.1,100.4,101,130),(38*Q,101,101.2,100.5,100.9,100),(39*Q,100.9,101,100.5,100.8,100)]
    assert recent_retest(sample,1,1,100.4,100.)
    assert not recent_retest(sample,1,1,99.,98.)
    assert not recent_retest(sample,-1,1,100.4,100.)
    mirror=[(t,200-o,200-l,200-h,200-c,v) for t,o,h,l,c,v in sample]
    assert recent_retest(mirror,-1,1,99.6,100.)
    assert stop_fill(1,100,101,97,100,96,98) is None
    assert stop_fill(-1,100,103,99,100,104,102) is None
    assert stop_fill(1,100,101,97,97.5,96,98)==97.5
    assert stop_fill(-1,100,103,99,102.5,104,102)==102.5
    assert stop_fill(1,95,101,94,100,96,98)==95
    assert stop_fill(-1,105,106,99,100,104,102)==105
    w=[(0,100,103,97,100,1)]*40
    assert wick_stop(100,1,96,2,1,w,w,"F2")==94
    assert wick_stop(100,-1,104,2,1,w,w,"F2")==106
    # Closed 15m bars: aligned trend, pullback allowed, wrong side rejected.
    def synthetic(step):
        return [(i*Q,100+i*step-.05,100+i*step+.2,100+i*step-.2,100+i*step,100) for i in range(40)]
    q=synthetic(.15);bq=synthetic(.05);ff=dict(A=1,d=1,fast=1)
    assert final_direction(ff,{},dict(direction=1),1,q,bq) is not None
    assert final_direction(ff,{},dict(direction=1),-1,q,bq) is None
    assert final_direction(ff,{},dict(direction=1),1,q,bq[:-1]) is None
    for side in (1,-1):
        # Gentle 15m trend, recent wick into EMA zone, confirmed directional candle.
        test=synthetic(.06*side);last=list(test[-1]);last[1]=last[4]-.05*side;test[-1]=tuple(last)
        f=dict(A=1,a=[(0,100,101,99,100,1)])
        rr=alternative_entry("TEST",f,test,dict(direction=side),40*Q,synthetic(.04*side),last[4])
        assert rr is None or (rr["d"]==side and rr["model"]=="B")
        if rr:assert abs(rr["sl"]-structural_stop(rr["entry"],side,1,atr(test),f["a"],test))<1e-9
        assert dual_candidate("TEST",f,test,None,last[4],0,None,40*Q,bq=synthetic(.04*side)) is None
        assert alternative_entry("TEST",f,test,dict(direction=side),40*Q,synthetic(.04*side),last[4]*1.1) is None
    assert "setInterval(refresh,5000)</script><script>let dashBusy=false;" in v4.PAGE
    assert v4.PAGE.count("<script>")==v4.PAGE.count("</script>")==2
    assert "a=d.current,c=d.current" in v4.PAGE and "Geçmiş net kâr · Tümü" not in v4.PAGE
    assert "d.fixed.recent.filter(a=>!a.legacy)" in v4.PAGE
    assert "/performance/archive" in CURRENT_PERF_PAGE
    assert all(("active"+m) in v4.PAGE for m in VARIANTS)
    import tempfile
    old=v4.DB
    try:
        with tempfile.TemporaryDirectory() as td:
            v4.DB=td+"/test.sqlite";init()
            t=H*100
            r=dict(symbol="TEST",d=1,entry=100,sl=95,tp1=106,tp2=110,score=90,engine="Pullback")
            assert add(r,t) and not add(r,t)
            assert nominal(100,95)==CAP
            for m in VARIANTS:
                rr=dict(r,symbol="SAME",model=m,entry_qa=1)
                assert variant_add(rr,t) and not variant_add(rr,t)
            with v4.db() as c:
                assert len(variant_fixed(c)["active"])==3
                assert all(variant_port(c,m)["active"]==1 for m in VARIANTS)
            variant_advance("SAME",[(t,100,101,94,95,1)])
            with v4.db() as c:
                assert all(variant_port(c,m)["closed"]==1 and variant_port(c,m)["return_pct"]<0 for m in VARIANTS)
                c.execute("DELETE FROM variant_paper")
            rr=dict(r,symbol="WICK",model="F3",entry_qa=1,sl=96,soft_stop=98,anti_revision=ANTI_REV)
            assert variant_add(rr,t)
            quarter=[(t,100,101,97,100,1)]
            fine=[(t,100,101,97,100,1),(t+FIVE,100,101,99,100,1),(t+2*FIVE,100,101,99,100,1)]
            variant_advance("WICK",quarter)
            with v4.db() as c:assert c.execute("SELECT status FROM variant_paper WHERE s='WICK'").fetchone()[0]=="WAIT"
            variant_advance("WICK",quarter,fine)
            with v4.db() as c:assert c.execute("SELECT status FROM variant_paper WHERE s='WICK'").fetchone()[0]=="OPEN"
            quarter2=[(t+Q,100,101,97,97.5,1)]
            fine2=[(t+Q+j*FIVE,100,101,97,97.5,1) for j in range(3)]
            variant_advance("WICK",quarter2,fine2)
            variant_advance("WICK",[(t+2*Q,98,111,98,110,1)])
            with v4.db() as c:
                assert c.execute("SELECT status FROM variant_paper WHERE s='WICK'").fetchone()[0]=="STOP"
                assert c.execute("SELECT one,two FROM variant_audit WHERE s='WICK'").fetchone()==(1,1)
                c.execute("DELETE FROM variant_paper")
            rf=dict(r,symbol="FTEST",model="F",entry_qa=1)
            assert add(rf,t)
            with v4.db() as c:
                fn=c.execute("SELECT nom FROM metadata WHERE s='FTEST'").fetchone()[0]
                assert estimated_loss(100,95,fn)<=PAPER_EQUITY*RISK_F+1e-8
                assert f_portfolio(c)["active"]==1
            advance("FTEST",[(t,100,101,94,95,1)])
            with v4.db() as c:
                assert f_portfolio(c)["realized_pct"]<0
                c.execute("DELETE FROM paper WHERE s='FTEST'");c.execute("DELETE FROM f_state WHERE s='FTEST'");c.execute("DELETE FROM audit WHERE s='FTEST'")
            assert estimated_loss(100,95,CAP)>estimated_loss(100,98,CAP)>4
            bars=[(0,100,100.6,99.4,100,1)]*5
            for d in (1,-1):
                result=stop_geometry(100,d,1,.3,1.1,bars,bars,"Breakout")
                assert result and abs(abs(100-result[0])-.8)<1e-9
                assert abs(result[1]-(100+d*2*abs(100-result[0])))<1e-9
                assert abs(result[2]-(100+d*3*abs(100-result[0])))<1e-9
                sl=result[0];n=nominal(100,sl,d)
                loss=n*(-d*(sl*(1-d*SLIP)-100*(1+d*SLIP))/100+FEE*(1+sl/100))
                assert n==CAP and abs(loss-estimated_loss(100,sl,n,d))<1e-9
            wide=[(0,100,104,96,100,1)]*5
            assert stop_geometry(100,1,1,.3,1.1,wide,wide,"Pullback") is None
            assert stop_geometry(100,-1,1,.3,1.1,wide,wide,"Pullback") is None
            advance("TEST",[(t,100,101,99,100,1),(t+Q,100,107,99,106,1)])
            assert fixed()["active"][0]["effective_sl"]==100
            advance("TEST",[(t+2*Q,105,106,99,100,1)])
            assert performance()["periods"]["all"]["wins"]==1
            r["symbol"]="LOSS";assert add(r,t)
            advance("LOSS",[(t,100,101,94,95,1),(t+Q,96,111,96,110,1)])
            assert performance()["periods"]["all"]["losses"]==1
            with v4.db() as c:
                assert c.execute("SELECT one,two FROM audit").fetchone()==(1,1)
            assert regime(dict(d=1,c=101,e=100,e50=99,slope=.2,A=1))==1
            assert regime(dict(d=1,c=99,e=100,e50=99,slope=.2,A=1))==0
    finally:v4.DB=old
    b=dict(d=1,c=101,e=100,e50=99,slope=.2,A=1)
    assert market_context(b,[b]*8+[dict(d=-1)]*2,10)["direction"]==1
    assert market_context(b,[dict(d=-1)]*10,10)["direction"]==0
    assert market_context(b,[b]*3,10) is None
    recovery=dict(b,fast=1,d=0)
    coins=[dict(d=-1,fast=1)]*6+[dict(d=-1,fast=0)]*4
    ctx=market_context(recovery,coins,10)
    assert ctx["transition"]==1 and coin_direction(coins[0],ctx)==1
    thin=[dict(d=-1,fast=1)]*23+[dict(d=-1,fast=-1)]+[dict(d=-1,fast=0)]*76
    assert market_context(recovery,thin,100)["transition"]==1
    rising=[(i,100+i*.2,101+i*.2,99+i*.2,100+i*.2,1) for i in range(25)]
    flat=[(i,100,101,99,100,1) for i in range(25)]
    assert 1 in discovery(dict(a=rising,A=1,c=104.8,e=104,d=0,fast=0),dict(a=flat))
    assert discovery(dict(a=flat,A=1,c=100,e=100,d=0,fast=0),dict(a=flat))==[]
    assert fast_direction([90+i*.5 for i in range(30)],103,100,1)==1
    assert fast_direction([110-i*.5 for i in range(30)],97,100,1)==-1
    check=dict(d=1,entry=100,entry_qa=1,tp1=103)
    assert entry_fresh(check,100.2) and not entry_fresh(check,101) and not entry_fresh(check,99)
    check=dict(d=-1,entry=100,entry_qa=1,tp1=97)
    assert entry_fresh(check,99.8) and not entry_fresh(check,99) and not entry_fresh(check,101)
    sample={f"S{i}" for i in range(519)}
    ordered=scan_universe(sample,[{"symbol":"S1","quoteVolume":"0.01"}])
    assert len(ordered)==519 and set(ordered)==sample
    parts=groups(ordered)
    assert len(parts)==8 and sum(map(len,parts))==519 and set(x for g in parts for x in g)==sample
    print("V16.6 VALIDATION SELFTEST PASS; B QUARANTINE; ACTUAL STOP TARGETS; FULL UNIVERSE GROUPING PASS")
# Both engines share one market client and one rate limit, but keep separate ledgers.
import shared_market as market
import pump_radar_service as pump
import lab_routes as signal_lab

# V18 research radar: read-only, bounded symbol universe, shared market limiter.
V18_SYMBOLS=set("BTCUSDT NEARUSDT AVAXUSDT XRPUSDT SUIUSDT SOLUSDT BNBUSDT TRXUSDT LINKUSDT ETHUSDT DOGEUSDT".split())
V18_PAGE="<!doctype html><html lang=\"tr\"><meta charset=\"utf-8\"><meta name=\"viewport\" content=\"width=device-width,initial-scale=1\"><title>TolgFutures V18 Akış Laboratuvarı</title><style>body{font:16px system-ui;background:#101722;color:#e5edf7;margin:16px}h1,h3,a{color:#73e2ba}section{background:#1c2839;border-radius:10px;padding:12px;margin:10px 0}button{width:100%;padding:12px;background:#73e2ba;font-weight:bold;border:0;border-radius:8px}small{color:#abb8cd}p{overflow-wrap:anywhere}</style><h1>V18 · Akış Laboratuvarı</h1><a href=\"/\">← V16.8.1 ana ekran</a> · <a href=\"/v18/adaptive\">V18.1 Karakter Radarı</a><section><b>DENEYSEL RADAR — otomatik emir yok</b><p>10 araştırma coini · 4H yön · 1H yapı · 15M kapanış · CVD / VWAP / hacim · OI izleme</p><p>Son ay akış grubu 8/9 (%88,89), önceki dönem 4/14 (%28,57). Doğrulanmadı; aday fiyatı kapanış referansıdır, gerçekleşmiş giriş değildir. Ayrı işlem defteri yok; bu ekran gerçek zamanlı izleme içindir.</p><button id=\"go\">Şimdi Tara</button><p id=\"status\">Veri bekleniyor</p></section><div id=\"rows\"></div><script>const E=(()=>{/* V17 clean research, no orders. All signal features closed before execution.\n * 4h BTC and coin structure, 1h setup, 15m trigger/exit. */\nconst Q=900000,H=4*Q,START=Date.parse(\"2026-09-10T00:00:00Z\"),END=Date.parse(\"2026-12-10T00:00:00Z\"),SPLIT=Date.parse(\"2026-11-10T00:00:00Z\"),N=(END-START)/Q,CUT=(SPLIT-START)/Q;\nconst CONFIG=[{name:\"strict\",touch:.35,vol:1.15,rr:1.0,wick:.33},{name:\"balanced\",touch:.55,vol:.9,rr:.8,wick:.25},{name:\"reversal\",touch:.65,vol:.8,rr:.7,wick:.38},{name:\"volume\",touch:.55,vol:1.5,rr:.8,wick:.2}];\nconst mean=a=>a.reduce((s,x)=>s+x,0)/a.length;\nconst med=a=>{let x=[...a].sort((a,b)=>a-b);return x[Math.floor(x.length/2)]};\nfunction parse(raw){let a=raw.filter(x=>Array.isArray(x)&&x[0]>=START&&x[0]<END).map(x=>[x[0],...x.slice(1,6).map(Number),Number(x[7]),Number(x[8]),Number(x[10])]);if(a.length!==N||a.some((x,i)=>x[0]!==START+i*Q||!x.slice(1).every(Number.isFinite)||x[3]<=0))throw Error(\"coverage \"+a.length+\"/\"+N);return a}\nasync function load(s,page){let a=[];for(let i=0;i<N;i+=1500)a.push(...await page(s,START+i*Q));return parse(a)}\nfunction agg(a,n){let out=[];for(let i=0;i+n<=a.length;i+=n){let z=a.slice(i,i+n);out.push([z[0][0],z[0][1],Math.max(...z.map(x=>x[2])),Math.min(...z.map(x=>x[3])),z.at(-1)[4],...([5,6,7,8].map(k=>z.reduce((s,x)=>s+x[k],0)))])}return out}\nfunction ema(a,n){let v=a[0];for(const x of a.slice(1))v+=(x-v)*2/(n+1);return v}\nfunction atr(a,i,n=14){return mean(a.slice(i-n+1,i+1).map((x,k)=>{let p=a[i-n+k][4];return Math.max(x[2]-x[3],Math.abs(x[2]-p),Math.abs(x[3]-p))}))}\nfunction piv(a,i,look=100){let p=[];for(let j=Math.max(2,i-look);j<=i-2;j++){let z=a[j],ns=[a[j-2],a[j-1],a[j+1],a[j+2]];if(ns.every(x=>x[2]<z[2]))p.push({v:z[2],kind:\"H\",age:i-j});if(ns.every(x=>x[3]>z[3]))p.push({v:z[3],kind:\"L\",age:i-j})}return p}\nfunction regime(a,i){if(i<48)return 0;let c=a.slice(i-47,i+1).map(x=>x[4]),f=ema(c,10),s=ema(c,26),A=atr(a,i),p=piv(a,i,32),hs=p.filter(x=>x.kind===\"H\").slice(-2),ls=p.filter(x=>x.kind===\"L\").slice(-2);let structure=hs.length===2&&ls.length===2?(hs[1].v>hs[0].v&&ls[1].v>ls[0].v?1:hs[1].v<hs[0].v&&ls[1].v<ls[0].v?-1:0):0;return f-s>.30*A&&c.at(-1)>s&&structure!==-1?1:s-f>.30*A&&c.at(-1)<s&&structure!==1?-1:0}\nfunction corr(a,b,i){let x=[],y=[];for(let j=i-71;j<=i;j++){x.push(Math.log(a[j][4]/a[j-1][4]));y.push(Math.log(b[j]/b[j-1]))}let m=mean(x),n=mean(y),v=mean(y.map(z=>(z-n)**2)),u=mean(x.map(z=>(z-m)**2)),co=mean(x.map((z,j)=>(z-m)*(y[j]-n)));return [co/Math.sqrt(u*v||1),co/(v||1)]}\nfunction clusters(p,A){let out=[];for(const x of p.sort((a,b)=>a.v-b.v)){let z=out.at(-1);if(z&&Math.abs(x.v-z.v)<=.30*A){z.sum+=x.v*x.w;z.w+=x.w;z.v=z.sum/z.w;z.n++;z.lo=Math.min(z.lo,x.v);z.hi=Math.max(z.hi,x.v)}else out.push({v:x.v,sum:x.v*x.w,w:x.w,n:1,lo:x.v,hi:x.v})}return out}\nfunction btcState(a){let h=agg(a,4),f=agg(a,16);return {close:h.map(x=>x[4]),reg:f.map((x,i)=>regime(f,i))}}\nfunction build(a,b){let h=agg(a,4),f=agg(a,16),hour=h.map((x,i)=>{let k=Math.floor((i+1)/4)-1;if(i<200||k<48)return null;let A=atr(h,i),r=regime(f,k),br=b.reg[k],p=x[4],[co,beta]=corr(h,b.close,i),rs=Math.log(p/h[i-12][4])-beta*Math.log(b.close[i]/b.close[i-12]);let rel=co>=.65?\"parallel\":Math.abs(co)<.4?\"divergent\":\"mixed\";\nlet eff=rel===\"parallel\"?br:r;if(rel===\"parallel\"&&r!==0&&br!==0&&r!==br)return null;if(rel===\"divergent\"&&eff&&eff*rs<0)return null;\nlet pts=[...piv(h,i,96).map(z=>({...z,w:1})),...piv(f,k,45).map(z=>({...z,w:3}))];let zones=clusters(pts,A);let old=h.slice(i-24,i);let top=Math.max(...old.map(z=>z[2])),bot=Math.min(...old.map(z=>z[3]));let body=(p-x[1])/A,span=x[2]-x[3],lowW=span?(Math.min(p,x[1])-x[3])/span:0,highW=span?(x[2]-Math.max(p,x[1]))/span:0;let e9=ema(h.slice(i-35,i+1).map(z=>z[4]),9);let vol=x[6]/Math.max(1,med(old.map(z=>z[6])));let candidates=[];\nfor(let d of [1,-1]){if(eff&&d!==eff)continue;let levels=zones.filter(z=>d*(p-z.v)>0&&d*(p-z.v)<1.6*A).sort((a,b)=>d*(b.v-a.v));let z=levels[0];if(!z)continue;let edge=d>0?x[3]:x[2],wick=d>0?lowW:highW;let swept=d*(edge-z.v)<0&&d*(p-z.v)>0;let touch=Math.abs(edge-z.v)/A;let trend=eff!==0;let outer=d>0?bot:top;let inRange=Math.abs(z.v-outer)<1.2*A&&top-bot>2.2*A;if(!trend&&!inRange)continue;let slope=d*(p-e9);if(trend&&slope<-.65*A)continue;if(d*body<-.10)continue;\ncandidates.push({d,eff,br,r,rel,rs,A,z,edge,wick,swept,touch,vol,zones,score:45+Math.min(18,z.w*3)+Math.min(15,wick*25)+Math.min(12,vol*4)+8*(swept)+5*(rel===\"divergent\"&&d*rs>0),setup:trend?\"trend-retest\":\"range-sweep\"})}return candidates});return hour}\nfunction run(a,b,c,lo,hi){let h=build(a,b),tr=[],alerts=[];let last=-1,al=-100;for(let i=Math.max(lo,804);i<hi-100;i++){let x=a[i],A=atr(a,i);let prior=a.slice(i-48,i),vol=x[6]/Math.max(1,med(prior.map(z=>z[6]))),cnt=x[7]/Math.max(1,med(prior.map(z=>z[7]))),buy=x[8]/Math.max(1,x[6]);if(i-al>=16&&vol>=3&&cnt>=2&&Math.abs(buy-.5)>=.12){alerts.push({t:i,d:buy>.5?1:-1,vol,cnt,buy});al=i}\nif(i<=last)continue;let k=Math.floor((i+1)/4)-1;if(k<0||!h[k])continue;let since=i-(k*4+3);if(since<0||since>3)continue;let z=h[k].filter(z=>z.vol>=c.vol&&z.touch<=c.touch&&z.wick>=c.wick&&(z.eff!==0||z.swept||z.wick>=.45)).sort((a,b)=>b.score-a.score)[0];if(!z)continue;let d=z.d,p=x[4];if(d*(p-x[1])<=.06*A||d*(p-a[i-1][4])<0||d*(p-z.z.v)<=0||d*(p-z.z.v)>1.25*z.A)continue;let e=a[i+1][1];if(Math.abs(e-p)>.6*A)continue;let sl=(d>0?Math.min(z.z.lo,z.edge):Math.max(z.z.hi,z.edge))-d*.2*z.A;let risk=d*(e-sl);if(risk<=.35*A||risk/e>.04)continue;\nlet opp=z.zones.filter(y=>d*(y.v-e)>0&&y.w>=2).sort((a,b)=>d*(a.v-b.v));let target=opp[0];if(!target)continue;let tp=(d>0?target.lo:target.hi)-d*.1*z.A;let reward=d*(tp-e);if(reward/risk<c.rr||reward/e<.0035)continue;\nlet j=i+1,out=null,why=\"TIME\";for(;j<=Math.min(i+96,hi-1);j++){let y=a[j];if(d*(y[1]-sl)<=0){out=y[1];why=\"SL\";break}if(d*(y[1]-tp)>=0){out=tp;why=\"TP\";break}if(d*((d>0?y[3]:y[2])-sl)<=0){out=sl;why=\"SL\";break}if(d*((d>0?y[2]:y[3])-tp)>=0){out=tp;why=\"TP\";break}}if(out===null){j--;out=a[j][4]}let net=d*(out*(1-d*.0002)-e*(1+d*.0002))/e-.0005*(1+out/e);tr.push({t:i+1,j,d,reg:z.eff,btc:z.br,rel:z.rel,score:Math.round(z.score),net,risk:risk/e+.0014,why,vol:Math.round(vol*100)/100});last=j}\nreturn {tr,alerts}}\nfunction analyze(s,a,b){let train=[],hold=[];for(let c of CONFIG){train.push(run(a,b,c,0,CUT));hold.push(run(a,b,c,CUT,N))}return {s,n:a.length,train,hold}}\nfunction stat(a){let w=a.filter(x=>x.net>0).length,n=a.length;return {n,w,win:n?100*w/n:null,meanNet:n?100*mean(a.map(x=>x.net)):null}}\nfunction portfolio(a){let sorted=a.sort((a,b)=>a.t-b.t||b.score-a.score),open=[],cash=1,peak=1,dd=0,done=[];function settle(t){open.sort((a,b)=>a.j-b.j);while(open.length&&open[0].j<t){let x=open.shift();cash+=x.alloc*x.net;peak=Math.max(peak,cash);dd=Math.max(dd,(peak-cash)/peak);done.push(x)}}for(let x of sorted){settle(x.t);if(open.length>=4||open.some(y=>y.s===x.s))continue;let alloc=Math.min(.25*cash,.005*cash/x.risk,Math.max(0,cash-open.reduce((s,y)=>s+y.alloc,0)));if(alloc<=0)continue;open.push({...x,alloc})}settle(Infinity);return {...stat(done),ret:100*(cash-1),ddClosed:100*dd,daysWithSignals:new Set(done.map(x=>Math.floor(x.t/96))).size,avgDaily:done.length/30}}\nfunction summarize(rows){let regs=[1,0,-1],picks=regs.map(reg=>{let x=CONFIG.map((c,k)=>{let tr=rows.flatMap(r=>r.train[k].tr.filter(x=>x.reg===reg));let st=stat(tr);return {k,c,...st}}).filter(x=>x.n>=20&&x.meanNet>0).sort((a,b)=>b.win-a.win||b.meanNet-a.meanNet);return {reg,pick:x[0]??null}});let test=[];for(let {reg,pick} of picks){if(pick)for(let r of rows)test.push(...r.hold[pick.k].tr.filter(x=>x.reg===reg).map(x=>({...x,s:r.s})))}return {picks,hold:stat(test),portfolio:portfolio(test),groups:Object.fromEntries([\"parallel\",\"mixed\",\"divergent\"].map(g=>[g,stat(test.filter(x=>x.rel===g))])),regimes:regs.map(reg=>({reg,...stat(test.filter(x=>x.reg===reg))})),alerts:rows.reduce((n,r)=>n+r.hold[0].alerts.length,0),coins:rows.map(x=>x.s)}}\n// V18 conditional filter, closed 15m bars, no look-ahead.\nfunction flow(a,i,d){const z=a[i],w=a.slice(i-15,i+1),v=a.slice(i-47,i+1),prev=a.slice(i-48,i);\nconst sum=(x,k)=>x.reduce((s,z)=>s+z[k],0);\nconst delta=x=>(2*x[8]-x[6]);\nconst cvd=w.reduce((s,x)=>s+delta(x),0)/Math.max(1,sum(w,6));\nconst short=w.slice(-4).reduce((s,x)=>s+delta(x),0)/Math.max(1,sum(w.slice(-4),6));\nconst vwap=sum(v,6)/Math.max(1e-12,sum(v,5));\nconst relvol=z[6]/Math.max(1,med(prev.map(x=>x[6])));\nconst trades=z[7]/Math.max(1,med(prev.map(x=>x[7])));\nconst A=atr(a,i),p=z[4],old=a.slice(i-12,i-1);\nconst bos=d>0?p>Math.max(...old.map(x=>x[2])):p<Math.min(...old.map(x=>x[3]));\nconst align=d*(p-vwap)>0;\nconst cvdOk=d*cvd>0&&d*short>.015;\nconst absorb=d*short<-.025&&d*(z[4]-z[1])>.15*A;\nconst lo=Math.min(...v.map(x=>x[3])),hi=Math.max(...v.map(x=>x[2])),bins=Array(16).fill(0);\nfor(const x of v){const k=Math.min(15,Math.max(0,Math.floor(16*((x[2]+x[3]+x[4])/3-lo)/Math.max(1e-12,hi-lo))));bins[k]+=x[6]}\nconst poc=lo+(bins.indexOf(Math.max(...bins))+.5)*(hi-lo)/16;\nreturn {cvd,short,vwap,relvol,trades,bos,align,cvdOk,absorb,poc,nearPoc:Math.abs(p-poc)<A,distance:d*(p-vwap)/A};}\nconst FILTERS=[{name:\"CVD\",pass:(f,t)=>f.cvdOk},{name:\"CVD+VWAP\",pass:(f,t)=>f.cvdOk&&f.align},{name:\"CVD+volume\",pass:(f,t)=>f.cvdOk&&f.relvol>=1.25},{name:\"BOS+flow\",pass:(f,t)=>f.bos&&f.cvdOk},{name:\"absorption\",pass:(f,t)=>f.absorb&&t.reg===0},{name:\"regime flow\",pass:(f,t)=>t.reg===0?f.absorb||f.cvdOk&&f.distance<1.5:f.cvdOk&&f.align},{name:\"volume profile proxy\",pass:(f,t)=>f.cvdOk&&!f.nearPoc&&f.relvol>=1},{name:\"volume+trades\",pass:(f,t)=>f.relvol>=1.5&&f.trades>=1.2}];\nfunction enrich(a,r){return {s:r.s,train:r.train.map(y=>y.tr.map(t=>({...t,f:flow(a,t.t-1,t.d)}))),hold:r.hold.map(y=>y.tr.map(t=>({...t,f:flow(a,t.t-1,t.d)})))}}\nfunction live(a,b){let i=a.length-1,x=a[i],p=x[4],A=atr(a,i),h=build(a,b),k=Math.floor((i+1)/4)-1,c=CONFIG[3];let z=(h[k]||[]).filter(z=>z.vol>=c.vol&&z.touch<=c.touch&&z.wick>=c.wick&&(z.eff!==0||z.swept||z.wick>=.45)).sort((a,b)=>b.score-a.score)[0];let f=flow(a,i,x[4]>=x[1]?1:-1),v=a.slice(i-48,i),buy=x[8]/Math.max(1,x[6]);let alert=f.relvol>=3&&f.trades>=2&&Math.abs(buy-.5)>=.12;let base={alert,volume:f.relvol,trades:f.trades,buy,price:p,time:x[0]+Q,btc:b.reg[Math.floor((i+1)/16)-1]??0};if(!z)return base;let d=z.d;f=flow(a,i,d);if(d*(p-x[1])<=.06*A||d*(p-a[i-1][4])<0||d*(p-z.z.v)<=0||d*(p-z.z.v)>1.25*z.A)return base;let sl=(d>0?Math.min(z.z.lo,z.edge):Math.max(z.z.hi,z.edge))-d*.2*z.A,risk=d*(p-sl);if(risk<=.35*A||risk/p>.04)return base;let opp=z.zones.filter(y=>d*(y.v-p)>0&&y.w>=2).sort((a,b)=>d*(a.v-b.v));if(!opp.length)return base;let tp=(d>0?opp[0].lo:opp[0].hi)-d*.1*z.A,reward=d*(tp-p);if(reward/risk<c.rr||reward/p<.0035)return base;let t={reg:z.eff,d};let passed=FILTERS.filter(filt=>filt.pass(f,t)).map(x=>x.name);return {...base,candidate:{d,reg:z.eff,rel:z.rel,entry:p,sl,tp,rr:reward/risk,cvd:f.cvd,vwap:f.vwap,poc:f.poc,filters:passed,score:Math.round(z.score),qualified:passed.includes(\"regime flow\")}}}\nreturn {Q,N,START,END,SPLIT,CONFIG,load,btcState,analyze,summarize,flow,FILTERS,enrich,live};})();const syms=['NEAR','AVAX','XRP','SUI','SOL','BNB','TRX','LINK','ETH','DOGE'].map(s=>s+'USDT'), el=x=>document.getElementById(x),pct=x=>(100*x).toFixed(2)+'%',num=x=>Number(x).toPrecision(6);let busy=false;\nfunction row(s,r,oi){let c=r.candidate,section=document.createElement('section'),h=document.createElement('h3');h.textContent=s+(r.alert?' ⚡ ANİ HACİM':'')+(c?.qualified?' · DENEYSEL ADAY':'');section.append(h);let p=document.createElement('p');p.textContent='Fiyat '+num(r.price)+' · Hacim '+r.volume.toFixed(2)+'x · İşlem adedi '+r.trades.toFixed(2)+'x · Agresif alım '+pct(r.buy)+' · OI 1H '+(oi==null?'veri yok':pct(oi));section.append(p);if(c){let a=document.createElement('p');a.textContent=(c.d>0?'LONG':'SHORT')+' · '+['DÜŞÜŞ','YATAY','YÜKSELİŞ'][c.reg+1]+' · BTC '+c.rel+' · Referans '+num(c.entry)+' · TP '+num(c.tp)+' · SL '+num(c.sl)+' · R/R '+c.rr.toFixed(2)+' · CVD '+pct(c.cvd)+' · VWAP '+num(c.vwap)+' · '+(c.filters.join(', ')||'Akış teyidi yok');section.append(a)}else{let a=document.createElement('small');a.textContent='Yapısal aday yok';section.append(a)}el('rows').append(section)}\nasync function load(s,cut){let r=await fetch('/v18/api?symbol='+s+'&cutoff='+cut,{cache:'no-store'});if(!r.ok)throw Error(s+' HTTP '+r.status);let j=await r.json();if(j.error)throw Error(j.error);return j}\nasync function scan(){if(busy)return;busy=true;el('go').disabled=true;el('rows').replaceChildren();let n=0,qual=0,alerts=0,errors=0;try{let cut=Math.floor(Date.now()/900000)*900000;el('status').textContent='BTC verisi okunuyor';let b=await load('BTCUSDT',cut);let bs=E.btcState(b.bars);for(let s of syms){el('status').textContent=s+' · '+n+'/10';try{let a=await load(s,cut);let r=E.live(a.bars,bs);row(s,r,a.oi);n++;qual+=Number(!!r.candidate?.qualified);alerts+=Number(r.alert)}catch(e){errors++;let p=document.createElement('p');p.textContent=s+' · '+e.message;el('rows').append(p)}}el('status').textContent=n+'/10 değerlendirildi · '+qual+' deneysel aday · '+alerts+' hacim uyarısı · '+errors+' eksik · '+new Date(cut).toLocaleString()+(Date.now()-cut>=900000?' · Yeni mum oluştu; yeniden tarayın':'')}catch(e){el('status').textContent=e.message}finally{busy=false;el('go').disabled=false}}\nel('go').onclick=scan;scan();setInterval(scan,900000);</script></html>"
V181_PAGE="<!doctype html><html lang=\"tr\"><meta charset=\"utf-8\"><meta name=\"viewport\" content=\"width=device-width,initial-scale=1\"><title>TolgFutures V18.1 Karakter Radarı</title><style>body{font:16px system-ui;background:#101722;color:#e5edf7;margin:16px}h1,h3,a{color:#73e2ba}section{background:#1c2839;border-radius:10px;padding:12px;margin:10px 0}button{width:100%;padding:12px;background:#73e2ba;font-weight:bold;border:0;border-radius:8px}small{color:#abb8cd}p{overflow-wrap:anywhere}</style><h1>V18.1 · Karakter Radarı</h1><a href=\"/\">← Ana ekran</a> · <a href=\"/v18\">V18 Akış Laboratuvarı</a><section><b>DENEYSEL RADAR — otomatik emir yok</b><p>10 araştırma coini · 4H yön · 1H yapı · 15M kapanış · CVD / VWAP / hacim · OI izleme</p><p>Deneysel geçmiş test: 89 aday, %38,20 kazançlı; ortak portföy yaklaşımı -%1,11. %70 kriteri karşılanmadı. Bu ekran karakter ve strateji izleme içindir; gerçek işlem önerisi veya otomatik emir yok. OI yalnızca gösterge; aday fiyatı kapanış referansıdır.</p><button id=\"go\">Şimdi Tara</button><p id=\"status\">Veri bekleniyor</p></section><div id=\"rows\"></div><script>const E=(()=>{/* V17 clean research, no orders. All signal features closed before execution.\n * 4h BTC and coin structure, 1h setup, 15m trigger/exit. */\nconst Q=900000,H=4*Q,START=Date.parse(\"2026-09-10T00:00:00Z\"),END=Date.parse(\"2026-12-10T00:00:00Z\"),SPLIT=Date.parse(\"2026-11-10T00:00:00Z\"),N=(END-START)/Q,CUT=(SPLIT-START)/Q;\nconst CONFIG=[{name:\"strict\",touch:.35,vol:1.15,rr:1.0,wick:.33},{name:\"balanced\",touch:.55,vol:.9,rr:.8,wick:.25},{name:\"reversal\",touch:.65,vol:.8,rr:.7,wick:.38},{name:\"volume\",touch:.55,vol:1.5,rr:.8,wick:.2}];\nconst mean=a=>a.reduce((s,x)=>s+x,0)/a.length;\nconst med=a=>{let x=[...a].sort((a,b)=>a-b);return x[Math.floor(x.length/2)]};\nfunction parse(raw){let a=raw.filter(x=>Array.isArray(x)&&x[0]>=START&&x[0]<END).map(x=>[x[0],...x.slice(1,6).map(Number),Number(x[7]),Number(x[8]),Number(x[10])]);if(a.length!==N||a.some((x,i)=>x[0]!==START+i*Q||!x.slice(1).every(Number.isFinite)||x[3]<=0))throw Error(\"coverage \"+a.length+\"/\"+N);return a}\nasync function load(s,page){let a=[];for(let i=0;i<N;i+=1500)a.push(...await page(s,START+i*Q));return parse(a)}\nfunction agg(a,n){let out=[];for(let i=0;i+n<=a.length;i+=n){let z=a.slice(i,i+n);out.push([z[0][0],z[0][1],Math.max(...z.map(x=>x[2])),Math.min(...z.map(x=>x[3])),z.at(-1)[4],...([5,6,7,8].map(k=>z.reduce((s,x)=>s+x[k],0)))])}return out}\nfunction ema(a,n){let v=a[0];for(const x of a.slice(1))v+=(x-v)*2/(n+1);return v}\nfunction atr(a,i,n=14){return mean(a.slice(i-n+1,i+1).map((x,k)=>{let p=a[i-n+k][4];return Math.max(x[2]-x[3],Math.abs(x[2]-p),Math.abs(x[3]-p))}))}\nfunction piv(a,i,look=100){let p=[];for(let j=Math.max(2,i-look);j<=i-2;j++){let z=a[j],ns=[a[j-2],a[j-1],a[j+1],a[j+2]];if(ns.every(x=>x[2]<z[2]))p.push({v:z[2],kind:\"H\",age:i-j});if(ns.every(x=>x[3]>z[3]))p.push({v:z[3],kind:\"L\",age:i-j})}return p}\nfunction regime(a,i){if(i<48)return 0;let c=a.slice(i-47,i+1).map(x=>x[4]),f=ema(c,10),s=ema(c,26),A=atr(a,i),p=piv(a,i,32),hs=p.filter(x=>x.kind===\"H\").slice(-2),ls=p.filter(x=>x.kind===\"L\").slice(-2);let structure=hs.length===2&&ls.length===2?(hs[1].v>hs[0].v&&ls[1].v>ls[0].v?1:hs[1].v<hs[0].v&&ls[1].v<ls[0].v?-1:0):0;return f-s>.30*A&&c.at(-1)>s&&structure!==-1?1:s-f>.30*A&&c.at(-1)<s&&structure!==1?-1:0}\nfunction corr(a,b,i){let x=[],y=[];for(let j=i-71;j<=i;j++){x.push(Math.log(a[j][4]/a[j-1][4]));y.push(Math.log(b[j]/b[j-1]))}let m=mean(x),n=mean(y),v=mean(y.map(z=>(z-n)**2)),u=mean(x.map(z=>(z-m)**2)),co=mean(x.map((z,j)=>(z-m)*(y[j]-n)));return [co/Math.sqrt(u*v||1),co/(v||1)]}\nfunction clusters(p,A){let out=[];for(const x of p.sort((a,b)=>a.v-b.v)){let z=out.at(-1);if(z&&Math.abs(x.v-z.v)<=.30*A){z.sum+=x.v*x.w;z.w+=x.w;z.v=z.sum/z.w;z.n++;z.lo=Math.min(z.lo,x.v);z.hi=Math.max(z.hi,x.v)}else out.push({v:x.v,sum:x.v*x.w,w:x.w,n:1,lo:x.v,hi:x.v})}return out}\nfunction btcState(a){let h=agg(a,4),f=agg(a,16);return {close:h.map(x=>x[4]),reg:f.map((x,i)=>regime(f,i))}}\nfunction build(a,b){let h=agg(a,4),f=agg(a,16),hour=h.map((x,i)=>{let k=Math.floor((i+1)/4)-1;if(i<200||k<48)return null;let A=atr(h,i),r=regime(f,k),br=b.reg[k],p=x[4],[co,beta]=corr(h,b.close,i),rs=Math.log(p/h[i-12][4])-beta*Math.log(b.close[i]/b.close[i-12]);let rel=co>=.65?\"parallel\":Math.abs(co)<.4?\"divergent\":\"mixed\";\nlet eff=rel===\"parallel\"?br:r;if(rel===\"parallel\"&&r!==0&&br!==0&&r!==br)return null;if(rel===\"divergent\"&&eff&&eff*rs<0)return null;\nlet pts=[...piv(h,i,96).map(z=>({...z,w:1})),...piv(f,k,45).map(z=>({...z,w:3}))];let zones=clusters(pts,A);let old=h.slice(i-24,i);let top=Math.max(...old.map(z=>z[2])),bot=Math.min(...old.map(z=>z[3]));let body=(p-x[1])/A,span=x[2]-x[3],lowW=span?(Math.min(p,x[1])-x[3])/span:0,highW=span?(x[2]-Math.max(p,x[1]))/span:0;let e9=ema(h.slice(i-35,i+1).map(z=>z[4]),9);let vol=x[6]/Math.max(1,med(old.map(z=>z[6])));let candidates=[];\nfor(let d of [1,-1]){if(eff&&d!==eff)continue;let levels=zones.filter(z=>d*(p-z.v)>0&&d*(p-z.v)<1.6*A).sort((a,b)=>d*(b.v-a.v));let z=levels[0];if(!z)continue;let edge=d>0?x[3]:x[2],wick=d>0?lowW:highW;let swept=d*(edge-z.v)<0&&d*(p-z.v)>0;let touch=Math.abs(edge-z.v)/A;let trend=eff!==0;let outer=d>0?bot:top;let inRange=Math.abs(z.v-outer)<1.2*A&&top-bot>2.2*A;if(!trend&&!inRange)continue;let slope=d*(p-e9);if(trend&&slope<-.65*A)continue;if(d*body<-.10)continue;\ncandidates.push({d,eff,br,r,rel,rs,A,z,edge,wick,swept,touch,vol,zones,score:45+Math.min(18,z.w*3)+Math.min(15,wick*25)+Math.min(12,vol*4)+8*(swept)+5*(rel===\"divergent\"&&d*rs>0),setup:trend?\"trend-retest\":\"range-sweep\"})}return candidates});return hour}\nfunction run(a,b,c,lo,hi){let h=build(a,b),tr=[],alerts=[];let last=-1,al=-100;for(let i=Math.max(lo,804);i<hi-100;i++){let x=a[i],A=atr(a,i);let prior=a.slice(i-48,i),vol=x[6]/Math.max(1,med(prior.map(z=>z[6]))),cnt=x[7]/Math.max(1,med(prior.map(z=>z[7]))),buy=x[8]/Math.max(1,x[6]);if(i-al>=16&&vol>=3&&cnt>=2&&Math.abs(buy-.5)>=.12){alerts.push({t:i,d:buy>.5?1:-1,vol,cnt,buy});al=i}\nif(i<=last)continue;let k=Math.floor((i+1)/4)-1;if(k<0||!h[k])continue;let since=i-(k*4+3);if(since<0||since>3)continue;let z=h[k].filter(z=>z.vol>=c.vol&&z.touch<=c.touch&&z.wick>=c.wick&&(z.eff!==0||z.swept||z.wick>=.45)).sort((a,b)=>b.score-a.score)[0];if(!z)continue;let d=z.d,p=x[4];if(d*(p-x[1])<=.06*A||d*(p-a[i-1][4])<0||d*(p-z.z.v)<=0||d*(p-z.z.v)>1.25*z.A)continue;let e=a[i+1][1];if(Math.abs(e-p)>.6*A)continue;let sl=(d>0?Math.min(z.z.lo,z.edge):Math.max(z.z.hi,z.edge))-d*.2*z.A;let risk=d*(e-sl);if(risk<=.35*A||risk/e>.04)continue;\nlet opp=z.zones.filter(y=>d*(y.v-e)>0&&y.w>=2).sort((a,b)=>d*(a.v-b.v));let target=opp[0];if(!target)continue;let tp=(d>0?target.lo:target.hi)-d*.1*z.A;let reward=d*(tp-e);if(reward/risk<c.rr||reward/e<.0035)continue;\nlet j=i+1,out=null,why=\"TIME\";for(;j<=Math.min(i+96,hi-1);j++){let y=a[j];if(d*(y[1]-sl)<=0){out=y[1];why=\"SL\";break}if(d*(y[1]-tp)>=0){out=tp;why=\"TP\";break}if(d*((d>0?y[3]:y[2])-sl)<=0){out=sl;why=\"SL\";break}if(d*((d>0?y[2]:y[3])-tp)>=0){out=tp;why=\"TP\";break}}if(out===null){j--;out=a[j][4]}let net=d*(out*(1-d*.0002)-e*(1+d*.0002))/e-.0005*(1+out/e);tr.push({t:i+1,j,d,reg:z.eff,btc:z.br,rel:z.rel,score:Math.round(z.score),net,risk:risk/e+.0014,why,vol:Math.round(vol*100)/100});last=j}\nreturn {tr,alerts}}\nfunction analyze(s,a,b){let train=[],hold=[];for(let c of CONFIG){train.push(run(a,b,c,0,CUT));hold.push(run(a,b,c,CUT,N))}return {s,n:a.length,train,hold}}\nfunction stat(a){let w=a.filter(x=>x.net>0).length,n=a.length;return {n,w,win:n?100*w/n:null,meanNet:n?100*mean(a.map(x=>x.net)):null}}\nfunction portfolio(a){let sorted=a.sort((a,b)=>a.t-b.t||b.score-a.score),open=[],cash=1,peak=1,dd=0,done=[];function settle(t){open.sort((a,b)=>a.j-b.j);while(open.length&&open[0].j<t){let x=open.shift();cash+=x.alloc*x.net;peak=Math.max(peak,cash);dd=Math.max(dd,(peak-cash)/peak);done.push(x)}}for(let x of sorted){settle(x.t);if(open.length>=4||open.some(y=>y.s===x.s))continue;let alloc=Math.min(.25*cash,.005*cash/x.risk,Math.max(0,cash-open.reduce((s,y)=>s+y.alloc,0)));if(alloc<=0)continue;open.push({...x,alloc})}settle(Infinity);return {...stat(done),ret:100*(cash-1),ddClosed:100*dd,daysWithSignals:new Set(done.map(x=>Math.floor(x.t/96))).size,avgDaily:done.length/30}}\nfunction summarize(rows){let regs=[1,0,-1],picks=regs.map(reg=>{let x=CONFIG.map((c,k)=>{let tr=rows.flatMap(r=>r.train[k].tr.filter(x=>x.reg===reg));let st=stat(tr);return {k,c,...st}}).filter(x=>x.n>=20&&x.meanNet>0).sort((a,b)=>b.win-a.win||b.meanNet-a.meanNet);return {reg,pick:x[0]??null}});let test=[];for(let {reg,pick} of picks){if(pick)for(let r of rows)test.push(...r.hold[pick.k].tr.filter(x=>x.reg===reg).map(x=>({...x,s:r.s})))}return {picks,hold:stat(test),portfolio:portfolio(test),groups:Object.fromEntries([\"parallel\",\"mixed\",\"divergent\"].map(g=>[g,stat(test.filter(x=>x.rel===g))])),regimes:regs.map(reg=>({reg,...stat(test.filter(x=>x.reg===reg))})),alerts:rows.reduce((n,r)=>n+r.hold[0].alerts.length,0),coins:rows.map(x=>x.s)}}\n// V18 conditional filter, closed 15m bars, no look-ahead.\nfunction flow(a,i,d){const z=a[i],w=a.slice(i-15,i+1),v=a.slice(i-47,i+1),prev=a.slice(i-48,i);\nconst sum=(x,k)=>x.reduce((s,z)=>s+z[k],0);\nconst delta=x=>(2*x[8]-x[6]);\nconst cvd=w.reduce((s,x)=>s+delta(x),0)/Math.max(1,sum(w,6));\nconst short=w.slice(-4).reduce((s,x)=>s+delta(x),0)/Math.max(1,sum(w.slice(-4),6));\nconst vwap=sum(v,6)/Math.max(1e-12,sum(v,5));\nconst relvol=z[6]/Math.max(1,med(prev.map(x=>x[6])));\nconst trades=z[7]/Math.max(1,med(prev.map(x=>x[7])));\nconst A=atr(a,i),p=z[4],old=a.slice(i-12,i-1);\nconst bos=d>0?p>Math.max(...old.map(x=>x[2])):p<Math.min(...old.map(x=>x[3]));\nconst align=d*(p-vwap)>0;\nconst cvdOk=d*cvd>0&&d*short>.015;\nconst absorb=d*short<-.025&&d*(z[4]-z[1])>.15*A;\nconst lo=Math.min(...v.map(x=>x[3])),hi=Math.max(...v.map(x=>x[2])),bins=Array(16).fill(0);\nfor(const x of v){const k=Math.min(15,Math.max(0,Math.floor(16*((x[2]+x[3]+x[4])/3-lo)/Math.max(1e-12,hi-lo))));bins[k]+=x[6]}\nconst poc=lo+(bins.indexOf(Math.max(...bins))+.5)*(hi-lo)/16;\nreturn {cvd,short,vwap,relvol,trades,bos,align,cvdOk,absorb,poc,nearPoc:Math.abs(p-poc)<A,distance:d*(p-vwap)/A};}\nconst FILTERS=[{name:\"CVD\",pass:(f,t)=>f.cvdOk},{name:\"CVD+VWAP\",pass:(f,t)=>f.cvdOk&&f.align},{name:\"CVD+volume\",pass:(f,t)=>f.cvdOk&&f.relvol>=1.25},{name:\"BOS+flow\",pass:(f,t)=>f.bos&&f.cvdOk},{name:\"absorption\",pass:(f,t)=>f.absorb&&t.reg===0},{name:\"regime flow\",pass:(f,t)=>t.reg===0?f.absorb||f.cvdOk&&f.distance<1.5:f.cvdOk&&f.align},{name:\"volume profile proxy\",pass:(f,t)=>f.cvdOk&&!f.nearPoc&&f.relvol>=1},{name:\"volume+trades\",pass:(f,t)=>f.relvol>=1.5&&f.trades>=1.2}];\nfunction enrich(a,r){return {s:r.s,train:r.train.map(y=>y.tr.map(t=>({...t,f:flow(a,t.t-1,t.d)}))),hold:r.hold.map(y=>y.tr.map(t=>({...t,f:flow(a,t.t-1,t.d)})))}}\nfunction live(a,b){let i=a.length-1,x=a[i],p=x[4],A=atr(a,i),h=build(a,b),k=Math.floor((i+1)/4)-1,c=CONFIG[3];let z=(h[k]||[]).filter(z=>z.vol>=c.vol&&z.touch<=c.touch&&z.wick>=c.wick&&(z.eff!==0||z.swept||z.wick>=.45)).sort((a,b)=>b.score-a.score)[0];let f=flow(a,i,x[4]>=x[1]?1:-1),v=a.slice(i-48,i),buy=x[8]/Math.max(1,x[6]);let alert=f.relvol>=3&&f.trades>=2&&Math.abs(buy-.5)>=.12;let base={alert,volume:f.relvol,trades:f.trades,buy,price:p,time:x[0]+Q,btc:b.reg[Math.floor((i+1)/16)-1]??0};if(!z)return base;let d=z.d;f=flow(a,i,d);if(d*(p-x[1])<=.06*A||d*(p-a[i-1][4])<0||d*(p-z.z.v)<=0||d*(p-z.z.v)>1.25*z.A)return base;let sl=(d>0?Math.min(z.z.lo,z.edge):Math.max(z.z.hi,z.edge))-d*.2*z.A,risk=d*(p-sl);if(risk<=.35*A||risk/p>.04)return base;let opp=z.zones.filter(y=>d*(y.v-p)>0&&y.w>=2).sort((a,b)=>d*(a.v-b.v));if(!opp.length)return base;let tp=(d>0?opp[0].lo:opp[0].hi)-d*.1*z.A,reward=d*(tp-p);if(reward/risk<c.rr||reward/p<.0035)return base;let t={reg:z.eff,d};let passed=FILTERS.filter(filt=>filt.pass(f,t)).map(x=>x.name);return {...base,candidate:{d,reg:z.eff,rel:z.rel,entry:p,sl,tp,rr:reward/risk,cvd:f.cvd,vwap:f.vwap,poc:f.poc,filters:passed,score:Math.round(z.score),qualified:passed.includes(\"regime flow\")}}}\n\n// V18.1: character-first experimental router, closed candles only.\nfunction adaptiveContext(a,btc){return {a,h:agg(a,4),f:agg(a,16),b:btcState(btc)}}\nfunction adaptiveAt(ctx,i){\n const {a,h,f,b}=ctx,x=a[i],p=x[4],A=atr(a,i),k=Math.floor((i+1)/4)-1,j=Math.floor((i+1)/16)-1;\n if(k<200||j<48)return null;\n const ch=h[k],AH=atr(h,k),br=b.reg[j],cr=regime(f,j),[co,beta]=corr(h,b.close,k),rs=Math.log(ch[4]/h[k-12][4])-beta*Math.log(b.close[k]/b.close[k-12]);\n const rel=co>=.65?\"parallel\":co<=-.4?\"inverse\":Math.abs(co)<.4?\"divergent\":\"mixed\";\n const flow0=flow(a,i,1),buy=x[8]/Math.max(1,x[6]);\n const alert=flow0.relvol>=3&&flow0.trades>=2&&Math.abs(buy-.5)>=.12;\n const base={price:p,time:x[0]+Q,btc:br,coin:cr,rel,correlation:co,relative:rs,volume:flow0.relvol,trades:flow0.trades,buy,alert,character:\"BELİRSİZ\",reason:\"Piyasa yönü teyit edilmedi\"};\n if(!Number.isFinite(A)||A<=0||!Number.isFinite(AH)||AH<=0)return base;\n if(rel===\"parallel\"&&br!==0&&cr!==br)return {...base,reason:\"BTC ve coin yapısı uyuşmuyor\"};\n const eff=cr,character=eff===1?\"YÜKSELİŞ\":eff===-1?\"DÜŞÜŞ\":\"YATAY\";\n const regimeBase={...base,character,reg:eff,reason:\"Yapısal giriş bekleniyor\"};\n const hh=h.slice(k-24,k),top=Math.max(...hh.map(z=>z[2])),bot=Math.min(...hh.map(z=>z[3]));\n const zones=clusters([...piv(h,k,96).map(z=>({...z,w:1})),...piv(f,j,45).map(z=>({...z,w:3}))],AH);\n const e9=ema(h.slice(k-35,k+1).map(z=>z[4]),9),e21=ema(h.slice(k-47,k+1).map(z=>z[4]),21);\n const hourVol=ch[6]/Math.max(1,med(hh.map(z=>z[6])));\n const recent=a.slice(i-3,i+1),low=Math.min(...recent.map(z=>z[3])),high=Math.max(...recent.map(z=>z[2]));\n const old=a.slice(i-12,i-2),oldH=Math.max(...old.map(z=>z[2])),oldL=Math.min(...old.map(z=>z[3]));\n const candidates=[];\n for(const d of eff?[eff]:[1,-1]){\n   if(rel===\"divergent\"&&eff&&d*rs<0)continue;\n   const ff=flow(a,i,d),body=d*(p-x[1]),edge=d>0?low:high,he=d>0?ch[3]:ch[2];\n   if(body<.06*A||d*(p-a[i-1][4])<0)continue;\n   const supports=zones.filter(z=>d*(p-z.v)>0&&d*(p-z.v)<=1.35*AH).sort((a,b)=>d*(b.v-a.v));\n   let z=supports.find(z=>Math.abs(edge-z.v)<=.55*AH&&Math.abs(he-z.v)<=1.0*AH);\n   if(!z)continue;\n   let method=\"\";\n   if(eff!==0){\n     if(d*(e9-e21)<-.1*AH||d*(ch[4]-e21)<-.4*AH||hourVol<.9||!ff.cvdOk||!ff.align)continue;\n     const reclaim=d*(edge-z.v)<=.35*AH&&d*(p-z.v)>.08*A;\n     const retest=d*(p-(d>0?oldH:oldL))>0||d*(p-ch[4])>=.05*A;\n     if(!reclaim||!retest)continue;\n     method=d>0?\"Destek retesti LONG\":\"Direnç retesti SHORT\";\n   }else{\n     const outer=d>0?bot:top;\n     if(top-bot<2.5*AH||Math.abs(z.v-outer)>1.1*AH||d*(edge-z.v)>=0||d*(p-z.v)<=.08*A)continue;\n     if(!(ff.absorb||ff.cvdOk)||ff.distance>1.8||hourVol<.8)continue;\n     method=d>0?\"Yatay dip süpürmesi LONG\":\"Yatay tepe süpürmesi SHORT\";\n   }\n   const sl=(d>0?Math.min(z.lo,edge,he):Math.max(z.hi,edge,he))-d*.18*AH;\n   const risk=d*(p-sl);if(risk<.5*A||risk/p>.04)continue;\n   const opp=zones.filter(y=>y.w>=2&&d*(y.v-p)>0).sort((a,b)=>d*(a.v-b.v));\n   if(!opp.length)continue;\n   const tp=(d>0?opp[0].lo:opp[0].hi)-d*.1*AH,reward=d*(tp-p);\n   if(reward/risk<(eff===0?.8:1)||reward/p<.004)continue;\n   candidates.push({d,reg:eff,rel,entry:p,sl,tp,rr:reward/risk,cvd:ff.cvd,vwap:ff.vwap,method,qualified:true,score:Math.min(100,Math.round(45+Math.min(20,z.w*4)+Math.min(15,hourVol*5)+12*Number(ff.cvdOk)+8*Number(ff.absorb))),filters:[ff.cvdOk?\"CVD teyidi\":\"Emilim\",ff.align?\"VWAP yön uyumu\":\"VWAP dönüş bölgesi\"]})\n }\n const c=candidates.sort((a,b)=>b.score-a.score||b.rr-a.rr)[0];\n return c?{...regimeBase,candidate:c,reason:c.method}:regimeBase\n}\nfunction adaptiveLive(a,btc){return adaptiveAt(adaptiveContext(a,btc),a.length-1)}\nfunction adaptiveReplay(a,btc,cut){const ctx=adaptiveContext(a,btc),tr=[];let last=-1,alerts=0;for(let i=Math.max(804,cut);i<a.length-97;i++){const r=adaptiveAt(ctx,i);if(!r)continue;if(r.alert)alerts++;if(i<=last||!r.candidate)continue;const c=r.candidate,d=c.d,e=a[i+1][1],risk=d*(e-c.sl),reward=d*(c.tp-e);if(risk<=0||reward<=0||reward/risk<(c.reg===0?.8:1)||Math.abs(e-c.entry)>.6*atr(a,i))continue;let j=i+1,out=null,why=\"TIME\";for(;j<=i+96;j++){const x=a[j];if(d*(x[1]-c.sl)<=0){out=x[1];why=\"SL\";break}if(d*(x[1]-c.tp)>=0){out=c.tp;why=\"TP\";break}if(d*((d>0?x[3]:x[2])-c.sl)<=0){out=c.sl;why=\"SL\";break}if(d*((d>0?x[2]:x[3])-c.tp)>=0){out=c.tp;why=\"TP\";break}}if(out===null){j--;out=a[j][4]}let net=d*(out*(1-d*.0002)-e*(1+d*.0002))/e-.0005*(1+out/e);tr.push({t:a[i+1][0],end:a[j][0]+Q,reg:c.reg,rel:c.rel,net,risk:risk/e+.0014,why,score:c.score});last=j}return {tr,alerts}}\nreturn {Q,N,START,END,SPLIT,CONFIG,load,btcState,analyze,summarize,flow,FILTERS,enrich,live,adaptiveLive,adaptiveReplay};})();const syms=['NEAR','AVAX','XRP','SUI','SOL','BNB','TRX','LINK','ETH','DOGE'].map(s=>s+'USDT'), el=x=>document.getElementById(x),pct=x=>(100*x).toFixed(2)+'%',num=x=>Number(x).toPrecision(6);let busy=false;\nfunction row(s,r,oi){let c=r.candidate,section=document.createElement('section'),h=document.createElement('h3');h.textContent=s+(r.alert?' ⚡ ANİ HACİM':'')+(c?.qualified?' · TEST ADAYI':'');section.append(h);let status=document.createElement('p');const labels={'parallel':'Paralel','divergent':'Ayrışan','mixed':'Karma','inverse':'Ters korelasyon'};status.textContent='Karakter: '+r.character+' · Coin 4H: '+['DÜŞÜŞ','YATAY','YÜKSELİŞ'][r.coin+1]+' · BTC 4H: '+['DÜŞÜŞ','YATAY','YÜKSELİŞ'][r.btc+1]+' · '+labels[r.rel]+' ('+r.correlation.toFixed(2)+') · '+r.reason;section.append(status);let p=document.createElement('p');p.textContent='Fiyat '+num(r.price)+' · Hacim '+r.volume.toFixed(2)+'x · İşlem adedi '+r.trades.toFixed(2)+'x · Agresif alım '+pct(r.buy)+' · OI 1H '+(oi==null?'veri yok':pct(oi));section.append(p);if(c){let a=document.createElement('p');a.textContent=(c.d>0?'LONG':'SHORT')+' · '+['DÜŞÜŞ','YATAY','YÜKSELİŞ'][c.reg+1]+' · BTC '+c.rel+' · Referans '+num(c.entry)+' · TP '+num(c.tp)+' · SL '+num(c.sl)+' · R/R '+c.rr.toFixed(2)+' · CVD '+pct(c.cvd)+' · VWAP '+num(c.vwap)+' · '+(c.filters.join(', ')||'Akış teyidi yok');section.append(a)}else{let a=document.createElement('small');a.textContent='Uygun giriş yok — izle';section.append(a)}el('rows').append(section)}\nasync function load(s,cut){let r=await fetch('/v18/api?symbol='+s+'&cutoff='+cut,{cache:'no-store'});if(!r.ok)throw Error(s+' HTTP '+r.status);let j=await r.json();if(j.error)throw Error(j.error);return j}\nasync function scan(){if(busy)return;busy=true;el('go').disabled=true;el('rows').replaceChildren();let n=0,qual=0,alerts=0,errors=0;try{let cut=Math.floor(Date.now()/900000)*900000;el('status').textContent='BTC verisi okunuyor';let b=await load('BTCUSDT',cut);for(let s of syms){el('status').textContent=s+' · '+n+'/10';try{let a=await load(s,cut);let r=E.adaptiveLive(a.bars,b.bars);if(!r)throw Error('Isınma verisi yetersiz');row(s,r,a.oi);n++;qual+=Number(!!r.candidate?.qualified);alerts+=Number(r.alert)}catch(e){errors++;let p=document.createElement('p');p.textContent=s+' · '+e.message;el('rows').append(p)}}el('status').textContent=n+'/10 değerlendirildi · '+qual+' deneysel aday · '+alerts+' hacim uyarısı · '+errors+' eksik · '+new Date(cut).toLocaleString()+(Date.now()-cut>=900000?' · Yeni mum oluştu; yeniden tarayın':'')}catch(e){el('status').textContent=e.message}finally{busy=false;el('go').disabled=false}}\nel('go').onclick=scan;scan();setInterval(scan,900000);</script></html>"
def v18_market_data(path):
    from urllib.parse import urlsplit,parse_qs
    q=parse_qs(urlsplit(path).query)
    s=q.get("symbol",[""])[0]
    now=v4.now();step=900000
    if s not in V18_SYMBOLS:raise ValueError("Geçersiz sembol")
    cutoff=int(q.get("cutoff",[str(now//step*step)])[0])
    if cutoff%step or cutoff>now//step*step or cutoff<now//step*step-2*step:raise ValueError("Veri zamanı eski; yeniden tara")
    start=cutoff//(16*step)*(16*step)-896*step
    limit=(cutoff-start)//step
    raw=market.get("/fapi/v1/klines?"+urlencode(dict(symbol=s,interval="15m",startTime=start,endTime=cutoff-1,limit=limit)))
    bars=[[int(x[0]),*map(float,x[1:6]),float(x[7]),float(x[8]),float(x[10])] for x in raw if start<=int(x[0])<cutoff]
    if len(bars)!=limit or any(x[0]!=start+i*step or x[3]<=0 or not all(math.isfinite(z) for z in x) for i,x in enumerate(bars)):raise RuntimeError("Eksik kapanmış mum verisi")
    oi=None
    if s!="BTCUSDT":
        try:
            z=market.get("/futures/data/openInterestHist?"+urlencode(dict(symbol=s,period="1h",limit=3)))
            z=sorted((x for x in z if int(x["timestamp"])<=cutoff),key=lambda x:int(x["timestamp"]))
            if len(z)>=2 and cutoff-int(z[-1]["timestamp"])<=2*H and int(z[-1]["timestamp"])-int(z[-2]["timestamp"])==H and float(z[-2]["sumOpenInterest"])>0:
                oi=float(z[-1]["sumOpenInterest"])/float(z[-2]["sumOpenInterest"])-1
                if not math.isfinite(oi):oi=None
        except Exception:pass
    return dict(symbol=s,bars=bars,oi=oi,cutoff=cutoff)

class CombinedHandler(signal_lab.LabRoutes,v4.Handler):
    def _pump_route(self, method):
        path=v4.route(self.path)
        if path not in ("/pump","/pump/api/radar","/pump/api/scan"):return False
        old=self.path
        try:
            self.path={"/pump":"/","/pump/api/radar":"/api/radar","/pump/api/scan":"/api/scan"}[path]
            if path=="/pump" and method in ("GET","HEAD"):
                page=pump.PAGE.replace("'/api/radar'","'/pump/api/radar'").replace("'/api/scan'","'/pump/api/scan'").encode()
                pump.Handler.send(self,page,"text/html; charset=utf-8",head=method=="HEAD")
            elif path=="/pump/api/radar" and method in ("GET","HEAD"):
                with pump.LOCK:data=dict(pump.STATE)
                data["performance"]=pump.perf()
                data["market_data"]=market.status()
                pump.Handler.send(self,json.dumps(data,allow_nan=False).encode(),"application/json",head=method=="HEAD")
            elif path=="/pump/api/scan" and method=="POST":
                pump.Handler.do_POST(self)
            else:self.send_error(405)
        finally:self.path=old
        return True
    def send(self,*args,**kwargs):return pump.Handler.send(self,*args,**kwargs)
    def do_GET(self):
        if v4.route(self.path) in ("/signal-lab","/signal-lab/","/signal-lab/api/state"):return self.lab_get()
        if v4.route(self.path)=="/v18/adaptive":
            return self.send(V181_PAGE.encode(),"text/html; charset=utf-8")
        if v4.route(self.path)=="/v18":
            return self.send(V18_PAGE.encode(),"text/html; charset=utf-8")
        if v4.route(self.path)=="/v18/api":
            try:data=v18_market_data(self.path)
            except Exception as exc:data={"error":str(exc)[:200]}
            return self.send(json.dumps(data,allow_nan=False).encode(),"application/json")
        if v4.route(self.path)=="/performance":
            return self.send(CURRENT_PERF_PAGE.encode(),"text/html; charset=utf-8")
        if v4.route(self.path)=="/performance/archive":
            return self.send(v4.PERF_PAGE.encode(),"text/html; charset=utf-8")
        if v4.route(self.path)=="/api/dashboard":
            return self.send(json.dumps(dashboard(),allow_nan=False).encode(),"application/json")
        if v4.route(self.path)=="/api/market-health":
            return self.send(json.dumps(market.status()).encode(),"application/json")
        if not self._pump_route("GET"):super().do_GET()
    def do_HEAD(self):
        if v4.route(self.path) in ("/signal-lab","/signal-lab/","/signal-lab/api/state"):return self.lab_head()
        if not self._pump_route("HEAD"):super().do_HEAD()
    def do_POST(self):
        if v4.route(self.path) in ("/signal-lab/api/scan","/signal-lab/api/track","/signal-lab/api/close"):return self.lab_post()
        if not self._pump_route("POST"):super().do_POST()

def replay_saved_signals():
    """Read-only cached-candle replay of the previous revision's closed signal cohort."""
    import sqlite3, collections, bisect
    try:
        prior="V16.5-STRUCTURE-RISK-LAB"
        with sqlite3.connect("file:"+os.path.abspath(v4.DB)+"?mode=ro",uri=True,timeout=20) as db:
            old=db.execute("SELECT p.s,p.t,p.d,p.entry,p.sl,p.tp1,p.tp2,p.status,p.pnl FROM paper p JOIN revisions r ON r.s=p.s AND r.t=p.t WHERE r.revision=? AND p.status IN ('STOP','TP2','TIME') ORDER BY p.t,p.s",(prior,)).fetchall()
            if not old:
                print("V166_REPLAY "+json.dumps(dict(error="no previous closed cohort")),flush=True);return
            min_h=(min(x[1] for x in old)-Q)//H*H-240*H
            hmap=collections.defaultdict(dict)
            for sym,t,o,h,l,c,v in db.execute("SELECT s,t,o,h,l,c,v FROM bars WHERE t>=?",(min_h,)):
                hmap[sym][t]=(t,o,h,l,c,v)
        cache=os.path.join(os.environ.get("CETO_MARKET_DIR","data"),"market.sqlite")
        def convert(raw):
            b=json.loads(raw);return (int(b[0]),float(b[1]),float(b[2]),float(b[3]),float(b[4]),float(b[7]))
        with sqlite3.connect("file:"+os.path.abspath(cache)+"?mode=ro",uri=True,timeout=20) as db:
            for sym,t,raw in db.execute("SELECT s,t,row FROM candles WHERE i='1h' AND t>=?",(min_h,)):
                hmap[sym][t]=convert(raw)
            # Use only cached, actually closed candles; do not fetch or alter production state.
            hlist={sym:sorted(rows.values()) for sym,rows in hmap.items()}
            del hmap
            hours={}
            qs={}
            min_q=min(x[1] for x in old)-41*Q
            end_q=v4.now()//Q*Q
            def qdata(sym):
                if sym not in qs:
                    qs[sym]=[convert(raw) for raw, in db.execute("SELECT row FROM candles WHERE s=? AND i='15m' AND t>=? AND t<? ORDER BY t",(sym,min_q,end_q))]
                return qs[sym]
            def context(cut):
                if cut not in hours:
                    ff={}
                    for sym,rows in hlist.items():
                        i=bisect.bisect_left(rows,(cut,))
                        f=features(rows[max(0,i-240):i],cut)
                        if f:ff[sym]=f
                    btc=ff.get("BTCUSDT")
                    # Coverage is against symbols with cached hourly bars, not a reconstructed historical listing.
                    ctx=market_context(btc,[f for sym,f in ff.items() if sym!="BTCUSDT"],max(1,len(hlist)-1))
                    hours[cut]=(ff,btc,ctx)
                return hours[cut]
            def sim(r,t,rows):
                d,e,sl,p1,p2=(r[k] for k in ("d","entry","sl","tp1","tp2"))
                hit=False;opened=False;pnl=0.;expected=t
                def gain(px,share):return CAP*share*(d*(px*(1-d*SLIP)-e*(1+d*SLIP))/e-FEE*(1+px/e))
                for ts,o,h,l,c,v in rows:
                    if ts<t:continue
                    if ts!=expected:return "GAP",None
                    expected+=Q;entered=False
                    if not opened:
                        if ts>=t+H:return "EXPIRED",0.
                        touched=l<=e<=h
                        if d*(o-p2)>=0 or (not touched and d*((h if d>0 else l)-p2)>=0):return "MISSED",0.
                        if d*(o-sl)<=0 or (not touched and d*((l if d>0 else h)-sl)<=0):return "INVALID_SL",0.
                        if not touched:continue
                        opened=True;entered=True
                    eff=e if hit else sl
                    if (l<=eff if d>0 else h>=eff):
                        return "STOP",pnl+gain(min(o,eff) if d>0 else max(o,eff),.5 if hit else 1)
                    if not hit and not entered and (h>=p1 if d>0 else l<=p1):
                        pnl+=gain(p1,.5);hit=True
                    if hit and (h>=p2 if d>0 else l<=p2):return "TP2",pnl+gain(p2,.5)
                    if ts>=t+72*H:return "TIME",pnl+gain(c,.5 if hit else 1)
                return "OPEN_OR_INCOMPLETE",None
            def stats(pnls):
                w=sum(x>0 for x in pnls);l=sum(x<0 for x in pnls)
                pos=sum(x for x in pnls if x>0);neg=-sum(x for x in pnls if x<0)
                return dict(n=len(pnls),wins=w,losses=l,win_rate=round(100*w/len(pnls),2) if pnls else None,net=round(sum(pnls),2),pf=round(pos/neg,3) if neg else None)
            rejects=collections.Counter();outcomes=collections.Counter();old_eval=[];old_selected=[];new_closed=[];old_paired=[];new_evaluable=[];old_evaluable=[];by_side=collections.defaultdict(list);accepted=0;eligible_batches=collections.defaultdict(list)
            for sym,t,d,e,sl,p1,p2,status,pnl in old:
                quarter=t-Q;cut=quarter//H*H
                ff,btc,ctx=context(cut)
                if not ctx or sym not in ff:rejects["missing_hourly_or_breadth"]+=1;continue
                qrows=qdata(sym);brows=qdata("BTCUSDT")
                def prior40(rows):
                    i=bisect.bisect_left(rows,(quarter,));return rows[max(0,i-40):i]
                q=prior40(qrows);bq=prior40(brows)
                if any(len(z)!=40 or z[-1][0]!=quarter-Q or any(y[0]-x[0]!=Q for x,y in zip(z,z[1:])) for z in (q,bq)):
                    rejects["missing_15m_input"]+=1;continue
                old_eval.append(pnl)
                # Historical ticker at exact decision second was not recorded; use last closed 15m close.
                reason={}
                r=dual_candidate(sym,ff[sym],q,btc,q[-1][4],cut,ctx,quarter,reason,bq=bq)
                if not r:
                    rejects["gate_rejected"]+=1;new_evaluable.append(0.);old_evaluable.append(pnl);continue
                if r["d"]!=d:
                    rejects["direction_changed"]+=1;new_evaluable.append(0.);old_evaluable.append(pnl);continue
                eligible_batches[t].append((r,pnl,qrows))
            for t,batch in sorted(eligible_batches.items()):
                for i,(r,pnl,qrows) in enumerate(sorted(batch,key=lambda z:(-z[0]["score"],z[0]["symbol"]))):
                    if i>=MAX_NEW_PER_SCAN:
                        rejects["quota"]+=1;new_evaluable.append(0.);old_evaluable.append(pnl);continue
                    accepted+=1;old_selected.append(pnl)
                    status,new=sim(r,t,qrows);outcomes[status]+=1
                    if new is None:continue
                    new_evaluable.append(new);old_evaluable.append(pnl)
                    if status in ("STOP","TP2","TIME"):
                        new_closed.append(new);old_paired.append(pnl);by_side["LONG" if r["d"]>0 else "SHORT"].append(new)
            print("V166_REPLAY "+json.dumps(dict(cohort=prior,from_ms=min(x[1] for x in old),to_ms=max(x[1] for x in old),old_all=stats([x[-1] for x in old]),old_input_covered=stats(old_eval),old_same_accepted=stats(old_selected),accepted=accepted,new_closed=stats(new_closed),old_paired_closed=stats(old_paired),old_comparable_net=round(sum(old_evaluable),2),new_comparable_net=round(sum(new_evaluable),2),comparable_n=len(old_evaluable),rejections=dict(rejects),outcomes=dict(outcomes),sides={k:stats(v) for k,v in by_side.items()},method="cached closed candles; last closed 15m close proxy; old closed signals only; reconstructed breadth; no funding; quota applied to old cohort"),ensure_ascii=False),flush=True)
    except Exception as exc:
        print("V166_REPLAY "+json.dumps(dict(error=str(exc))),flush=True)



def portfolio_lab():
    """Independent read-only full cached-universe replay, no live signal changes."""
    import sqlite3, collections, bisect, gc
    try:
        end=v4.now()//H*H
        start=end-168*H
        cache=os.path.join(os.environ.get("CETO_MARKET_DIR","data"),"market.sqlite")
        def cv(raw):
            b=json.loads(raw);return (int(b[0]),float(b[1]),float(b[2]),float(b[3]),float(b[4]),float(b[7]))
        hm=collections.defaultdict(dict)
        with sqlite3.connect("file:"+os.path.abspath(v4.DB)+"?mode=ro",uri=True,timeout=20) as db:
            for sym,t,o,h,l,c,v in db.execute("SELECT s,t,o,h,l,c,v FROM bars WHERE t>=? AND t<?",(start-240*H,end)):
                hm[sym][t]=(t,o,h,l,c,v)
        with sqlite3.connect("file:"+os.path.abspath(cache)+"?mode=ro",uri=True,timeout=20) as db:
            for sym,t,raw in db.execute("SELECT s,t,row FROM candles WHERE i='1h' AND t>=? AND t<?",(start-240*H,end)):
                hm[sym][t]=cv(raw)
            qm=collections.defaultdict(dict)
            for sym,t,raw in db.execute("SELECT s,t,row FROM candles WHERE i='15m' AND t>=? AND t<?",(start-40*Q,end)):
                qm[sym][t]=cv(raw)
        hs={sym:sorted(x.values()) for sym,x in hm.items()};del hm;gc.collect()
        universe=sorted(set(hs)&set(qm))
        if "BTCUSDT" not in universe:raise ValueError("BTC missing")
        # Three prespecified candidates, identical portfolio rules; no leverage, no funding.
        models=("A_BASE","D_ALIGNED","E_REVERSAL","F_RELATIVE")
        def setup(model,sym,f,q,btc,bq,ctx,cut):
            c=q[-1][4];A=f["A"];qa=atr(q)
            if min(c,A,qa)<=0:return None
            if model=="A_BASE":
                return candidate(sym,f,q,btc,c,cut,ctx,cut,bq=bq)
            cl=[x[4] for x in q];e9=ema(cl,9);e21=ema(cl,21);last=q[-1]
            d=1 if e9>e21 else -1
            if model in ("D_ALIGNED","E_REVERSAL","F_RELATIVE"):
                bc=[x[4] for x in bq];be9=ema(bc,9);be21=ema(bc,21)
                vol=last[5]/max(1e-12,mean([x[5] for x in q[-21:-1]]))
                def pct(x,n):return 100*(x[-1]/x[-1-n]-1)
                body=abs(last[4]-last[1]);span=last[2]-last[3]
                if span<=0 or body/span<.25 or body>1.5*qa or vol<1.1:return None
                if (last[2]-c if d>0 else c-last[3])/span>.4:return None
                if d*(c-e9)<=0 or d*(c-e9)>1.15*qa or d*(c-last[1])<=0:return None
                if model=="D_ALIGNED":
                    if ctx["direction"]!=d or f["d"]!=d or d*(be9-be21)<=0 or d*(f["c"]-f["e"])<=0:return None
                    z=entry_setup(q,d,A)
                    if not z or z[0]!="Pullback":return None
                    entry=z[1]
                    if d*(c-cl[-9])<.5*qa:return None
                elif model=="E_REVERSAL":
                    # A completed failed breakdown/breakout followed by a reclaim, not a blind countertrend.
                    if ctx["direction"]==-d or d*(be9-be21)<0:return None
                    old=q[-25:-5]
                    level=min(x[3] for x in old) if d>0 else max(x[2] for x in old)
                    swept=min(x[3] for x in q[-5:-1]) if d>0 else max(x[2] for x in q[-5:-1])
                    if d*(swept-level)>-.15*qa or not .05*qa<d*(c-level)<1.0*qa:return None
                    if d*(c-cl[-2])<.2*qa:return None
                    entry=level
                else:
                    if ctx["direction"]==-d or d*(be9-be21)<0:return None
                    if d*pct(cl,8)<.35 or d*pct(cl,16)<.6 or d*(pct(cl,8)-pct(bc,8))<.35 or d*(pct(cl,16)-pct(bc,16))<.6:return None
                    if f["fast"] not in (d,0) or d*(c-f["e"])>1.3*A:return None
                    z=entry_setup(q,d,A)
                    if not z:return None
                    entry=z[1]
                sl=structural_stop(entry,d,A,qa,f["a"],q)
                if sl is None:return None
                risk=abs(entry-sl)
                if not .006<=risk/entry<=.04 or risk<.75*A:return None
                p1=entry+d*1.5*risk;p2=entry+d*6*risk
                if min(p1,p2)<=0:return None
                room=d*((f["hi"] if d>0 else f["lo"])-entry)
                if model!="F_RELATIVE" and room<1.5*risk:return None
                r=dict(symbol=sym,d=d,entry=entry,sl=sl,tp1=p1,tp2=p2,score=round(60+min(18,vol*6)+min(12,max(0,6*d*(pct(cl,8)-pct(bc,8))))),entry_qa=qa)
                return r if entry_fresh(r,c) else None
            gate=final_direction(f,btc,ctx,d,q,bq)
            if not gate or d*(c-cl[-9])<.35*qa or d*(c-e9)<=0:return None
            vol=last[5]/max(1e-12,mean([x[5] for x in q[-21:-1]]))
            if model=="B_PULLBACK":
                z=entry_setup(q,d,A)
                if not z:return None
                _,entry,_,_,score=z
                if vol<1.05 or d*(c-f["e"])>1.5*A:return None
            else:
                level=(max(x[2] for x in q[-21:-1]) if d>0 else min(x[3] for x in q[-21:-1]))
                if not .08*qa<=d*(c-level)<=.8*qa or vol<1.5:return None
                if d*(c-last[1])<.25*qa or d*(c-e9)>2*qa:return None
                entry=level;score=30
            sl=structural_stop(entry,d,A,qa,f["a"],q)
            if sl is None:return None
            risk=abs(entry-sl)
            if risk<.75*A or not .004<=risk/entry<=.045:return None
            p1=entry+d*1.5*risk;p2=entry+d*3*risk
            if min(p1,p2)<=0:return None
            # Pullbacks require room to first target; breakouts may have no nearby historical ceiling.
            if model=="B_PULLBACK" and d*((f["hi"] if d>0 else f["lo"])-entry)<1.5*risk:return None
            r=dict(symbol=sym,d=d,entry=entry,sl=sl,tp1=p1,tp2=p2,score=round(score+gate[1]+min(20,10*vol)+min(10,10*d*(c-cl[-9])/A)),entry_qa=qa)
            if not entry_fresh(r,c):return None
            return r
        # Generate signals only from data available at each hourly decision.
        signals={m:{} for m in models};coverage=[]
        for cut in range(start,end,H):
            ff={}
            for sym in universe:
                rows=hs[sym];i=bisect.bisect_left(rows,(cut,))
                f=features(rows[max(0,i-240):i],cut)
                if f:ff[sym]=f
            btc=ff.get("BTCUSDT")
            ctx=market_context(btc,[f for sym,f in ff.items() if sym!="BTCUSDT"],max(1,len(universe)-1))
            if not ctx:continue
            def prev(sym):
                rows=qm[sym];q=[rows.get(t) for t in range(cut-40*Q,cut,Q)]
                return q if all(q) else None
            bq=prev("BTCUSDT")
            if not bq:continue
            qvalid=0
            for sym,f in ff.items():
                q=prev(sym)
                if not q:continue
                qvalid+=1
                for m in models:
                    r=setup(m,sym,f,q,btc,bq,ctx,cut)
                    if r:signals[m].setdefault(cut+Q,[]).append(r)
            # If <75% of cached universe has detailed inputs this decision is unusable.
            if qvalid<.75*len(universe):
                for m in models:signals[m].pop(cut+Q,None)
                continue
            coverage.append((cut,qvalid))
        def run(model,lo,hi):
            cash=1.;active={};done=[];peak=1.;dd=0.;gaps=0;expired=0;skipped=0;filled=0
            def ret(p,px):
                d=p["d"];e=p["entry"]
                return d*(px*(1-d*SLIP)-e*(1+d*SLIP))/e-FEE*(1+px/e)
            def eq():
                return cash+sum(p["nom"]*(1+p["real"]+(p["left"]*ret(p,p["mark"]) if p["open"] else 0)) for p in active.values())
            def close(sym,px=None):
                nonlocal cash
                p=active.pop(sym)
                if not p["open"]:cash+=p["nom"];return
                if px is not None:p["real"]+=p["left"]*ret(p,px)
                profit=p["nom"]*p["real"];cash+=p["nom"]+profit
                done.append(profit)
            for t in range(lo,hi,Q):
                # Orders are placed before this candle, based only on earlier closed candles.
                batch=sorted(signals[model].get(t,[]),key=lambda x:(-x["score"],x["symbol"]))[:3]
                for r in batch:
                    sym=r["symbol"]
                    if len(active)>=4 or sym in active:skipped+=1;continue
                    nom=min(cash,.25*eq(),.005*eq()/max(.0001,abs(ret(r,r["sl"]))))
                    if nom<=1e-9:continue
                    cash-=nom;active[sym]=dict(r,nom=nom,open=False,real=0.,left=1.,mark=r["entry"],since=t,trail=r["sl"])
                for sym,p in list(active.items()):
                    row=qm[sym].get(t)
                    if row is None:
                        gaps+=1
                        # Do not pretend missing candles are successful; conservative stop for open exposure.
                        close(sym,p["trail"] if p["open"] else None);continue
                    ts,o,h,l,c,v=row;d=p["d"];e=p["entry"];sl=p["trail"];p1=p["tp1"];p2=p["tp2"];entered=False
                    if not p["open"]:
                        if t>=p["since"]+H:expired+=1;close(sym);continue
                        touched=l<=e<=h
                        if d*(o-p2)>=0 or d*(o-sl)<=0 or (not touched and (d*((h if d>0 else l)-p2)>=0 or d*((l if d>0 else h)-sl)<=0)):
                            expired+=1;close(sym);continue
                        if not touched:continue
                        p["open"]=True;entered=True;filled+=1
                    p["mark"]=c
                    if (l<=sl if d>0 else h>=sl):
                        close(sym,min(o,sl) if d>0 else max(o,sl));continue
                    if p["left"]==1 and not entered and (h>=p1 if d>0 else l<=p1):
                        p["real"]+=.5*ret(p,p1);p["left"]=.5;p["trail"]=e
                    if p["left"]<1 and (h>=p2 if d>0 else l<=p2):
                        close(sym,p2);continue
                    if model!="A_BASE" and p["open"] and not entered:
                        # Exit early only after a confirmed loss of short-term momentum, with no future candle.
                        last8=[qm[sym].get(t-j*Q) for j in range(7,-1,-1)]
                        if all(last8) and t>=p["since"]+4*Q and p["left"]==1:
                            cc=[x[4] for x in last8]
                            if d*(c-ema(cc,5))<-.3*p["entry_qa"] and d*(c-e)<0:
                                close(sym,c);continue
                    if model!="A_BASE" and p["left"]<1:
                        # Stop updated at candle close, active next candle only.
                        recent=[qm[sym].get(t-j*Q) for j in range(1,5)]
                        if all(recent):
                            swing=min(x[3] for x in recent) if d>0 else max(x[2] for x in recent)
                            proposed=swing-d*.2*abs(e-p["sl"])
                            if d*(c-proposed)>0 and d*(proposed-p["trail"])>0:p["trail"]=proposed
                    if t>=p["since"]+72*H:close(sym,c)
                value=eq();peak=max(peak,value);dd=max(dd,(peak-value)/peak)
            # Liquidate at last observable mark, disclose boundary exits.
            boundary=sum(p["open"] for p in active.values())
            for sym,p in list(active.items()):close(sym,p["mark"] if p["open"] else None)
            wins=sum(x>0 for x in done);losses=sum(x<0 for x in done);pos=sum(x for x in done if x>0);neg=-sum(x for x in done if x<0)
            return dict(return_pct=round(100*(cash-1),3),max_drawdown_pct=round(100*dd,3),trades=len(done),wins=wins,losses=losses,win_rate=round(100*wins/len(done),2) if done else None,pf=round(pos/neg,3) if neg else None,gaps=gaps,expired=expired,capacity_skips=skipped,boundary_exits=boundary)
        split=end-24*H
        out={m:dict(first=run(m,start,split),holdout=run(m,split,end),whole=run(m,start,end),signals=sum(map(len,signals[m].values()))) for m in models}
        print("PORTFOLIO_LAB2 "+json.dumps(dict(from_ms=start,to_ms=end,split_ms=split,cached_universe=len(universe),hours_covered=len(coverage),first_hours=sum(t<split for t,n in coverage),holdout_hours=sum(t>=split for t,n in coverage),min_detail=min((n for t,n in coverage),default=0),models=out,assumptions="100% starting capital; 4 positions max; 3 candidates per hour; each 25% equity max and 0.5% modeled initial risk; 1x; fees and slippage included; no funding; closed candles; forced liquidation at boundaries; exploratory reused data; no live strategy changes"),ensure_ascii=False),flush=True)
    except Exception as exc:
        import traceback
        print("PORTFOLIO_LAB2 "+json.dumps(dict(error=str(exc),trace=traceback.format_exc())),flush=True)


if __name__=="__main__":
    if "--self-test" in sys.argv:
        selftest();pump.selftest();market.selftest()
        assert v4.route("/pump/api/scan?x=1")=="/pump/api/scan"
    else:
        v4.PAGE=v4.PAGE.replace('</h1>','</h1><p><a href="/v18">V18 Akış Laboratuvarı (deneysel) →</a></p>',1)
        v4.PAGE=v4.PAGE.replace("</h1>",'</h1><p><a href="/signal-lab">Signal Lab · 1D / 4H → 15M / 30M / 1H</a></p>',1)
        init();pump.init();market.install(v4)
        signal_lab.start_monitor()
        print("F1 F2 F3 INDEPENDENT PAPER ACTIVE; no real orders",flush=True)
        threading.Thread(target=collector,daemon=True).start()
        threading.Thread(target=pump.worker,daemon=True).start()
        v4.ThreadingHTTPServer(("0.0.0.0",int(os.getenv("PORT","10000"))),CombinedHandler).serve_forever()
