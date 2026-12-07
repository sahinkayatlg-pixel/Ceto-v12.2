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
REVISION='V5.2-SL-LAB'
RISK=4.0
CAP=250.0
REGIME={"kind":"neutral","label":"Belirsiz / yatay","cutoff":0}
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
    return dict(a=a,c=c,e=e,e50=e50,f20=f20,d=d,A=A,vol=a[-1][5]/max(1e-12,mean([b[5] for b in a[-21:-1]])),slope=f20-ema(f[:-3],20),lo=min(b[3] for b in a[-24:]),hi=max(b[2] for b in a[-24:]))
def regime(f):
    if not f:return 0
    d=f["d"]
    return d if d and d*(f["c"]-f["e"])>=0 and d*f["slope"]>=.15*f["A"] and abs(f["e"]-f["e50"])>=.35*f["A"] else 0
def stop_geometry(entry,d,A,qa,base_risk,a,q,engine):
    if d not in (-1,1) or min(entry,A,qa,base_risk)<=0:return None
    tp1=entry+d*1.5*base_risk;tp2=entry+d*2.5*base_risk
    structure=a[-5:] if engine=="Pullback" else q[-4:]
    buffer=max(.20*A,.35*qa)
    swing=min(b[3] for b in structure)-buffer if d>0 else max(b[2] for b in structure)+buffer
    distance=max(base_risk*STOP_MULT,MIN_STOP_ATR*A,d*(entry-swing))
    sl=entry-d*distance
    if min(sl,tp1,tp2)<=0 or distance/entry>MAX_STOP_PCT:return None
    if 2*base_risk/distance<MIN_GROSS_RR:return None
    return sl,tp1,tp2

def candidate(s,f,q,btc,live,cutoff,adaptive=False):
    if not f or not btc or len(q)<40:return None
    q=q[-40:]
    if q[-1][0]!=cutoff-Q or any(y[0]-x[0]!=Q for x,y in zip(q,q[1:])):return None
    a,c,e,e50,f20,d,A,vol,slope,lo,hi=(f[k] for k in ("a","c","e","e50","f20","d","A","vol","slope","lo","hi"))
    if not d or live<=0:return None
    m=regime(btc)
    threshold=82
    if m!=d:
        if not adaptive:return None
        # BTC is a risk/quality filter, not a global on/off switch.
        relative=100*d*(c/a[-25][4]-btc["c"]/btc["a"][-25][4])
        counter=bool(m)
        if relative<(3 if counter else 2) or vol<(1.3 if counter else 1.1):return None
        threshold=90 if counter else 86
    entry=max(c,e-.3*A) if d<0 else min(c,e+.3*A)
    sl=max(entry+1.1*A,max(b[2] for b in a[-5:])+.15*A) if d<0 else min(entry-1.1*A,min(b[3] for b in a[-5:])-.15*A)
    risk=abs(entry-sl);room=(entry-lo)/risk if d<0 else (hi-entry)/risk
    pull=abs(entry-c)/A;dist=d*(c-e)/A
    score=round(max(0,min(100,50+(10 if d*(c-e50)>0 else -10)+(8 if d*(c-f20)>0 else -8)+min(10,max(-8,d*slope/A*4))+(5 if vol>=1.1 else 2 if vol>=.7 else -3)+min(10,room*5)+(7 if pull<=.7 else 3 if pull<=1.5 else -3 if pull<=2.5 else -12)+(5 if -.5<=dist<=2 else -8 if dist>3 else 0)+(3 if d<0 else -3)-(12 if risk/entry>.08 else 5 if risk/entry>.045 else 0))))
    qc=[b[4] for b in q];qe=ema(qc,9);qe21=ema(qc,21);last=q[-1];prev=q[-2];qa=atr(q)
    if not qa or d*(qe-qe21)<=0 or d*(last[4]-last[1])<=0 or d*(last[4]-qe)<=0 or dist>2:return None
    if d*(prev[4]-qe)<=qa*.35 and d*(last[4]-prev[4])>0:
        engine="Pullback";entry=c
        sl=min(entry-1.1*A,min(b[3] for b in q[-8:])-.15*qa) if d>0 else max(entry+1.1*A,max(b[2] for b in q[-8:])+.15*qa)
    else:
        prevs=q[-13:-1];level=max(b[2] for b in prevs) if d>0 else min(b[3] for b in prevs)
        if d*(c-level)<=0 or last[5]<1.2*mean([b[5] for b in q[-21:-1]]):return None
        engine="Breakout";entry=level;sl=entry-d*1.1*A
    risk=abs(entry-sl);room=(hi-entry)/risk if d>0 else (entry-lo)/risk
    score=score-(3 if d<0 else -3)
    if score<threshold or not .003<=risk/entry<=.045 or abs(entry-c)/c>.01 or abs(entry-c)>A or (engine=="Pullback" and room<1):return None
    if abs(entry-live)/live>.01 or abs(entry-live)>A:return None
    geometry=stop_geometry(entry,d,A,qa,risk,a,q,engine)
    if geometry is None:return None
    sl,tp1,tp2=geometry
    return dict(symbol=s,d=d,score=score,entry=entry,sl=sl,tp1=tp1,tp2=tp2,engine=engine,cutoff=cutoff,price=live,market_regime=m,entry_atr=A)
def init():
    v4.init()
    with v4.db() as c:
        c.execute("CREATE TABLE IF NOT EXISTS metadata(s TEXT,t INTEGER,engine TEXT,regime TEXT,nom REAL,PRIMARY KEY(s,t))")
        c.execute("CREATE TABLE IF NOT EXISTS revisions(s TEXT,t INTEGER,revision TEXT NOT NULL,PRIMARY KEY(s,t))")
        c.execute("CREATE TABLE IF NOT EXISTS audit(s TEXT,t INTEGER,d INTEGER,tp1 REAL,tp2 REAL,last INTEGER,deadline INTEGER,one INTEGER DEFAULT 0,two INTEGER DEFAULT 0,done INTEGER DEFAULT 0,PRIMARY KEY(s,t))")
def nominal(entry,sl,d=None):
    if d is None:d=1 if sl<entry else -1
    loss=-d*(sl*(1-d*SLIP)-entry*(1+d*SLIP))/entry+FEE*(1+sl/entry)
    return min(CAP,RISK/loss)
def add(r,eligible):
    with v4.LOCK,v4.db() as c:
        cur=c.execute("INSERT OR IGNORE INTO paper(s,t,d,entry,sl,tp1,tp2,score,status,last) VALUES(?,?,?,?,?,?,?,?,?,?)",(r["symbol"],eligible,r["d"],r["entry"],r["sl"],r["tp1"],r["tp2"],r["score"],"WAIT",eligible-Q))
        if cur.rowcount:
            c.execute("INSERT INTO revisions VALUES(?,?,?)",(r["symbol"],eligible,REVISION))
            c.execute("INSERT INTO metadata VALUES(?,?,?,?,?)",(r["symbol"],eligible,r["engine"],{1:"UP",-1:"DOWN",0:"NEUTRAL"}[r.get("market_regime",r["d"])],nominal(r["entry"],r["sl"])))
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
            nom=saved[0] if saved else min(CAP,RISK*e/abs(e-sl))
            def gain(px,share):return nom*share*(d*(px*(1-d*SLIP)-e*(1+d*SLIP))/e-FEE*(1+px/e))
            for ts,o,h,l,close,vol in rows:
                if ts<=last:continue
                if ts!=last+Q:break
                last=ts;entered=False
                if status=="WAIT":
                    if ts>=t+6*H:status="EXPIRED";break
                    touched=l<=e<=h
                    if d*(o-tp2)>=0 or (not touched and d*((h if d>0 else l)-tp2)>=0):status="MISSED";break
                    if d*(o-sl)<=0 or (not touched and d*((l if d>0 else h)-sl)<=0):status="INVALID_SL";break
                    if not touched:continue
                    status="OPEN";entered=True
                effective=e if hit else sl
                if l<=effective if d>0 else h>=effective:
                    pnl+=gain(min(o,effective) if d>0 else max(o,effective),.5 if hit else 1);status="STOP"
                    if not hit:c.execute("INSERT OR IGNORE INTO audit(s,t,d,tp1,tp2,last,deadline) VALUES(?,?,?,?,?,?,?)",(s,t,d,tp1,tp2,ts,t+72*H))
                    break
                if not hit and not entered and (h>=tp1 if d>0 else l<=tp1):
                    pnl+=gain(tp1,.5);hit=1
                if hit and (h>=tp2 if d>0 else l<=tp2):
                    pnl+=gain(tp2,.5);status="TP2";break
                if ts>=t+72*H:
                    pnl+=gain(close,.5 if hit else 1);status="TIME";break
            c.execute("UPDATE paper SET status=?,last=?,hit=?,pnl=? WHERE s=? AND t=?",(status,last,hit,pnl,s,t))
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
    out.update(nominal=CAP,target_risk=RISK,stop_multiplier=STOP_MULT,regime=dict(REGIME))
    return out
def fixed():
    out=ORIGINAL_FIXED()
    with v4.db() as c:
        for r in out["active"]+out["recent"]:
            a=c.execute("SELECT engine,nom FROM metadata WHERE s=? AND t=?",(r["symbol"],r["eligible_at"])).fetchone()
            if a:r.update(engine=a[0],nominal=a[1],effective_sl=r["entry"] if r["hit"] else r["sl"])
    return out
def scan_universe(universe,tick):
    volumes={x["symbol"]:float(x["quoteVolume"]) for x in tick if x["symbol"] in universe}
    return sorted(universe,key=lambda s:(-volumes.get(s,0),s))

def groups(symbols):
    return [symbols[i::8] for i in range(8)]

def collector():
    universe=set();last_hour=None;universe_hour=None
    while True:
        with v4.SCAN_LOCK:
            manual=v4.SCAN_REQUESTED;v4.SCAN_REQUESTED=False;v4.SCAN_EVENT.clear()
        try:
            now=v4.now();cutoff=now//H*H;qc=now//Q*Q
            if not universe or universe_hour!=cutoff:
                ex=v4.get("/fapi/v1/exchangeInfo")
                universe={x["symbol"] for x in ex["symbols"] if x["status"]=="TRADING" and x["quoteAsset"]=="USDT" and x["contractType"]=="PERPETUAL" and x.get("underlyingType")=="COIN"}
                universe_hour=cutoff
            tick=[x for x in v4.get("/fapi/v1/ticker/24hr") if x["symbol"] in universe]
            prices={x["symbol"]:float(x["lastPrice"]) for x in tick}
            with v4.LOCK:
                v4.PRICES.clear();v4.PRICES.update(prices)
            with v4.db() as c:
                track=c.execute("SELECT s,min(last) FROM (SELECT s,last FROM paper WHERE status IN ('WAIT','OPEN') UNION ALL SELECT s,last FROM audit WHERE done=0) GROUP BY s").fetchall()
            for s,last in track:
                if s in universe and last+Q<qc:
                    rows=fetchbars(s,"15m",min(1500,(qc-last-Q)//Q),qc,last+Q)
                    advance(s,rows);time.sleep(.15)
            scan=manual or last_hour!=cutoff
            if scan:
                with v4.SCAN_LOCK:v4.SCAN_STATUS.update(status="running",message="V5.2 adayları taranıyor…",new=0)
                def load(s):
                    a=v4.history(s)
                    if len(a)<205 or a[-1][0]!=cutoff-H or any(y[0]-x[0]!=H for x,y in zip(a,a[1:])):
                        a=fetchbars(s,"1h",240,cutoff);v4.store(s,a);time.sleep(.2)
                    return features(a,cutoff)
                btc=load("BTCUSDT");d=regime(btc)
                REGIME.update(kind="up" if d>0 else "down" if d<0 else "neutral",label="Yükseliş · LONG öncelikli" if d>0 else "Düşüş · SHORT öncelikli" if d<0 else "Yatay · İki yönlü seçici tarama",cutoff=cutoff)
                symbols=scan_universe(universe,tick)
                candidates=[];covered=0;attempted=0;missing=0;detail=0
                v4.STATE.update(universe=len(universe),covered=0,selected=len(symbols),attempted=0,missing=0,detail=0,market=dict(REGIME))
                if not btc:raise RuntimeError("BTC geçmişi eksik; sinyal üretilmedi")
                for g,group in enumerate(groups(symbols),1):
                    for s in group:
                        if v4.now()//H*H!=cutoff:raise RuntimeError("Saat değişti; yeni kapanışta yeniden taranacak")
                        f=load(s)
                        if not f or s not in prices:
                            missing+=1
                        elif not f["d"]:
                            covered+=1
                        else:
                            q=fetchbars(s,"15m",40,cutoff);time.sleep(.15)
                            if len(q)<40 or q[-1][0]!=cutoff-Q or any(y[0]-x[0]!=Q for x,y in zip(q,q[1:])):
                                missing+=1
                            else:
                                covered+=1;detail+=1
                                r=candidate(s,f,q,btc,prices[s],cutoff,adaptive=True)
                                if r:candidates.append(r)
                        attempted+=1
                        v4.STATE.update(covered=covered,attempted=attempted,missing=missing,detail=detail)
                        with v4.SCAN_LOCK:v4.SCAN_STATUS.update(message=f"Grup {g}/8 · {attempted}/{len(symbols)} incelendi · {missing} eksik veri")
                fresh_prices={x["symbol"]:float(x["lastPrice"]) for x in v4.get("/fapi/v1/ticker/24hr") if x["symbol"] in universe}
                with v4.LOCK:
                    v4.PRICES.clear();v4.PRICES.update(fresh_prices)
                candidates=[r for r in candidates if fresh_prices.get(r["symbol"],0)>0 and abs(r["entry"]-fresh_prices[r["symbol"]])/fresh_prices[r["symbol"]]<=.01 and abs(r["entry"]-fresh_prices[r["symbol"]])<=r["entry_atr"]]
                if v4.now()//H*H!=cutoff:raise RuntimeError("Saat değişti; tekrar taranacak")
                # No retroactive fills: earliest first complete quarter after scan.
                eligible=(v4.now()//Q+1)*Q
                new=0
                for r in sorted(candidates,key=lambda r:(-r["score"],r["symbol"])):
                    if new>=10:break
                    if add(r,eligible):new+=1
                last_hour=cutoff
                with v4.SCAN_LOCK:v4.SCAN_STATUS.update(status="done",message=f"{new} yeni sabit sanal sinyal · {covered}/{len(symbols)} değerlendirildi · {missing} eksik veri · {REGIME['label']}",last_scan=v4.now(),new=new)
                v4.STATE.update(covered=covered,selected=len(symbols),attempted=attempted,missing=missing,detail=detail)
            with v4.db() as c:c.execute("DELETE FROM bars WHERE t<?",(cutoff-260*H,))
            v4.STATE.update(phase="ready",universe=len(universe),updated=v4.now(),error="",market=dict(REGIME),ws=0)
        except Exception as e:
            v4.STATE.update(phase="degraded",error=str(e))
            with v4.SCAN_LOCK:v4.SCAN_STATUS.update(status="error",message=str(e))
            print("V5.2 LAB collector:",e,flush=True)
        v4.SCAN_EVENT.wait(90)
ORIGINAL_PERF=v4.performance
ORIGINAL_FIXED=v4.fixed_signals
v4.performance=performance
v4.fixed_signals=fixed
v4.PAGE=v4.PAGE.replace("Guardian V4","Guardian V5.2 SL LAB").replace("sonraki tam saatlik mumdan","sonraki tam 15 dakikalık mumdan").replace(" • Sabit sinyaller"," • ATR + piyasa yapısı stopu · 4 USDT hedef risk • Sabit sinyaller").replace("['SL',f(a.sl)]","['SL (etkin)',f(a.effective_sl??a.sl)],['Motor',a.engine||'—'],['Nominal',f(a.nominal)]").replace("+' · WS '+d.ws","+' · '+(d.market.label||'Piyasa bekleniyor')").replace("Giriş, yön, puan, TP ve SL değişmez.","Giriş, yön, puan ve TP değişmez; TP1 sonrası etkin SL girişe taşınır.")
v4.PAGE=v4.PAGE.replace(" · Detay '+d.covered+'/'+(d.selected||0)", " · İncelenen '+(d.attempted||0)+'/'+(d.selected||0)+' · Geçerli '+d.covered+' · Eksik '+(d.missing||0)+' · 15dk '+(d.detail||0)")
v4.PERF_PAGE=v4.PERF_PAGE.replace("Guardian Performans","Guardian V5.2 SL LAB Performans").replace("250 USDT nominal","250 USDT azami nominal · 4 USDT hedef risk").replace("let l=el('ledger');","append(g,'p','Stop sonrası TP1 / TP2: '+perf.stop_audit.tp1+' / '+perf.stop_audit.tp2+' | tamamlanan '+perf.stop_audit.complete+' | izlenen '+perf.stop_audit.pending);for(let [k,v] of Object.entries(perf.engines))append(g,'p',k+' | '+v.n+' işlem | '+v.wins+' kârlı | '+money(v.net));for(let [k,v] of Object.entries(perf.revisions))append(g,'p',k+' | '+v.n+' kapanan | '+v.wins+' kârlı | '+v.stops+' TP1 öncesi stop | '+money(v.net));let l=el('ledger');")
def selftest():
    import tempfile
    old=v4.DB
    try:
        with tempfile.TemporaryDirectory() as td:
            v4.DB=td+"/test.sqlite";init()
            t=H*100
            r=dict(symbol="TEST",d=1,entry=100,sl=95,tp1=106,tp2=110,score=90,engine="Pullback")
            assert add(r,t) and not add(r,t)
            assert 0<nominal(100,95)<80
            bars=[(0,100,100.5,99.5,100,1)]*5
            for d in (1,-1):
                result=stop_geometry(100,d,1,.3,1.1,bars,bars,"Breakout")
                assert result and abs(abs(100-result[0])-1.75)<1e-9
                assert abs(result[1]-(100+d*1.65))<1e-9
                assert abs(result[2]-(100+d*2.75))<1e-9
                sl=result[0];n=nominal(100,sl,d)
                loss=n*(-d*(sl*(1-d*SLIP)-100*(1+d*SLIP))/100+FEE*(1+sl/100))
                assert loss<=RISK+1e-9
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
    sample={f"S{i}" for i in range(519)}
    ordered=scan_universe(sample,[{"symbol":"S1","quoteVolume":"0.01"}])
    assert len(ordered)==519 and set(ordered)==sample
    parts=groups(ordered)
    assert len(parts)==8 and sum(map(len,parts))==519 and set(x for g in parts for x in g)==sample
    print("V5.2 LAB SELFTEST PASS; FULL UNIVERSE GROUPING PASS")
# Both engines share one market client and one rate limit, but keep separate ledgers.
import shared_market as market
import pump_radar_service as pump
class CombinedHandler(v4.Handler):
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
        if v4.route(self.path)=="/api/market-health":
            return self.send(json.dumps(market.status()).encode(),"application/json")
        if not self._pump_route("GET"):super().do_GET()
    def do_HEAD(self):
        if not self._pump_route("HEAD"):super().do_HEAD()
    def do_POST(self):
        if not self._pump_route("POST"):super().do_POST()
if __name__=="__main__":
    if "--self-test" in sys.argv:
        selftest();pump.selftest();market.selftest()
        assert v4.route("/pump/api/scan?x=1")=="/pump/api/scan"
    else:
        init();pump.init();market.install(v4)
        threading.Thread(target=collector,daemon=True).start()
        threading.Thread(target=pump.worker,daemon=True).start()
        v4.ThreadingHTTPServer(("0.0.0.0",int(os.getenv("PORT","10000"))),CombinedHandler).serve_forever()
