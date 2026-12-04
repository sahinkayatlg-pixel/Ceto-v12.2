"""Guardian V4: public market data only; experimental paper watchlist."""
import os, sys, json, time, math, sqlite3, threading, urllib.request, urllib.error
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
H=3600000
DB=os.getenv("CETO_DB","data/guardian_v4.sqlite")
LOCK=threading.RLock()
STATE={"phase":"starting","universe":0,"covered":0,"ws":0,"error":"","updated":0,"rows":[],"market":{}}
FEE=.0005
SLIP=.0002
def now(): return int(time.time()*1000)
def db():
    Path(DB).parent.mkdir(parents=True,exist_ok=True)
    c=sqlite3.connect(DB,timeout=30)
    c.execute("PRAGMA journal_mode=WAL")
    return c
def init():
    with db() as c:
        c.executescript("""CREATE TABLE IF NOT EXISTS bars(s TEXT,t INTEGER,o REAL,h REAL,l REAL,c REAL,v REAL,PRIMARY KEY(s,t));
        CREATE TABLE IF NOT EXISTS paper(s TEXT,t INTEGER,d INTEGER,entry REAL,sl REAL,tp1 REAL,tp2 REAL,score INTEGER,status TEXT,last INTEGER,hit INTEGER DEFAULT 0,pnl REAL DEFAULT 0,PRIMARY KEY(s,t));
        CREATE UNIQUE INDEX IF NOT EXISTS paper_active ON paper(s) WHERE status IN ('WAIT','OPEN');""")
def store(s,rows):
    with LOCK,db() as c:
        c.executemany("INSERT OR REPLACE INTO bars VALUES(?,?,?,?,?,?,?)",[(s,*r) for r in rows])
def history(s):
    with db() as c:
        return list(reversed(c.execute("SELECT t,o,h,l,c,v FROM bars WHERE s=? ORDER BY t DESC LIMIT 240",(s,)).fetchall()))
def ema(a,n):
    v=a[0]
    for x in a[1:]: v+=(x-v)*2/(n+1)
    return v
def evaluate(s,a,live,cutoff):
    a=[b for b in a if b[0]+H<=cutoff]
    if len(a)<205 or a[-1][0]!=cutoff-H or any(y[0]-x[0]!=H for x,y in zip(a,a[1:])): return None
    g={}
    for b in a:g.setdefault(b[0]//(4*H),[]).append(b)
    f=[v[-1][4] for v in g.values() if len(v)==4]
    if len(f)<50:return None
    h=[b[4] for b in a];c=h[-1];e=ema(h,20);e50=ema(h,50);f20=ema(f,20);f50=ema(f,50)
    d=-1 if e<e50 and f20<f50 else 1 if e>e50 and f20>f50 else 0
    atr=sum(max(b[2]-b[3],abs(b[2]-a[i-1][4]),abs(b[3]-a[i-1][4])) for i,b in enumerate(a) if i>=len(a)-14)/14
    if not d or atr<=0 or live<=0:return None
    vol=a[-1][5]/max(1e-12,sum(b[5] for b in a[-21:-1])/20)
    lo=min(b[3] for b in a[-24:]);hi=max(b[2] for b in a[-24:])
    entry=max(live,e-.3*atr) if d<0 else min(live,e+.3*atr)
    sl=max(entry+1.1*atr,max(b[2] for b in a[-5:])+.15*atr) if d<0 else min(entry-1.1*atr,min(b[3] for b in a[-5:])-.15*atr)
    risk=abs(entry-sl);room=(entry-lo)/risk if d<0 else (hi-entry)/risk
    pull=abs(entry-live)/atr;dist=d*(c-e)/atr;slope=d*(f20-ema(f[:-3],20))/atr
    score=round(max(0,min(100,50+(10 if d*(c-e50)>0 else -10)+(8 if d*(c-f20)>0 else -8)+min(10,max(-8,slope*4))+(5 if vol>=1.1 else 2 if vol>=.7 else -3)+min(10,room*5)+(7 if pull<=.7 else 3 if pull<=1.5 else -3 if pull<=2.5 else -12)+(5 if -.5<=dist<=2 else -8 if dist>3 else 0)+(3 if d<0 else -3)-(12 if risk/entry>.08 else 5 if risk/entry>.045 else 0))))
    tp1=entry+d*1.5*risk;tp2=entry+d*2.5*risk
    if min(entry,sl,tp1,tp2)<=0:return None
    return dict(symbol=s,side="SHORT" if d<0 else "LONG",d=d,score=score,price=live,entry=entry,sl=sl,tp1=tp1,tp2=tp2,risk_pct=100*risk/entry,room=room,wait_atr=pull,cutoff=cutoff)
def paper_add(r):
    # One active hypothesis per symbol. All fills are simulated, not orders.
    if r["score"]<85 or r["room"]<1 or r["risk_pct"]>4.5:return
    with LOCK,db() as c:
        c.execute("INSERT OR IGNORE INTO paper(s,t,d,entry,sl,tp1,tp2,score,status,last) VALUES(?,?,?,?,?,?,?,?,?,?)",(r["symbol"],r["cutoff"]+H,r["d"],r["entry"],r["sl"],r["tp1"],r["tp2"],r["score"],"WAIT",r["cutoff"]))
def paper_advance(s):
    a=history(s)
    with LOCK,db() as c:
        for row in c.execute("SELECT t,d,entry,sl,tp1,tp2,status,last,hit,pnl FROM paper WHERE s=? AND status IN ('WAIT','OPEN')",(s,)).fetchall():
            t,d,e,sl,tp1,tp2,status,last,hit,pnl=row
            def gain(px,share):return 250*share*(d*(px*(1-d*SLIP)-e*(1+d*SLIP))/e-FEE*(1+px/e))
            for b in a:
                ts,o,h,l,close,v=b
                if ts<=last:continue
                if ts!=last+H:status="GAP";break
                last=ts
                entered=False
                if status=="WAIT":
                    if ts>=t+12*H:status="EXPIRED";break
                    if not l<=e<=h:continue
                    status="OPEN";entered=True
                if (l<=sl if d>0 else h>=sl):
                    pnl+=gain(min(o,sl) if d>0 else max(o,sl),.5 if hit else 1);status="STOP";break
                if not hit and (h>=tp1 if d>0 else l<=tp1):
                    # Entry candle chronology unknown: do not credit favorable exit.
                    if entered:continue
                    pnl+=gain(tp1,.5);hit=1
                if hit and (h>=tp2 if d>0 else l<=tp2):
                    pnl+=gain(tp2,.5);status="TP2";break
                if ts>=t+72*H:
                    pnl+=gain(close,.5 if hit else 1);status="TIME";break
            c.execute("UPDATE paper SET status=?,last=?,hit=?,pnl=? WHERE s=? AND t=?",(status,last,hit,pnl,s,t))
def stats():
    with db() as c:
        rows=c.execute("SELECT status,COUNT(*),SUM(pnl),SUM(CASE WHEN pnl>0 THEN 1 ELSE 0 END) FROM paper GROUP BY status").fetchall()
    return {s:dict(n=n,pnl=round(p or 0,2),wins=w) for s,n,p,w in rows}
def performance():
    # last is the opening timestamp of the last processed hourly candle.
    with db() as c:
        raw=c.execute("SELECT s,t,d,entry,sl,tp1,tp2,score,status,last,hit,pnl FROM paper ORDER BY t DESC,s").fetchall()
    def summary(rows):
        closed=[r for r in rows if r[8] in ("STOP","TP2","TIME")]
        wins=[r for r in closed if r[11]>0]
        losses=[r for r in closed if r[11]<0]
        pos=sum(r[11] for r in wins);neg=-sum(r[11] for r in losses)
        return dict(signals=len(rows),waiting=sum(r[8]=="WAIT" for r in rows),open=sum(r[8]=="OPEN" for r in rows),expired=sum(r[8]=="EXPIRED" for r in rows),gap=sum(r[8]=="GAP" for r in rows),closed=len(closed),wins=len(wins),losses=len(losses),breakeven=len(closed)-len(wins)-len(losses),win_rate=round(100*len(wins)/len(closed),2) if closed else None,net=round(pos-neg,2),gross_profit=round(pos,2),gross_loss=round(neg,2),profit_factor=round(pos/neg,3) if neg else None,avg=round((pos-neg)/len(closed),2) if closed else None,tp1=sum(bool(r[10]) for r in closed),tp2=sum(r[8]=="TP2" for r in closed),stop=sum(r[8]=="STOP" for r in closed),stop_after_tp1=sum(r[8]=="STOP" and bool(r[10]) for r in closed),time_exit=sum(r[8]=="TIME" for r in closed))
    ts=now()
    periods={"all":summary(raw)}
    for days in (1,7,30):
        # Cohort by signal's scheduled eligibility, not by eventual outcome.
        periods[str(days)+"d"]=summary([r for r in raw if r[1]-H>=ts-days*24*H])
    sides={k:summary([r for r in raw if r[2]==d]) for k,d in (("LONG",1),("SHORT",-1))}
    bands={str(lo)+"-"+str(hi):summary([r for r in raw if lo<=r[7]<=hi]) for lo,hi in ((85,89),(90,94),(95,100))}
    keys=("symbol","eligible_at","direction","entry","sl","tp1","tp2","score","status","last_bar","tp1_hit","pnl")
    return dict(mode="PAPER_ONLY",nominal=250,fee=FEE,slippage=SLIP,funding_included=False,asof=ts,periods=periods,sides=sides,bands=bands,recent=[dict(zip(keys,r)) for r in raw[:100]])
COOLDOWN=0
def get(path):
    global COOLDOWN
    if time.time()<COOLDOWN:raise RuntimeError("REST cooldown active")
    try:
        with urllib.request.urlopen("https://fapi.binance.com"+path,timeout=15) as r:return json.load(r)
    except urllib.error.HTTPError as e:
        if e.code in (418,429):
            try: delay=float(e.headers.get("Retry-After","3600"))
            except ValueError:delay=3600
            COOLDOWN=time.time()+max(60,delay)
        raise
def ws_worker(symbols):
    import websocket
    delay=2
    while True:
        try:
            from urllib.parse import quote
            url="wss://fstream.binance.com/market/stream?streams="+"/".join(quote(s.lower(),safe="")+"@kline_1h" for s in symbols)
            def msg(ws,raw):
                try:
                    k=json.loads(raw).get("data",{}).get("k",{})
                    if k.get("x") and k.get("i")=="1h" and k.get("s") in symbols:
                        s=k["s"];store(s,[(k["t"],float(k["o"]),float(k["h"]),float(k["l"]),float(k["c"]),float(k["q"]))]);paper_advance(s)
                except Exception as exc: STATE["error"]=str(exc)
            def opened(ws):
                with LOCK:STATE["ws"]+=1
            def closed(ws,*args):
                with LOCK:STATE["ws"]=max(0,STATE["ws"]-1)
            app=websocket.WebSocketApp(url,on_message=msg,on_open=opened,on_close=closed,on_error=lambda ws,e:STATE.update(error=str(e)))
            app.run_forever(ping_interval=30,ping_timeout=10)
        except Exception as e:STATE["error"]=str(e)
        time.sleep(delay);delay=min(60,delay*2)
def collector():
    from urllib.parse import urlencode
    universe=set()
    while True:
        try:
            if not universe:
                ex=get("/fapi/v1/exchangeInfo")
                universe={x["symbol"] for x in ex["symbols"] if x["status"]=="TRADING" and x["quoteAsset"]=="USDT" and x["contractType"]=="PERPETUAL" and x.get("underlyingType")=="COIN"}
                STATE["universe"]=len(universe)
                syms=sorted(universe)
                for i in range(0,len(syms),80):threading.Thread(target=ws_worker,args=(syms[i:i+80],),daemon=True).start()
            tick=[x for x in get("/fapi/v1/ticker/24hr") if x["symbol"] in universe]
            STATE["market"]={"up":sum(float(x["priceChangePercent"])>0 for x in tick),"down":sum(float(x["priceChangePercent"])<0 for x in tick),"total":len(tick)}
            liquid=[x for x in tick if float(x["quoteVolume"])>=5e6]
            def pre(x):
                p=float(x["priceChangePercent"]);hi=float(x["highPrice"]);lo=float(x["lowPrice"]);loc=(float(x["lastPrice"])-lo)/max(1e-15,hi-lo)
                return 2*math.log10(float(x["quoteVolume"]))+.45*min(10,abs(p))+3*(1-loc if p<0 else loc)
            short=sorted((x for x in liquid if float(x["priceChangePercent"])<0),key=pre,reverse=True)[:28]
            long=sorted((x for x in liquid if float(x["priceChangePercent"])>0),key=pre,reverse=True)[:12]
            rows=[];covered=0;cutoff=now()//H*H
            for x in short+long:
                s=x["symbol"];a=history(s)
                if len(a)<205 or not a or a[-1][0]!=cutoff-H or any(y[0]-b[0]!=H for b,y in zip(a,a[1:])):
                    raw=get("/fapi/v1/klines?"+urlencode(dict(symbol=s,interval="1h",limit=240,endTime=cutoff-1)))
                    store(s,[(int(b[0]),float(b[1]),float(b[2]),float(b[3]),float(b[4]),float(b[7])) for b in raw if int(b[6])<cutoff]);a=history(s)
                    time.sleep(.45)
                if len(a)>=205 and a[-1][0]==cutoff-H and all(y[0]-b[0]==H for b,y in zip(a,a[1:])):covered+=1
                paper_advance(s)
                r=evaluate(s,a,float(x["lastPrice"]),cutoff)
                if r:rows.append(r)
            rows.sort(key=lambda r:(-r["score"],-r["room"],r["symbol"]))
            if now()//H*H==cutoff:
                for r in rows[:10]:paper_add(r)
            with db() as c:c.execute("DELETE FROM bars WHERE t<?",(cutoff-260*H,))
            with LOCK:STATE.update(phase="ready",covered=covered,selected=len(short+long),rows=rows[:10],updated=now(),error="")
        except Exception as e:
            STATE.update(phase="degraded",error=str(e))
            print("V4 collector:",e,flush=True)
        time.sleep(90)
PAGE="""<!doctype html><html lang="tr"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>ÇETO Guardian V4</title><style>body{font:16px system-ui;background:#101722;color:#e5edf7;margin:20px}h1{color:#73e2ba}section{padding:15px;background:#1c2839;border-radius:12px;margin:12px 0}table{width:100%;border-collapse:collapse;white-space:nowrap}td,th{text-align:right;padding:10px;border-bottom:1px solid #334155}td:first-child,th:first-child{text-align:left}.LONG{color:#73e2ba}.SHORT{color:#ff8989}small{color:#abb8cd}.scroll{overflow:auto}.metricgrid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:8px;margin:12px 0}.metricgrid div,.trade{background:#101722;border-radius:8px;padding:10px}.metricgrid b{display:block;font-size:20px;margin-top:4px}.trade{margin:8px 0;overflow-wrap:anywhere}select{background:#101722;color:#e5edf7;padding:8px;border:1px solid #64748b;border-radius:8px}h2{font-size:20px}h3{font-size:16px}</style><h1>🛡 ÇETO Guardian V4</h1><small>Deneysel • SANAL İŞLEM • Emir göndermez</small><section id="info">Veri bekleniyor</section><section class="scroll"><table><thead><tr><th>Coin</th><th>Yön</th><th>Puan</th><th>Fiyat</th><th>Giriş</th><th>SL</th><th>TP1</th><th>TP2</th><th>SL %</th></tr></thead><tbody id="rows"></tbody></table></section><section id="paper"></section><section><h2>Performans merkezi</h2><select id="period"><option value="all">Tüm kayıtlar</option><option value="1d">Son 24 saat</option><option value="7d">Son 7 gün</option><option value="30d">Son 30 gün</option></select><div id="metrics" class="metricgrid"></div><small>Yalnızca kapanan sanal işlemler başarı oranına dahil. Bekleyen, açık, süresi dolan ve eksik veri ayrı tutulur. 250 USDT nominal, ücret ve kayma tahmini dahil, fonlama hariç.</small><h3>Yön ve puan analizi (tüm kayıtlar)</h3><div id="groups"></div><h3>Son 100 kayıt</h3><div id="ledger"></div></section><script>const f=n=>Number(n).toPrecision(6);let perf=null;function block(parent,label,value){let b=document.createElement('div');let s=document.createElement('small');s.textContent=label;let n=document.createElement('b');n.textContent=value;b.append(s,n);parent.append(b)}const cash=n=>(n>0?'+':'')+Number(n).toFixed(2)+' try{let r=await fetch('/api/v4',{cache:'no-store'});let d=await r.json();perf=d.performance;renderPerf();let stale=!d.updated||Date.now()-d.updated>180000||d.phase!=='ready';document.getElementById('info').textContent=(stale?'VERİ ESKİ / BEKLE • ':'')+'Evren '+d.universe+' | Detay '+d.covered+'/'+(d.selected||0)+' | WS '+d.ws+' | Düşen '+(d.market.down||0)+' | Yükselen '+(d.market.up||0)+' | '+(d.error||'')+' | '+(d.updated?new Date(d.updated).toLocaleString():'');let body=document.getElementById('rows');body.replaceChildren();if(!stale)for(let a of d.rows){let tr=body.insertRow();for(let x of [a.symbol,a.side,a.score,f(a.price),f(a.entry),f(a.sl),f(a.tp1),f(a.tp2),a.risk_pct.toFixed(2)]){let td=tr.insertCell();td.textContent=x;if(x===a.side)td.className=x}}document.getElementById('paper').textContent='Sanal kayıtlar ($250 nominal, tahmini ücret/kayma): '+JSON.stringify(d.paper)+' | Fonlama dahil değil.'}catch(e){document.getElementById('info').textContent='Bağlantı hatası';document.getElementById('rows').replaceChildren()}}refresh();setInterval(refresh,10000)</script></html>"""
from urllib.parse import urlsplit
def route(path):
    return urlsplit(path).path.rstrip("/") or "/"
class Handler(BaseHTTPRequestHandler):
    def do_HEAD(self):
        self.respond(False)
    def do_GET(self):
        self.respond(True)
    def respond(self,body):
        path=route(self.path)
        if path=="/health":data=b'{"ok":true}';typ="application/json"
        elif path=="/api/v4":
            with LOCK:out=dict(STATE)
            out["paper"]=stats();out["performance"]=performance();data=json.dumps(out,allow_nan=False).encode();typ="application/json"
        elif path=="/api/performance":data=json.dumps(performance(),allow_nan=False).encode();typ="application/json"
        elif path=="/":data=PAGE.encode();typ="text/html; charset=utf-8"
        elif path=="/favicon.ico":
            self.send_response(204);self.end_headers();return
        else:self.send_error(404);return
        self.send_response(200);self.send_header("Content-Type",typ);self.send_header("Content-Length",str(len(data)));self.send_header("Cache-Control","no-store");self.end_headers()
        if body:self.wfile.write(data)
def selftest():
    assert route("/?utm_source=chatgpt.com")=="/"
    assert route("/api/v4/?x=1")=="/api/v4"
    assert route("/health?x=1")=="/health"
    cutoff=240*H
    a=[(i*H,200-i*.3,201-i*.3,199-i*.3,200-i*.3,1000) for i in range(240)]
    r=evaluate("TEST",a,128,cutoff)
    assert r and r["side"]=="SHORT" and r["sl"]>r["entry"]>r["tp1"]>r["tp2"]
    assert evaluate("TEST",a[:-2]+a[-1:],128,cutoff) is None
    assert evaluate("TEST",a,128,cutoff+H) is None
    import tempfile
    global DB
    old_db=DB
    try:
        with tempfile.TemporaryDirectory() as td:
            DB=str(Path(td)/"test.sqlite")
            init()
            assert performance()["periods"]["all"]["win_rate"] is None
            with db() as cn:
                for i,(st,p,hit) in enumerate((("TP2",10,1),("STOP",-5,0),("OPEN",2,1),("WAIT",0,0),("GAP",1,1),("EXPIRED",0,0))):
                    cn.execute("INSERT INTO paper VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",("TEST"+str(i),now(),1,100,95,107.5,112.5,95,st,now(),hit,p))
            m=performance()["periods"]["all"]
            assert m["closed"]==2 and m["win_rate"]==50 and m["net"]==5 and m["profit_factor"]==2 and m["tp1"]==1 and m["open"]==1 and m["gap"]==1
    finally:
        DB=old_db
    print("V4 SELFTEST PASS: performance accounting")
if __name__=="__main__":
    if "--self-test" in sys.argv:selftest()
    else:
        init();threading.Thread(target=collector,daemon=True).start()
        ThreadingHTTPServer(("0.0.0.0",int(os.getenv("PORT","10000"))),Handler).serve_forever()
;function renderPerf(){if(!perf)return;let m=perf.periods[document.getElementById('period').value],p=document.getElementById('metrics');p.replaceChildren();for(let [k,v] of [['Net gerçekleşen kâr',cash(m.net)],['Başarı oranı',m.win_rate===null?'Henüz yok':'%'+m.win_rate],['Kapanan',m.closed],['Kazanç / zarar',m.wins+' / '+m.losses],['Bekleyen / açık',m.waiting+' / '+m.open],['TP1 / TP2',m.tp1+' / '+m.tp2],['Stop / TP1 sonrası stop',m.stop+' / '+m.stop_after_tp1],['Süre doldu / veri eksik',m.expired+' / '+m.gap],['Kâr faktörü',m.profit_factor??'—'],['İşlem başına',m.avg===null?'—':cash(m.avg)]])block(p,k,v);let g=document.getElementById('groups');g.replaceChildren();for(let [k,v] of Object.entries({...perf.sides,...perf.bands})){let x=document.createElement('p');x.textContent=k+' | '+v.closed+' kapanan | '+(v.win_rate===null?'—':'%'+v.win_rate)+' | '+cash(v.net);g.append(x)}let l=document.getElementById('ledger');l.replaceChildren();for(let r of perf.recent){let x=document.createElement('div');x.className='trade';let label={WAIT:'Giriş bekliyor',OPEN:'Açık',STOP:'Stop',TP2:'TP2',TIME:'Zaman çıkışı',EXPIRED:'Giriş süresi doldu',GAP:'Eksik veri'}[r.status]||r.status;x.textContent=r.symbol+' · '+(r.direction===1?'LONG':'SHORT')+' · '+r.score+' puan · '+label+' | Giriş '+f(r.entry)+' | SL '+f(r.sl)+' | TP1 '+f(r.tp1)+' | TP2 '+f(r.tp2)+' | '+cash(r.pnl)+' | '+new Date(r.eligible_at).toLocaleString();l.append(x)}}document.getElementById('period').onchange=renderPerf;async function refresh(){try{let r=await fetch('/api/v4',{cache:'no-store'});let d=await r.json();let stale=!d.updated||Date.now()-d.updated>180000||d.phase!=='ready';document.getElementById('info').textContent=(stale?'VERİ ESKİ / BEKLE • ':'')+'Evren '+d.universe+' | Detay '+d.covered+'/'+(d.selected||0)+' | WS '+d.ws+' | Düşen '+(d.market.down||0)+' | Yükselen '+(d.market.up||0)+' | '+(d.error||'')+' | '+(d.updated?new Date(d.updated).toLocaleString():'');let body=document.getElementById('rows');body.replaceChildren();if(!stale)for(let a of d.rows){let tr=body.insertRow();for(let x of [a.symbol,a.side,a.score,f(a.price),f(a.entry),f(a.sl),f(a.tp1),f(a.tp2),a.risk_pct.toFixed(2)]){let td=tr.insertCell();td.textContent=x;if(x===a.side)td.className=x}}document.getElementById('paper').textContent='Sanal kayıtlar ($250 nominal, tahmini ücret/kayma): '+JSON.stringify(d.paper)+' | Fonlama dahil değil.'}catch(e){document.getElementById('info').textContent='Bağlantı hatası';document.getElementById('rows').replaceChildren()}}refresh();setInterval(refresh,10000)</script></html>"""
from urllib.parse import urlsplit
def route(path):
    return urlsplit(path).path.rstrip("/") or "/"
class Handler(BaseHTTPRequestHandler):
    def do_HEAD(self):
        self.respond(False)
    def do_GET(self):
        self.respond(True)
    def respond(self,body):
        path=route(self.path)
        if path=="/health":data=b'{"ok":true}';typ="application/json"
        elif path=="/api/v4":
            with LOCK:out=dict(STATE)
            out["paper"]=stats();out["performance"]=performance();data=json.dumps(out,allow_nan=False).encode();typ="application/json"
        elif path=="/api/performance":data=json.dumps(performance(),allow_nan=False).encode();typ="application/json"
        elif path=="/":data=PAGE.encode();typ="text/html; charset=utf-8"
        elif path=="/favicon.ico":
            self.send_response(204);self.end_headers();return
        else:self.send_error(404);return
        self.send_response(200);self.send_header("Content-Type",typ);self.send_header("Content-Length",str(len(data)));self.send_header("Cache-Control","no-store");self.end_headers()
        if body:self.wfile.write(data)
def selftest():
    assert route("/?utm_source=chatgpt.com")=="/"
    assert route("/api/v4/?x=1")=="/api/v4"
    assert route("/health?x=1")=="/health"
    cutoff=240*H
    a=[(i*H,200-i*.3,201-i*.3,199-i*.3,200-i*.3,1000) for i in range(240)]
    r=evaluate("TEST",a,128,cutoff)
    assert r and r["side"]=="SHORT" and r["sl"]>r["entry"]>r["tp1"]>r["tp2"]
    assert evaluate("TEST",a[:-2]+a[-1:],128,cutoff) is None
    assert evaluate("TEST",a,128,cutoff+H) is None
    print("V4 SELFTEST PASS")
if __name__=="__main__":
    if "--self-test" in sys.argv:selftest()
    else:
        init();threading.Thread(target=collector,daemon=True).start()
        ThreadingHTTPServer(("0.0.0.0",int(os.getenv("PORT","10000"))),Handler).serve_forever()
