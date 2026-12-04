"""Guardian V4: public market data only; experimental paper watchlist."""
import os, sys, json, time, math, sqlite3, threading, urllib.request, urllib.error
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
H=3600000
DB=os.getenv("CETO_DB","data/guardian_v4.sqlite")
LOCK=threading.RLock()
STATE={"phase":"starting","universe":0,"covered":0,"ws":0,"error":"","updated":0,"rows":[],"market":{}}
SCAN_EVENT=threading.Event()
SCAN_LOCK=threading.Lock()
SCAN_REQUESTED=False
LAST_REQUEST=0.0
SCAN_STATUS={"status":"idle","message":"Şimdi Tara düğmesiyle başlatın.","last_scan":0,"new":0}
PRICES={}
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
    if r["score"]<85 or r["room"]<1 or r["risk_pct"]>4.5 or r.get("wait_atr",0)>1 or abs(r["entry"]-r["price"])/r["price"]>.01:return False
    with LOCK,db() as c:
        cur=c.execute("INSERT OR IGNORE INTO paper(s,t,d,entry,sl,tp1,tp2,score,status,last) VALUES(?,?,?,?,?,?,?,?,?,?)",(r["symbol"],r["cutoff"]+H,r["d"],r["entry"],r["sl"],r["tp1"],r["tp2"],r["score"],"WAIT",r["cutoff"]))
        return cur.rowcount==1
def target_reached(d,price,tp2):
    return price>=tp2 if d>0 else price<=tp2
def stop_reached(d,price,sl):
    return price<=sl if d>0 else price>=sl
def paper_advance(s,live=None,asof=None):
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
                    if target_reached(d,o,tp2) or (not l<=e<=h and target_reached(d,h if d>0 else l,tp2)):
                        status="MISSED";break
                    if stop_reached(d,o,sl) or (not l<=e<=h and stop_reached(d,l if d>0 else h,sl)):
                        status="INVALID_SL";break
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
            # Process completed bars first. A fresh ticker can retire a pending setup
            # or stop an already confirmed paper position; never erase its PnL.
            if live is not None and asof is not None and 0<=now()-asof<180000 and last>=asof//H*H-H:
                if status=="WAIT":
                    if stop_reached(d,live,sl):status="INVALID_SL"
                    elif target_reached(d,live,tp2):status="MISSED"
                elif status=="OPEN" and stop_reached(d,live,sl):
                    pnl+=gain(live,.5 if hit else 1);status="STOP"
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
        return dict(signals=len(rows),waiting=sum(r[8]=="WAIT" for r in rows),open=sum(r[8]=="OPEN" for r in rows),expired=sum(r[8]=="EXPIRED" for r in rows),missed=sum(r[8]=="MISSED" for r in rows),invalid_sl=sum(r[8]=="INVALID_SL" for r in rows),gap=sum(r[8]=="GAP" for r in rows),closed=len(closed),wins=len(wins),losses=len(losses),breakeven=len(closed)-len(wins)-len(losses),win_rate=round(100*len(wins)/len(closed),2) if closed else None,net=round(pos-neg,2),gross_profit=round(pos,2),gross_loss=round(neg,2),profit_factor=round(pos/neg,3) if neg else None,avg=round((pos-neg)/len(closed),2) if closed else None,tp1=sum(bool(r[10]) for r in closed),tp2=sum(r[8]=="TP2" for r in closed),stop=sum(r[8]=="STOP" for r in closed),stop_after_tp1=sum(r[8]=="STOP" and bool(r[10]) for r in closed),time_exit=sum(r[8]=="TIME" for r in closed))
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
def request_scan():
    global SCAN_REQUESTED,LAST_REQUEST
    with SCAN_LOCK:
        if SCAN_REQUESTED or SCAN_STATUS["status"]=="running":
            return False,"Tarama zaten devam ediyor."
        if time.time()-LAST_REQUEST<90:
            return False,"Tekrar taramak için 90 saniyelik istek sınırı var."
        if time.time()<COOLDOWN:
            return False,"Binance bekleme süresi etkin."
        LAST_REQUEST=time.time()
        SCAN_REQUESTED=True
        SCAN_STATUS.update(status="queued",message="Tarama sıraya alındı.")
        SCAN_EVENT.set()
        return True,"Tarama başlatıldı."
def fixed_signals():
    with db() as cn:
        active=cn.execute("SELECT s,t,d,entry,sl,tp1,tp2,score,status,last,hit,pnl FROM paper WHERE status IN ('WAIT','OPEN') ORDER BY score DESC,t,s").fetchall()
        closed=cn.execute("SELECT s,t,d,entry,sl,tp1,tp2,score,status,last,hit,pnl FROM paper WHERE status NOT IN ('WAIT','OPEN') ORDER BY last DESC,t DESC LIMIT 10").fetchall()
    with LOCK:prices=dict(PRICES)
    def convert(r):
        price=prices.get(r[0])
        return dict(id=r[0]+":"+str(r[1]),symbol=r[0],eligible_at=r[1],side="LONG" if r[2]==1 else "SHORT",entry=r[3],sl=r[4],tp1=r[5],tp2=r[6],score=r[7],status=r[8],last_bar=r[9],hit=bool(r[10]),pnl=r[11],price=price,distance_pct=abs(price-r[3])/r[3]*100 if price else None)
    return dict(active=[convert(r) for r in active],recent=[convert(r) for r in closed])
def collector():
    global SCAN_REQUESTED
    from urllib.parse import urlencode
    universe=set()
    while True:
        with SCAN_LOCK:
            manual=SCAN_REQUESTED
            SCAN_REQUESTED=False
            SCAN_EVENT.clear()
            if manual:SCAN_STATUS.update(status="running",message="Binance adayları taranıyor…",new=0)
        try:
            if not universe:
                ex=get("/fapi/v1/exchangeInfo")
                universe={x["symbol"] for x in ex["symbols"] if x["status"]=="TRADING" and x["quoteAsset"]=="USDT" and x["contractType"]=="PERPETUAL" and x.get("underlyingType")=="COIN"}
                STATE["universe"]=len(universe)
                syms=sorted(universe)
                for i in range(0,len(syms),80):threading.Thread(target=ws_worker,args=(syms[i:i+80],),daemon=True).start()
            tick=[x for x in get("/fapi/v1/ticker/24hr") if x["symbol"] in universe]
            price_asof=now()
            prices={x["symbol"]:float(x["lastPrice"]) for x in tick}
            with LOCK:
                PRICES.clear();PRICES.update(prices)
                STATE["market"]={"up":sum(float(x["priceChangePercent"])>0 for x in tick),"down":sum(float(x["priceChangePercent"])<0 for x in tick),"total":len(tick)}
            cutoff=now()//H*H
            def load_bars(s):
                a=history(s)
                if len(a)<205 or not a or a[-1][0]!=cutoff-H or any(y[0]-b[0]!=H for b,y in zip(a,a[1:])):
                    raw=get("/fapi/v1/klines?"+urlencode(dict(symbol=s,interval="1h",limit=240,endTime=cutoff-1)))
                    store(s,[(int(b[0]),float(b[1]),float(b[2]),float(b[3]),float(b[4]),float(b[7])) for b in raw if int(b[6])<cutoff]);a=history(s)
                    time.sleep(.45)
                return a
            # Active positions remain tracked even when no new scan is requested.
            with db() as cn:
                active=[r[0] for r in cn.execute("SELECT s FROM paper WHERE status IN ('WAIT','OPEN')").fetchall()]
            for s in active:
                if s in universe:
                    load_bars(s);paper_advance(s,prices.get(s),price_asof)
            if manual:
                liquid=[x for x in tick if float(x["quoteVolume"])>=5e6]
                def pre(x):
                    p=float(x["priceChangePercent"]);hi=float(x["highPrice"]);lo=float(x["lowPrice"]);loc=(float(x["lastPrice"])-lo)/max(1e-15,hi-lo)
                    return 2*math.log10(float(x["quoteVolume"]))+.45*min(10,abs(p))+3*(1-loc if p<0 else loc)
                short=sorted((x for x in liquid if float(x["priceChangePercent"])<0),key=pre,reverse=True)[:28]
                long=sorted((x for x in liquid if float(x["priceChangePercent"])>0),key=pre,reverse=True)[:12]
                rows=[];covered=0
                for x in short+long:
                    s=x["symbol"];a=load_bars(s)
                    if len(a)>=205 and a[-1][0]==cutoff-H and all(y[0]-b[0]==H for b,y in zip(a,a[1:])):covered+=1
                    r=evaluate(s,a,prices[s],cutoff)
                    if r:rows.append(r)
                rows.sort(key=lambda r:(-r["score"],-r["room"],r["symbol"]))
                if now()//H*H!=cutoff:raise RuntimeError("Saat değişti; yeniden tara.")
                new=0
                # Do not force ten signals; existing active rows are never replaced.
                for r in rows:
                    if new>=10:break
                    if paper_add(r):new+=1
                with LOCK:STATE.update(covered=covered,selected=len(short+long),rows=[])
                with SCAN_LOCK:SCAN_STATUS.update(status="done",message=f"{new} yeni sabit sanal sinyal kaydedildi.",last_scan=now(),new=new)
            with db() as cn:cn.execute("DELETE FROM bars WHERE t<?",(cutoff-260*H,))
            with LOCK:STATE.update(phase="ready",updated=now(),error="")
        except Exception as e:
            STATE.update(phase="degraded",error=str(e))
            if manual:
                with SCAN_LOCK:SCAN_STATUS.update(status="error",message=str(e))
            print("V4 collector:",e,flush=True)
        SCAN_EVENT.wait(90)
PAGE="""<!doctype html><html lang="tr"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>ÇETO Guardian V4</title><style>body{font:16px system-ui;background:#101722;color:#e5edf7;margin:16px}h1{color:#73e2ba;font-size:24px}section{background:#1c2839;border-radius:12px;padding:14px;margin:12px 0}button{background:#73e2ba;color:#10231e;font:bold 18px system-ui;width:100%;padding:14px;border:0;border-radius:10px}button:disabled{opacity:.55}a{color:#73e2ba}small{color:#abb8cd}.trade{padding:12px;background:#101722;border-radius:9px;margin:9px 0}.head{display:flex;justify-content:space-between;gap:8px;flex-wrap:wrap}.grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:8px;margin-top:10px}.grid div{overflow-wrap:anywhere}.grid b{display:block}.LONG{color:#73e2ba}.SHORT{color:#ff8989}h2{font-size:19px}</style><h1>🛡 ÇETO Guardian V4</h1><small>SANAL İŞLEM • Sabit sinyaller • Emir göndermez</small><section><button id="scan">Şimdi Tara</button><p id="scanmsg" aria-live="polite">Bağlanıyor…</p><small id="info"></small></section><section><h2>🔒 Sabit aktif sinyaller</h2><small>Giriş, yön, puan, TP ve SL değişmez. Yeni sinyaller en erken sonraki tam saatlik mumdan itibaren sanal giriş için izlenir.</small><div id="active"></div></section><section><h2>Son kapanan / sona eren sinyaller</h2><div id="recent"></div><p><a href="/performance">Performans merkezi →</a></p></section><script>const el=id=>document.getElementById(id),f=n=>n==null?'—':Number(n).toPrecision(7),labels={WAIT:'Giriş bekliyor',OPEN:'Sanal işlem açık',STOP:'Stop',TP2:'TP2',TIME:'Zaman çıkışı',EXPIRED:'Giriş süresi doldu',MISSED:'Kaçırıldı · Giriş onaylanmadan TP2 geçildi',INVALID_SL:'İptal · Giriş onaylanmadan SL görüldü',GAP:'Eksik veri'};let busy=false;function add(p,tag,v,cls){let x=document.createElement(tag);x.textContent=v;if(cls)x.className=cls;p.append(x);return x}function render(id,rows,fresh){let p=el(id);p.replaceChildren();if(!rows.length)add(p,'p','Kayıt yok.');for(let a of rows){let r=add(p,'div','','trade'),h=add(r,'div','','head');add(h,'b',a.symbol+' · '+a.side,a.side);add(h,'b',a.score+'/100');add(r,'p',(labels[a.status]||a.status)+(a.hit?' · TP1 görüldü':''));let g=add(r,'div','','grid');for(let [k,v] of [['Giriş',f(a.entry)],['Güncel fiyat',fresh?f(a.price):'Veri eski'],['SL',f(a.sl)],['TP1',f(a.tp1)],['TP2',f(a.tp2)],['Giriş uzaklığı',fresh&&a.distance_pct!=null?a.distance_pct.toFixed(2)+'%':'—']]){let x=add(g,'div','');add(x,'small',k);add(x,'b',v)}add(r,'p','İzlem başlangıcı: '+new Date(a.eligible_at).toLocaleString()+' · Sanal gerçekleşen: '+Number(a.pnl).toFixed(2)+' USDT')}}async function refresh(){try{let r=await fetch('/api/v4',{cache:'no-store'});if(!r.ok)throw Error(r.status);let d=await r.json(),s=d.scan;busy=s.status==='running'||s.status==='queued';el('scan').disabled=busy;el('scan').textContent=busy?'Taranıyor…':'Şimdi Tara';el('scanmsg').textContent=s.message+(s.last_scan?' | Son tarama '+new Date(s.last_scan).toLocaleTimeString():'');let fresh=d.phase==='ready'&&Date.now()-d.updated<180000;el('info').textContent=(fresh?'':'VERİ ESKİ / BEKLE · ')+'Evren '+d.universe+' · Detay '+d.covered+'/'+(d.selected||0)+' · WS '+d.ws+(d.error?' · '+d.error:'');render('active',d.fixed.active,fresh);render('recent',d.fixed.recent,fresh)}catch(e){el('info').textContent='Bağlantı hatası; gösterilen seviyeler güncel olmayabilir.';el('scan').disabled=false}}el('scan').onclick=async()=>{if(busy)return;el('scan').disabled=true;try{let r=await fetch('/api/scan',{method:'POST'}),d=await r.json();el('scanmsg').textContent=d.message;if(d.ok)await refresh();else el('scan').disabled=false}catch(e){el('scanmsg').textContent='Tarama isteği başarısız';el('scan').disabled=false}};refresh();setInterval(refresh,5000)</script></html>"""
PERF_PAGE="""<!doctype html><html lang="tr"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Guardian Performans</title><style>body{background:#101722;color:#e5edf7;font:16px system-ui;margin:16px}h1{font-size:25px;color:#73e2ba}a{color:#73e2ba}section{background:#1c2839;padding:14px;border-radius:12px;margin:12px 0}.grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:8px}.tile{background:#101722;padding:10px;border-radius:8px}.tile b{display:block;font-size:21px}small{color:#abb8cd}.trade{border-bottom:1px solid #334155;padding:9px 0;overflow-wrap:anywhere}select{background:#101722;color:#fff;padding:8px}</style><h1>🛡 Guardian Performans</h1><a href="/">← Canlı tarama</a><section><small>Sanal işlem • 250 USDT nominal • Tahmini komisyon/kayma dahil, funding hariç</small><p><select id="period"><option value="all">Tümü</option><option value="1d">24 saat</option><option value="7d">7 gün</option><option value="30d">30 gün</option></select></p><div id="metrics" class="grid"></div><p id="status"></p></section><section><h2>Yön ve puan analizi</h2><div id="groups"></div></section><section><h2>Son 100 kayıt</h2><div id="ledger"></div></section><script>let perf=null;const el=id=>document.getElementById(id),money=n=>(n>0?'+':'')+Number(n).toFixed(2)+' USD',num=n=>Number(n).toPrecision(6),rate=m=>m.win_rate===null?'Henüz yok':m.win_rate+'%';function append(parent,tag,value,cls){let e=document.createElement(tag);e.textContent=value;if(cls)e.className=cls;parent.append(e);return e}function render(){if(!perf)return;let m=perf.periods[el('period').value],p=el('metrics');p.replaceChildren();for(let [k,v] of [['Net kâr',money(m.net)],['Başarı',rate(m)],['Kapanan',m.closed],['Kazanç / zarar',m.wins+' / '+m.losses],['Bekleyen / açık',m.waiting+' / '+m.open],['TP1 / TP2',m.tp1+' / '+m.tp2],['Stop',m.stop],['TP1 sonrası stop',m.stop_after_tp1],['Süre doldu / eksik',m.expired+' / '+m.gap],['Kaçırılan (işlem yok)',m.missed],['SL ile iptal (işlem yok)',m.invalid_sl],['Kâr faktörü',m.profit_factor??'—']]){let t=append(p,'div','','tile');append(t,'small',k);append(t,'b',v)}let g=el('groups');g.replaceChildren();for(let [k,v] of Object.entries({...perf.sides,...perf.bands}))append(g,'p',k+' | '+v.closed+' kapanan | '+rate(v)+' | '+money(v.net));let l=el('ledger');l.replaceChildren();for(let r of perf.recent)append(l,'div',r.symbol+' · '+(r.direction===1?'LONG':'SHORT')+' · '+r.score+' · '+r.status+' | '+money(r.pnl)+' | Giriş '+num(r.entry)+' | SL '+num(r.sl)+' | TP1 '+num(r.tp1)+' | TP2 '+num(r.tp2),'trade');el('status').textContent='Son okuma '+new Date(perf.asof).toLocaleString()+' • Sadece kapanan işlemler başarıya dahil.'}el('period').onchange=render;async function update(){try{let r=await fetch('/api/performance',{cache:'no-store'});if(!r.ok)throw Error(r.status);perf=await r.json();render()}catch(e){el('status').textContent='Veri okunamadı: '+e.message}}update();setInterval(update,15000)</script></html>"""
from urllib.parse import urlsplit
def route(path):
    return urlsplit(path).path.rstrip("/") or "/"
class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        if route(self.path)!="/api/scan":self.send_error(404);return
        ok,message=request_scan()
        data=json.dumps(dict(ok=ok,message=message)).encode()
        self.send_response(202 if ok else 429);self.send_header("Content-Type","application/json");self.send_header("Content-Length",str(len(data)));self.send_header("Cache-Control","no-store");self.end_headers();self.wfile.write(data)
    def do_HEAD(self):
        self.respond(False)
    def do_GET(self):
        self.respond(True)
    def respond(self,body):
        path=route(self.path)
        if path=="/health":data=b'{"ok":true}';typ="application/json"
        elif path=="/api/v4":
            with LOCK:out=dict(STATE)
            with SCAN_LOCK:out["scan"]=dict(SCAN_STATUS)
            out["fixed"]=fixed_signals();out["paper"]=stats();data=json.dumps(out,allow_nan=False).encode();typ="application/json"
        elif path=="/api/performance":data=json.dumps(performance(),allow_nan=False).encode();typ="application/json"
        elif path=="/performance":data=PERF_PAGE.encode();typ="text/html; charset=utf-8"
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
            candidate=dict(symbol="LOCKTEST",cutoff=now()//H*H,d=1,entry=100,price=100,sl=98,tp1=103,tp2=105,score=95,room=2,risk_pct=2,wait_atr=0)
            assert paper_add(candidate)
            assert not paper_add(dict(candidate,entry=101,price=101,score=99))
            fixed=next(x for x in fixed_signals()["active"] if x["symbol"]=="LOCKTEST")
            assert fixed["entry"]==100 and fixed["score"]==95 and fixed["tp2"]==105
            assert not paper_add(dict(candidate,symbol="FAR",price=95))
            with db() as cn:cn.execute("DELETE FROM paper WHERE s=?",("LOCKTEST",))
            # Both directions, historical target before entry and current ticker cancellation.
            cutoff=now()//H*H
            for sym,d,live in (("MISSSHORT",-1,89),("MISSLONG",1,111),("LIVESHORT",-1,89),("LIVELONG",1,111),("OPENKEEP",1,111)):
                is_live=sym.startswith("LIVE") or sym=="OPENKEEP"
                t=cutoff if is_live else cutoff-H
                with db() as cn:
                    cn.execute("INSERT INTO paper VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",(sym,t,d,100,100-d*5,100+d*7.5,100+d*10,95,"OPEN" if sym=="OPENKEEP" else "WAIT",t-H,0,0))
                if not is_live:store(sym,[(t,live,live+1,live-1,live,1000)])
                paper_advance(sym,live if is_live else None,now() if is_live else None)
                with db() as cn:
                    st,p=cn.execute("SELECT status,pnl FROM paper WHERE s=?",(sym,)).fetchone()
                assert st==("OPEN" if sym=="OPENKEEP" else "MISSED") and p==0
            assert not any(x["symbol"].startswith(("MISS","LIVE")) for x in fixed_signals()["active"])
            assert performance()["periods"]["all"]["missed"]==4
            with db() as cn:cn.execute("DELETE FROM paper WHERE s=?",("OPENKEEP",))
            m=performance()["periods"]["all"]
            assert m["closed"]==2 and m["win_rate"]==50 and m["net"]==5 and m["profit_factor"]==2 and m["tp1"]==1 and m["open"]==1 and m["gap"]==1
            # Stop invalidation in both directions; actual fills retain loss accounting.
            for sym,d,status,source,expected in (
                ("SLCANDLELONG",1,"WAIT","bar","INVALID_SL"),("SLCANDLESHORT",-1,"WAIT","bar","INVALID_SL"),
                ("SLLIVELONG",1,"WAIT","live","INVALID_SL"),("SLLIVESHORT",-1,"WAIT","live","INVALID_SL"),
                ("SLOPENLONG",1,"OPEN","live","STOP"),("SLOPENSHORT",-1,"OPEN","live","STOP"),
                ("SLSAMEBAR",1,"WAIT","both","STOP"),("SLSTALE",1,"WAIT","stale","WAIT")):
                cutoff=now()//H*H
                t=cutoff-H if source in ("bar","both") else cutoff
                px=100-d*6
                with db() as cn:
                    cn.execute("INSERT INTO paper VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",(sym,t,d,100,100-d*5,100+d*7.5,100+d*10,95,status,t-H,0,0))
                if source=="bar":store(sym,[(t,px,px+1,px-1,px,1000)])
                if source=="both":store(sym,[(t,100,101,94,95,1000)])
                paper_advance(sym,px if source in ("live","stale") else None,now()-(300000 if source=="stale" else 0))
                with db() as cn:
                    st,p=cn.execute("SELECT status,pnl FROM paper WHERE s=?",(sym,)).fetchone()
                assert st==expected and (p<0 if expected=="STOP" else p==0),(sym,st,p)
            assert performance()["periods"]["all"]["invalid_sl"]==4
            assert not any(x["symbol"].startswith("SL") and x["symbol"]!="SLSTALE" for x in fixed_signals()["active"])
            assert performance()["periods"]["all"]["closed"]==5
    finally:
        DB=old_db
    print("V4 SELFTEST PASS: performance accounting")
if __name__=="__main__":
    if "--self-test" in sys.argv:selftest()
    else:
        init();threading.Thread(target=collector,daemon=True).start()
        ThreadingHTTPServer(("0.0.0.0",int(os.getenv("PORT","10000"))),Handler).serve_forever()
