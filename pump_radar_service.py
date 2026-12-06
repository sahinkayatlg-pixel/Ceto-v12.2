"""Standalone public-data anomaly observation service; no order execution."""
import guardian_v4 as base
import os,time,sqlite3,threading,json,statistics
from urllib.parse import urlencode,urlsplit
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
B=300000; DB=os.getenv("PUMP_DB","data/pump_v1.sqlite")
LOCK=threading.RLock(); WAKE=threading.Event()
STATE=dict(status="starting",universe=0,eligible=0,covered=0,group=0,updated=0,error="",rows=[])
ROWS={}; REQUEST=False; LAST=0
def now():return int(time.time()*1000)
def db():
    os.makedirs(os.path.dirname(DB) or ".",exist_ok=True)
    c=sqlite3.connect(DB,timeout=20);c.execute("PRAGMA journal_mode=WAL");return c
def init():
    with db() as c:c.execute("CREATE TABLE IF NOT EXISTS alerts(s TEXT,t INTEGER,kind TEXT,score INTEGER,ref REAL DEFAULT 0,last INTEGER,hi REAL DEFAULT 0,lo REAL DEFAULT 0,first TEXT DEFAULT '',done INTEGER DEFAULT 0,PRIMARY KEY(s,t))")
def pct(a,b):return 100*(a/b-1) if b>0 else 0
def bars(s,cutoff):
    raw=base.get("/fapi/v1/klines?"+urlencode(dict(symbol=s,interval="5m",limit=120,endTime=cutoff-1)))
    return [(int(b[0]),float(b[1]),float(b[2]),float(b[3]),float(b[4]),float(b[7]),float(b[10])) for b in raw if int(b[6])<cutoff]
def detect(s,a,change,cutoff):
    if len(a)<96 or a[-1][0]!=cutoff-B or any(y[0]-x[0]!=B for x,y in zip(a,a[1:])):return None
    c=a[-1][4];baseline=statistics.median(b[5] for b in a[-51:-3])
    if baseline<=0 or c<=0:return None
    rvol=sum(b[5] for b in a[-3:])/(3*baseline)
    prior=a[-15:-3];older=a[-51:-15]
    width=pct(max(b[2] for b in prior),min(b[3] for b in prior))
    oldwidth=pct(max(b[2] for b in older),min(b[3] for b in older))
    compression=width/max(.01,oldwidth)
    ret15=pct(c,a[-4][4]);ret60=pct(c,a[-13][4]);ret4h=pct(c,a[-49][4])
    ceiling=max(b[2] for b in prior);breakout=c>ceiling
    buy=sum(b[6] for b in a[-3:])/max(1,sum(b[5] for b in a[-3:]))
    score=round(min(30,max(0,(rvol-1)*12))+(20 if compression<=.45 and width<=4 else 10 if compression<=.65 and width<=6 else 0)+(20 if breakout else 8 if c>=ceiling*.995 else 0)+(15 if buy>=.62 else 8 if buy>=.55 else 0)+(10 if .3<=ret15<=3 else 4 if 0<ret15<=5 else 0))
    extended=ret15>5 or ret60>9 or ret4h>16 or change>25
    kind="EXTENDED" if extended else "BREAKOUT" if breakout and rvol>=2 and ret15>0 else "EARLY" if compression<=.65 and rvol>=1.7 and buy>=.55 and ret15>0 else "WATCH"
    if kind=="WATCH" or score<45:return None
    return dict(symbol=s,score=score,kind=kind,price=c,rvol=round(rvol,2),buy=round(buy*100,1),compression=round(compression,2),ret15=round(ret15,2),ret60=round(ret60,2),ret4h=round(ret4h,2),change=round(change,2),cutoff=cutoff,oi=None)
def enrich(r):
    try:
        raw=base.get("/futures/data/openInterestHist?"+urlencode(dict(symbol=r["symbol"],period="5m",limit=13,endTime=r["cutoff"])))
        a=sorted([x for x in raw if int(x["timestamp"])<=r["cutoff"]],key=lambda x:int(x["timestamp"]))
        if len(a)==13 and r["cutoff"]-int(a[-1]["timestamp"])<=2*B and int(a[-1]["timestamp"])-int(a[0]["timestamp"])==12*B:
            oi=pct(float(a[-1]["sumOpenInterest"]),float(a[0]["sumOpenInterest"]))
            r["oi"]=round(oi,2);r["score"]=min(100,r["score"]+(5 if oi>=3 else 0))
    except Exception:
        if time.time()<base.COOLDOWN:raise
    return r
def save_alert(r):
    if r["kind"] not in ("EARLY","BREAKOUT") or r["score"]<75:return
    t=(now()//B+1)*B
    with db() as c:
        if c.execute("SELECT 1 FROM alerts WHERE s=? AND (done=0 OR t>?)",(r["symbol"],t-72*B)).fetchone():return
        c.execute("INSERT OR IGNORE INTO alerts(s,t,kind,score,last) VALUES(?,?,?,?,?)",(r["symbol"],t,r["kind"],r["score"],t-B))
def advance(s,a):
    with db() as c:
        for t,ref,last,hi,lo,first,done in c.execute("SELECT t,ref,last,hi,lo,first,done FROM alerts WHERE s=? AND done=0",(s,)).fetchall():
            for ts,o,h,l,cl,v,buy in a:
                if ts<=last:continue
                if ts!=last+B:break
                last=ts
                if ref<=0:ref=o
                hi=max(hi,pct(h,ref));lo=min(lo,pct(l,ref))
                if not first:
                    if pct(l,ref)<=-5:first="DOWN5"
                    elif pct(h,ref)>=5:first="UP5"
                if ts>=t+71*B:done=1;break
            c.execute("UPDATE alerts SET ref=?,last=?,hi=?,lo=?,first=?,done=? WHERE s=? AND t=?",(ref,last,hi,lo,first,done,s,t))
def perf():
    with db() as c:a=c.execute("SELECT s,t,kind,score,ref,hi,lo,first,done FROM alerts ORDER BY t DESC").fetchall()
    closed=[r for r in a if r[8]]
    return dict(total=len(a),complete=len(closed),pending=len(a)-len(closed),up5=sum(r[5]>=5 for r in closed),up10=sum(r[5]>=10 for r in closed),down5=sum(r[6]<=-5 for r in closed),first_up=sum(r[7]=="UP5" for r in closed),first_down=sum(r[7]=="DOWN5" for r in closed),recent=[dict(zip(("symbol","time","kind","score","ref","max_up","max_down","first","done"),r)) for r in a[:80]])
def worker():
    global REQUEST
    while True:
        try:
            with LOCK:REQUEST=False;WAKE.clear();STATE.update(status="scanning",error="",covered=0,group=0)
            ex=base.get("/fapi/v1/exchangeInfo")
            universe={x["symbol"] for x in ex["symbols"] if x["status"]=="TRADING" and x["quoteAsset"]=="USDT" and x["contractType"]=="PERPETUAL" and x.get("underlyingType")=="COIN"}
            tick=base.get("/fapi/v1/ticker/24hr")
            eligible={x["symbol"]:float(x["priceChangePercent"]) for x in tick if x["symbol"] in universe and float(x["quoteVolume"])>=1e6}
            with db() as c:tracked={r[0] for r in c.execute("SELECT DISTINCT s FROM alerts WHERE done=0")}
            syms=sorted(set(eligible)|(tracked&universe))
            with LOCK:STATE.update(universe=len(universe),eligible=len(eligible))
            for g in range(8):
                with LOCK:STATE["group"]=g+1
                for s in syms[g::8]:
                    cutoff=now()//B*B;a=bars(s,cutoff)
                    if s in tracked:advance(s,a)
                    r=detect(s,a,eligible[s],cutoff) if s in eligible else None
                    if r and r["kind"]!="EXTENDED" and r["score"]>=70:r=enrich(r)
                    if r:save_alert(r)
                    with LOCK:
                        ROWS.pop(s,None)
                        if r:ROWS[s]=r
                        STATE["covered"]+=1;STATE["updated"]=now()
                    time.sleep(.20)
                with LOCK:STATE["rows"]=sorted([r for r in ROWS.values() if now()-r["cutoff"]<=4*B],key=lambda r:(r["kind"]=="EXTENDED",-r["score"],r["symbol"]))[:60]
                time.sleep(1)
            with LOCK:STATE.update(status="ready",error="",updated=now())
        except Exception as e:
            with LOCK:STATE.update(status="degraded",error=str(e))
            print("Pump radar:",e,flush=True)
        WAKE.wait(max(60,min(3600,base.COOLDOWN-time.time())) if time.time()<base.COOLDOWN else max(60,(B-now()%B)/1000))
PAGE="""<!doctype html><html lang="tr"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>ÇETO Erken Pump Radarı</title><style>body{background:#101722;color:#e5edf7;font:15px system-ui;margin:16px}h1{color:#73e2ba;font-size:24px}section{background:#1c2839;border-radius:12px;padding:14px;margin:12px 0}button{width:100%;padding:14px;background:#73e2ba;color:#10231e;border:0;border-radius:10px;font:bold 18px system-ui}button:disabled{opacity:.5}.coin{background:#101722;padding:12px;margin:8px 0;border-radius:8px}.line{display:flex;justify-content:space-between;gap:8px}small{color:#abb8cd}.EXTENDED{color:#ff9c88}.EARLY{color:#73e2ba}.BREAKOUT{color:#ffd27c}</style><h1>🚀 ÇETO Erken Pump Radarı V1</h1><small>Deneysel anomali gözlemi · Emir göndermez · Puan olasılık değildir</small><section><button id="scan">Şimdi Tara</button><p id="state">Bağlanıyor…</p><small>5 dk kapanmış mumlar · 8 grup · 1M USDT günlük hacim eşiği</small></section><section><h2>Erken keşif / kırılım</h2><div id="early"></div></section><section><h2>Geç kalınmış / aşırı hareket</h2><div id="late"></div></section><section><h2>6 saatlik gözlem istatistiği</h2><p id="perf"></p><small>İlk +%5 / -%5 teması; aynı mumda ikisi görülürse -%5 önce sayılır. Kâr hesabı değildir.</small><div id="ledger"></div></section><script>const e=id=>document.getElementById(id),fmt=n=>n==null?'—':Number(n).toFixed(2);function add(p,t,v,cl){let x=document.createElement(t);x.textContent=v;if(cl)x.className=cl;p.append(x);return x}function draw(id,rows){let p=e(id);p.replaceChildren();if(!rows.length)add(p,'p','Uygun gözlem yok.');for(let r of rows){let d=add(p,'div','','coin'),h=add(d,'div','','line');add(h,'b',r.symbol+' · '+({EARLY:'ERKEN',BREAKOUT:'KIRILIM',EXTENDED:'AŞIRI'}[r.kind]),r.kind);add(h,'b',r.score+'/100');add(d,'p','Fiyat '+Number(r.price).toPrecision(7)+' | Hacim '+fmt(r.rvol)+'x | Alıcı %'+fmt(r.buy));add(d,'p','15dk %'+fmt(r.ret15)+' · 1s %'+fmt(r.ret60)+' · 4s %'+fmt(r.ret4h));add(d,'small','Sıkışma '+fmt(r.compression)+' · OI 1s %'+fmt(r.oi)+' · '+new Date(r.cutoff).toLocaleTimeString())}}async function refresh(){try{let d=await(await fetch('/api/radar',{cache:'no-store'})).json();let p=d.performance;let fresh=d.updated&&Date.now()-d.updated<20*60*1000;e('state').textContent=(fresh?'':'VERİ ESKİ / ')+d.status+' · Evren '+d.universe+' · Uygun '+d.eligible+' · Taranan '+d.covered+' · Grup '+d.group+'/8 '+(d.error||'');e('scan').disabled=d.status==='scanning';let rows=fresh?d.rows.filter(r=>Date.now()-r.cutoff<=20*60*1000):[];draw('early',rows.filter(r=>r.kind!=='EXTENDED'));draw('late',rows.filter(r=>r.kind==='EXTENDED'));e('perf').textContent='Tamamlanan '+p.complete+' | İzlenen '+p.pending+' | +5% '+p.up5+' | +10% '+p.up10+' | -5% '+p.down5+' | İlk +5% '+p.first_up+' / ilk -5% '+p.first_down;let l=e('ledger');l.replaceChildren();for(let r of p.recent.slice(0,20))add(l,'div',r.symbol+' · '+r.score+' · '+(r.done?'Tamamlandı':'İzleniyor')+' | Maks +'+fmt(r.max_up)+'% / '+fmt(r.max_down)+'%','coin')}catch(x){e('state').textContent='Bağlantı hatası';e('scan').disabled=false}}e('scan').onclick=async()=>{e('scan').disabled=true;try{await fetch('/api/scan',{method:'POST'});refresh()}catch(x){e('scan').disabled=false}};refresh();setInterval(refresh,10000)</script></html>"""
class Handler(BaseHTTPRequestHandler):
    def send(self,body,typ,status=200,head=False):
        self.send_response(status);self.send_header("Content-Type",typ);self.send_header("Cache-Control","no-store");self.send_header("Content-Length",str(len(body)));self.end_headers()
        if not head:self.wfile.write(body)
    def do_POST(self):
        global REQUEST,LAST
        if urlsplit(self.path).path!="/api/scan":self.send_error(404);return
        with LOCK:
            ok=STATE["status"]!="scanning" and not REQUEST and time.time()-LAST>=60 and time.time()>=base.COOLDOWN
            if ok:REQUEST=True;LAST=time.time();WAKE.set()
        self.send(json.dumps(dict(ok=ok)).encode(),"application/json",202 if ok else 429)
    def do_GET(self):self.respond(False)
    def do_HEAD(self):self.respond(True)
    def respond(self,head):
        p=urlsplit(self.path).path
        if p=="/health":self.send(b'{"ok":true}',"application/json",head=head)
        elif p=="/":self.send(PAGE.encode(),"text/html; charset=utf-8",head=head)
        elif p=="/api/radar":
            with LOCK:d=dict(STATE)
            d["performance"]=perf();self.send(json.dumps(d,allow_nan=False).encode(),"application/json",head=head)
        else:self.send_error(404)
def selftest():
    import tempfile
    global DB
    old=DB
    try:
        with tempfile.TemporaryDirectory() as d:
            DB=d+"/test.sqlite";init();t=120*B;a=[]
            for i in range(120):
                c=100 if i<117 else 100+(i-116)*.4;v=100 if i<117 else 400;w=2 if i<105 else .15
                a.append((i*B,c,c+w,c-w,c,v,v*.7))
            r=detect("TEST",a,1,t);assert r and r["kind"]=="BREAKOUT" and r["rvol"]==4 and r["score"]>=75
            assert detect("TEST",a,40,t)["kind"]=="EXTENDED"
            with db() as c:c.execute("INSERT INTO alerts(s,t,kind,score,last) VALUES(?,?,?,?,?)",("TEST",t,"EARLY",80,t-B))
            advance("TEST",[(t,100,106,99,105,1,1)]+[(t+i*B,105,111,99,105,1,1) for i in range(1,72)])
            p=perf();assert p["complete"]==1 and p["up5"]==1 and p["up10"]==1 and p["first_up"]==1
    finally:DB=old
    print("PUMP RADAR SELFTEST PASS")
if __name__=="__main__":
    import sys
    if "--self-test" in sys.argv:selftest()
    else:
        init();threading.Thread(target=worker,daemon=True).start()
        ThreadingHTTPServer(("0.0.0.0",int(os.getenv("PORT","10000"))),Handler).serve_forever()
