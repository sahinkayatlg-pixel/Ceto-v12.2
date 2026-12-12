"""Paper-only hourly pilot. Read-only public Binance market data."""
import os, time, json, threading, urllib.request, urllib.parse, urllib.error, html
from pathlib import Path
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from profit_engine_v1 import replay, HOUR

SYMBOLS=("BTCUSDT","ETHUSDT","SOLUSDT","BNBUSDT","XRPUSDT")
ROOT=Path("/data/profit-pilot")
ROOT.mkdir(parents=True,exist_ok=True)
LOCK=threading.Lock()
STATE={"status":"BOOTING","mode":"PAPER_ONLY","symbols":len(SYMBOLS),"rows":[]}
def load(name,default):
    p=ROOT/name
    return json.loads(p.read_text()) if p.exists() else default
def save(name,obj):
    p=ROOT/name
    tmp=p.with_suffix(".tmp")
    tmp.write_text(json.dumps(obj,separators=(",",":"),allow_nan=False))
    os.replace(tmp,p)
def get(symbol, **params):
    url="https://fapi.binance.com/fapi/v1/klines?"+urllib.parse.urlencode({"symbol":symbol,"interval":"1h",**params})
    try:
        with urllib.request.urlopen(urllib.request.Request(url,headers={"User-Agent":"CetoPaperPilot/1.0"}),timeout=15) as response:
            out=json.load(response)
        if not isinstance(out,list) or any(not isinstance(x,list) or len(x)<7 for x in out):
            raise ValueError("Invalid exchange response")
        time.sleep(.4)
        return out
    except urllib.error.HTTPError as e:
        if e.code in (418,429,403,451):
            wait=86400 if e.code in (403,451) else 3600 if e.code==418 else 900
            try: wait=max(wait,int(e.headers.get("Retry-After","0")))
            except ValueError: pass
            save("cooldown.json",{"until":time.time()+wait,"code":e.code})
        raise
def fetch(symbol, hour):
    file=symbol+".json"
    old=load(file,[])
    if not old:
        tail=get(symbol,limit=1500,endTime=hour-1)
        if len(tail)!=1500: raise ValueError("Bootstrap tail incomplete "+symbol)
        head=get(symbol,limit=1500,endTime=int(tail[0][0])-1)
        old=head+tail
    # Update only from last closed hour; never include open bars in the strategy.
    rows=get(symbol,limit=1500,startTime=int(old[-1][0])+HOUR)
    merged=old+[x for x in rows if int(x[6])<hour]
    if len(merged)<3000 or any(int(y[0])-int(x[0])!=HOUR for x,y in zip(merged,merged[1:])) or int(merged[-1][0])!=hour-HOUR:
        raise ValueError("Incomplete or stale candles "+symbol)
    save(file,merged)
    partial=next((x for x in rows if int(x[0])==hour),None)
    if partial is None: raise ValueError("Current candle unavailable "+symbol)
    return merged,partial
def cycle():
    now=time.time()
    cd=load("cooldown.json",{})
    if now<cd.get("until",0):
        raise RuntimeError("Exchange cooldown HTTP "+str(cd.get("code"))+" until "+time.strftime("%Y-%m-%d %H:%M UTC",time.gmtime(cd["until"])))
    hour=int(now*1000)//HOUR*HOUR
    start=load("start.json",None)
    if start is None:
        start={"start_ms":hour,"created":now}
        save("start.json",start)
    market={}
    for s in SYMBOLS:
        market[s]=fetch(s,hour)
    if int(time.time()*1000)//HOUR*HOUR!=hour:
        raise RuntimeError("Hour rolled during fetch; resync next cycle")
    btc=market["BTCUSDT"][0]
    btc_mom=float(btc[-1][4])/float(btc[-13][4])-1
    result=[]
    for s in SYMBOLS[1:]:
        bars,partial=market[s]
        v=replay(bars,start["start_ms"],float(partial[4]),float(partial[2]),float(partial[3]),symbol=s,btc_klines=btc)
        # Current intrabar touch is excluded from fresh list immediately.
        result.append({"symbol":s,"price":float(partial[4]),"candidate":v["candidate"],"trades":v["trades"],"blocked_btc":v["blocked_btc"]})
    trades=[dict(t,symbol=r["symbol"]) for r in result for t in r["trades"]]
    trades.sort(key=lambda t:(t["exit_bar"],t["symbol"]))
    pnl=sum(t["net_r"]*10 for t in trades)
    active=[dict(r["candidate"],symbol=r["symbol"]) for r in result if r["candidate"]]
    snap={"status":"READY","mode":"PAPER_ONLY","asof":time.time(),"start":start,"btc_price":float(market["BTCUSDT"][1][4]),"btc_return12":btc_mom,"scanned":5,"traded_universe":4,"rows":result,"active":active,"trades":trades,"closed":len(trades),"tp2":sum(t["exit"]=="TP2" for t in trades),"sl":sum(t["exit"]=="SL" for t in trades),"tp1":sum(t["hit1"] for t in trades)+sum(t["hit1"] for t in active),"paper_pnl":pnl,"paper_balance":1000+pnl}
    save("snapshot.json",snap)
    with LOCK: STATE.clear(); STATE.update(snap)
    print("PROFIT PILOT SCAN OK 5/5 closed="+str(len(trades))+" fresh="+str(sum(t["fresh"] for t in active))+" pnl="+str(round(pnl,2)),flush=True)
def worker():
    while True:
        try: cycle()
        except Exception as e:
            with LOCK:
                STATE.update(status="BLOCKED",error=str(e),error_at=time.time())
            print("PROFIT PILOT BLOCKED "+str(e),flush=True)
        time.sleep(180)
def stamp(x):
    return time.strftime("%Y-%m-%d %H:%M UTC",time.gmtime(x))
def num(x): return format(float(x),".8g")
def page(s):
    status=s["status"]
    stale=status!="READY" or time.time()-s.get("asof",0)>360
    def e(x): return html.escape(str(x))
    def row(cells): return "<tr>"+"".join("<td>"+e(x)+"</td>" for x in cells)+"</tr>"
    def table(headers,rows): return "<table><thead><tr>"+"".join("<th>"+e(x)+"</th>" for x in headers)+"</tr></thead><tbody>"+("".join(rows) or '<tr><td colspan="9">Henüz kayıt yok</td></tr>')+"</tbody></table>"
    fresh=[];tracking=[]
    for p in s.get("active",[]):
        a=row([p["symbol"],p["side"],num(p["entry"]),num(p["current_price"]),num(p["tp1"]),num(p["tp"]),num(p["sl"]),p["status"],stamp(p["entry_time"]/1000)])
        tracking.append(a)
        if p["fresh"] and not stale: fresh.append(a)
    trades=[row([p["symbol"],p["side"],stamp(p["entry_time"]/1000),num(p["entry"]),num(p["tp1"]),num(p["tp2"]),num(p["sl"]),p["exit"],format(10*p["net_r"],".2f")]) for p in reversed(s.get("trades",[]))]
    hd=["Coin","Yön","Giriş","Fiyat","TP1","TP2","SL","Durum","Saat"]
    msg="Veri doğrulandı" if not stale else "Veri hazır değil / gecikmiş; yeni fırsatlar gizli."
    return f"""<!doctype html><html lang="tr"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta http-equiv="refresh" content="60"><title>Çeto Profit Pilot</title><style>body{{background:#111827;color:#e5e7eb;font:15px system-ui;margin:20px}}h1{{font-size:25px}}h2{{font-size:18px;margin-top:28px}}.box{{background:#1f2937;border-radius:12px;padding:16px;margin:12px 0}}.scroll{{overflow:auto}}table{{border-collapse:collapse;width:100%;white-space:nowrap}}td,th{{padding:10px;text-align:left;border-bottom:1px solid #374151}}small{{color:#a5b4c8}}</style><h1>Çeto Profit Pilot · 2R</h1><div class="box"><b>SADECE SANAL TEST — emir göndermez</b><p>{e(status)} · {e(msg)}</p><small>{e(s.get("error","")) if stale else stamp(s["asof"])}</small><p>BTC {num(s["btc_price"]) if "btc_price" in s else "—"} · 12s değişim {format(100*s["btc_return12"],"+.2f") if "btc_return12" in s else "—"}%</p><p>Tarama {s.get("scanned",0)}/5 · BTC referans, ETH/SOL/BNB/XRP işlem adayı</p><p>Sanal bakiye <b>{s.get("paper_balance",1000):.2f} $</b> · Net {s.get("paper_pnl",0):+.2f} $</p><p>Kapanan {s.get("closed",0)} · TP1 {s.get("tp1",0)} · TP2 {s.get("tp2",0)} · SL {s.get("sl",0)}</p><small>1H kapanış, 4H/1D yön, 12s BTC filtresi, 10$ sabit risk; %0,14 maliyet varsayımı. Funding/teminat hariç. TP1 gözlem, çıkış TP2 veya SL.</small></div><h2>Henüz TP1/TP2/SL görmemiş giriş fırsatları</h2><div class="box scroll">{table(hd,fresh)}</div><h2>Takip edilen sanal pozisyonlar (eski sinyaller dahil)</h2><div class="box scroll">{table(hd,tracking)}</div><h2>Kapanmış sanal işlemler</h2><div class="box scroll">{table(["Coin","Yön","Saat","Giriş","TP1","TP2","SL","Sonuç","Net $"],trades)}</div><small>İlk açılıştan itibaren mum kapanışlarına göre simülasyon. Kesinti sonrası veri tamamlanır; gerçek gerçekleşme veya anlık işlem garantisi değildir.</small></html>"""
class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        with LOCK: s=dict(STATE)
        route=urllib.parse.urlsplit(self.path).path
        if route=="/health": content=b"OK"; mime="text/plain"
        elif route=="/api/status":
            if s.get("status")!="READY" or time.time()-s.get("asof",0)>360:
                s["active"]=[dict(p,fresh=False) for p in s.get("active",[])]
            content=json.dumps(s,allow_nan=False).encode();mime="application/json"
        elif route=="/": content=page(s).encode();mime="text/html; charset=utf-8"
        else: self.send_error(404);return
        self.send_response(200);self.send_header("Content-Type",mime);self.send_header("Cache-Control","no-store");self.send_header("Content-Length",str(len(content)));self.end_headers();self.wfile.write(content)
if __name__=="__main__":
    if not os.path.ismount("/data"):
        raise RuntimeError("Persistent /data volume required")
    old=load("snapshot.json",None)
    if old: STATE.update(old,status="BOOTING")
    threading.Thread(target=worker,daemon=True).start()
    print("PROFIT PILOT HTTP ready; paper only",flush=True)
    ThreadingHTTPServer(("0.0.0.0",int(os.environ.get("PORT",8080))),Handler).serve_forever()
