"""Paper-only hourly pilot. Read-only public Binance market data."""
import os, time, json, threading, urllib.request, urllib.parse, urllib.error, html
from pathlib import Path
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from profit_engine_v1 import replay, HOUR
import regime_engine
SCAN_EVENT=threading.Event()
LAST_SCAN=0.0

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
    regimes=regime_engine.btc_map(btc)
    regime_now=regimes[int(btc[-1][0])]
    new_start=load("regime_start.json",None)
    if new_start is None:
        new_start={"start_ms":hour,"created":time.time()}
        save("regime_start.json",new_start)
    legacy=[]
    result=[]
    for s in SYMBOLS[1:]:
        bars,partial=market[s]
        old=replay(bars,start["start_ms"],float(partial[4]),float(partial[2]),float(partial[3]),symbol=s,btc_klines=btc)
        legacy.append({"symbol":s,**old})
        v=regime_engine.replay(bars,new_start["start_ms"],float(partial[4]),float(partial[2]),float(partial[3]),symbol=s,market=regimes)
        # Current intrabar touch is excluded from fresh list immediately.
        result.append({"symbol":s,"price":float(partial[4]),"candidate":v["candidate"],"trades":v["trades"],"blocked_btc":v["blocked_btc"]})
    trades=[dict(t,symbol=r["symbol"]) for r in result for t in r["trades"]]
    trades.sort(key=lambda t:(t["exit_bar"],t["symbol"]))
    pnl=sum(t["net_r"]*10 for t in trades)
    active=[dict(r["candidate"],symbol=r["symbol"]) for r in result if r["candidate"]]
    snap={"status":"READY","mode":"PAPER_ONLY","asof":time.time(),"start":start,"btc_price":float(market["BTCUSDT"][1][4]),"btc_return12":btc_mom,"scanned":5,"traded_universe":4,"rows":result,"active":active,"trades":trades,"closed":len(trades),"tp2":sum(t["exit"]=="TP2" for t in trades),"sl":sum(t["exit"]=="SL" for t in trades),"tp1":sum(t["hit1"] for t in trades)+sum(t["hit1"] for t in active),"paper_pnl":pnl,"paper_balance":1000+pnl}
    old_trades=[dict(t,symbol=r["symbol"]) for r in legacy for t in r["trades"]]
    old_pnl=sum(10*t["net_r"] for t in old_trades)
    snap.update(start=new_start,regime=regime_now[0],btc_return48=regime_now[2],legacy={"start":start,"closed":len(old_trades),"paper_pnl":old_pnl,"trades":old_trades,"active":[dict(r["candidate"],symbol=r["symbol"]) for r in legacy if r["candidate"]]})
    save("regime_snapshot.json",snap)
    with LOCK: STATE.clear(); STATE.update(snap)
    print("REGIME PILOT SCAN OK 5/5 regime="+regime_now[0]+" legacy_closed="+str(len(old_trades))+" closed="+str(len(trades))+" fresh="+str(sum(t["fresh"] for t in active))+" pnl="+str(round(pnl,2)),flush=True)
def worker():
    global LAST_SCAN
    while True:
        with LOCK: LAST_SCAN=time.monotonic(); STATE["scanning"]=True
        try: cycle()
        except Exception as e:
            with LOCK:
                STATE.update(status="BLOCKED",error=str(e),error_at=time.time())
            print("PROFIT PILOT BLOCKED "+str(e),flush=True)
        finally:
            with LOCK: STATE["scanning"]=False
        SCAN_EVENT.wait(180)
        SCAN_EVENT.clear()
def stamp(x):
    return time.strftime("%Y-%m-%d %H:%M UTC",time.gmtime(x))
def num(x): return format(float(x),".8g")
def page(s):
    status=s["status"]
    stale=status!="READY" or time.time()-s.get("asof",0)>360
    def e(x): return html.escape(str(x))
    def tile(k,v,sub="",cls="",wide=False):
        return '<div class="tile'+(' wide' if wide else '')+'"><small>'+e(k)+'</small><b class="'+cls+'">'+e(v)+'</b><small>'+e(sub)+'</small></div>'
    def card(p,closed=False):
        side=p["side"]
        kind="up" if side=="LONG" else "down"
        labels={"FRESH":"Giriş fırsatı","UNVERIFIED":"Doğrulanmadı","TOUCHED":"Seviye görüldü","BTC_BLOCKED":"BTC filtresi","STALE":"Giriş uzak / eski"}
        if closed:
            status_text=p["exit"]+(" · TP1 görüldü" if p.get("hit1") else "")
            fields=[("Giriş",num(p["entry"])),("SL",num(p["sl"])),("TP1",num(p["tp1"])),("TP2",num(p["tp2"]))]
            net=10*p["net_r"]
            bottom='<p class="'+("up" if net>=0 else "down")+'"><b>'+e(format(net,"+.2f"))+' $</b></p>'
        else:
            status_text=labels.get(p["status"],p["status"])
            fields=[("Giriş",num(p["entry"])),("Güncel fiyat",num(p["current_price"]) if not stale else "Veri eski"),("SL",num(p["sl"])),("TP1",num(p["tp1"])),("TP2",num(p["tp"])),("Motor",p.get("motor","2R"))]
            bottom='<small>'+e("TP1 görüldü" if p.get("hit1") else "TP1 henüz görülmedi")+'</small>'
        cells=''.join('<div><small>'+e(k)+'</small><b>'+e(v)+'</b></div>' for k,v in fields)
        return '<article class="trade"><div class="head"><b class="'+kind+'">'+e(p["symbol"]+" · "+side)+'</b><b>'+e(p.get('motor','2R'))+'</b></div><p>'+e(status_text)+'</p><div class="grid">'+cells+'</div><p><small>'+e(stamp(p["entry_time"]/1000))+'</small></p>'+bottom+'</article>'
    active=s.get("active",[])
    fresh=[p for p in active if p.get("fresh") and not stale]
    other=[p for p in active if p not in fresh]
    trades=list(reversed(s.get("trades",[])))
    def cards(rows,closed=False):
        return ''.join(card(p,closed) for p in rows) or '<p class="muted">Henüz kayıt yok.</p>'
    mom=s.get("btc_return12")
    kind="neutral" if mom is None or mom==0 else "up" if mom>0 else "down"
    name="Veri bekleniyor…" if stale or mom is None else "▲ BTC pozitif" if mom>0 else "▼ BTC negatif" if mom<0 else "◆ BTC nötr"
    if stale: kind="stale"
    regimes={"UP":"▲ YÜKSELEN PİYASA","DOWN":"▼ DÜŞEN PİYASA","RANGE":"◆ YATAY PİYASA","MIXED":"◆ KARARSIZ — yeni giriş yok"}
    if not stale and s.get("regime") in regimes:
        name=regimes[s["regime"]];kind={"UP":"up","DOWN":"down","RANGE":"neutral","MIXED":"neutral"}[s["regime"]]
    n=s.get("closed",0); wins=s.get("tp2",0); pnl=s.get("paper_pnl",0)
    pct=100*pnl/1000
    tiles=tile("BTC / USDT · Binance Futures",num(s["btc_price"]) if "btc_price" in s else "—","12 saat: "+(format(100*mom,"+.2f")+"%" if mom is not None else "—"),wide=True)
    tiles+=tile("TP2 başarı oranı",format(100*wins/n,".1f")+"%" if n else "—",str(n)+" kapanan sanal işlem")
    tiles+=tile("Net portföy getirisi",format(pct,"+.2f")+"%",format(pnl,"+.2f")+" USDT","up" if pnl>0 else "down" if pnl<0 else "")
    tiles+=tile("Sanal bakiye",format(s.get("paper_balance",1000),".2f")+" $","1.000 $ başlangıç · 10 $ sabit risk",wide=True)
    tiles+=tile("TP1 / TP2",str(s.get("tp1",0))+" / "+str(wins),"TP1 gözlem · TP2 tam çıkış")
    tiles+=tile("SL",str(s.get("sl",0)),"Kapanan stop işlemleri")
    note="Veri doğrulandı" if not stale else "Veri hazır değil / gecikmiş; yeni fırsatlar gizli."
    last=stamp(s["asof"]) if s.get("asof") else "—"
    legacy=s.get("legacy",{});legacy_trades=legacy.get("trades",[])
    archive=cards(list(reversed(legacy_trades))[:30],True)
    old_net=format(legacy.get("paper_pnl",0),"+.2f") if legacy else "—"
    scan_label="Taranıyor…" if s.get("scanning") else "Şimdi Tara"
    return f"""<!doctype html><html lang="tr"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta http-equiv="refresh" content="60"><title>Çeto Profit Pilot · V16.5 arayüzü</title><style>body{{font:16px system-ui;background:#101722;color:#e5edf7;margin:16px}}main{{max-width:860px;margin:auto}}h1{{color:#73e2ba;font-size:24px}}h2{{font-size:19px}}section{{background:#1c2839;border-radius:12px;padding:14px;margin:12px 0}}button{{background:#73e2ba;color:#10231e;font:bold 18px system-ui;width:100%;padding:14px;border:0;border-radius:10px;cursor:pointer}}small,.muted{{color:#abb8cd}}a{{color:#73e2ba}}.dashboard{{background:#172434;border:1px solid #32465b}}.hero{{padding:15px;border-radius:10px;background:#253449;border-left:5px solid #e9b65a;margin-bottom:12px}}.hero.up{{background:#133b31;border-color:#73e2ba}}.hero.down{{background:#40252e;border-color:#ff8989}}.hero.stale{{border-color:#95a5ba}}.hero b{{display:block;font-size:25px;line-height:1.15;margin:5px 0}}.up{{color:#73e2ba}}.down{{color:#ff8989}}.grid{{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:9px}}.tile,.trade{{background:#101722;border-radius:9px;padding:12px;min-width:0}}.tile b{{font-size:23px;display:block;margin:4px 0;overflow-wrap:anywhere;font-variant-numeric:tabular-nums}}.wide{{grid-column:1/-1}}.trade{{margin:9px 0}}.head{{display:flex;justify-content:space-between;gap:8px;flex-wrap:wrap}}.trade .grid b{{display:block;overflow-wrap:anywhere;margin:3px 0}}.foot{{display:flex;justify-content:space-between;gap:8px;flex-wrap:wrap;margin-top:10px;font-size:13px}}details summary{{cursor:pointer;font-weight:bold;font-size:19px}}@media(max-width:370px){{.tile b{{font-size:19px}}}}</style><main><h1>🛡 Çeto Profit Pilot · 2R</h1><small>SANAL İŞLEM • V16.5 arayüzü • Emir göndermez</small><section class="dashboard"><div class="hero {kind}"><small>GENEL PİYASA YÖNÜ · BTC</small><b>{e(name)}</b><small>48 saat hareket + 4H / 1D trend · 12 saat BTC giriş koruması</small></div><div class="grid">{tiles}</div><div class="foot"><span>{e(last)}</span><a href="#history">Detaylı performans →</a></div></section><section><button id="scan" onclick="scanNow()">{scan_label}</button><p id="scanmsg"></p><p>Tarama durumu: {e(note)}</p><small>Otomatik tarama · yaklaşık 3 dk · {s.get("scanned",0)}/5 · BTC referans</small><p><small>{e(s.get("error","")) if stale else ""}</small></p></section><section><h2>🔒 Sabit aktif giriş fırsatları</h2><small>TP1/TP2/SL görmemiş ve girişe yakın doğrulanmış adaylar.</small>{cards(fresh)}</section><section><h2>Takip edilen diğer sanal işlemler</h2><small>Giriş, TP ve SL seviyeleri sabit. Bu bölüm yeni giriş önerisi değildir.</small>{cards(other)}</section><section id="history"><details open><summary>Son kapanan sanal işlemler ({n})</summary>{cards(trades[:30],True)}</details><small>Tüm kayıtlar korunur. Ekranda son 30 işlem. <a href="/api/status">Tüm veriler</a></small></section><section><details><summary>Önceki 2R pilot · {e(old_net)} $</summary><p>Bağımsız eski portföy, yeni motorlara dahil değil.</p>{archive}</details></section><small>1H kapanış · 4H/1D yön · 12 saat BTC filtresi · %0,14 maliyet varsayımı; funding/teminat hariç. TP1 gözlem; TP2 veya SL tam çıkış. Mum kapanışlarıyla simülasyon, gerçek gerçekleşme garantisi değildir. Yeni rejim seçimi ileriye dönük deneydir.</small></main><script>async function scanNow(){{const b=document.getElementById("scan");b.disabled=true;try{{let r=await fetch("/api/scan",{{method:"POST"}}),j=await r.json();document.getElementById("scanmsg").textContent=j.message;}}catch(e){{document.getElementById("scanmsg").textContent="Bağlantı hatası";}}finally{{b.disabled=false;}}}}</script></html>"""
class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        if urllib.parse.urlsplit(self.path).path!="/api/scan": self.send_error(404);return
        with LOCK:
            busy=STATE.get("scanning") or SCAN_EVENT.is_set()
            remaining=max(0,180-(time.monotonic()-LAST_SCAN))
            if busy: msg="Tarama zaten çalışıyor."
            elif remaining>0: msg="Otomatik tarama aralığı aktif; yeni veri için yaklaşık "+str(int(remaining)+1)+" sn."
            else: SCAN_EVENT.set();msg="Tarama isteği alındı."
        data=json.dumps({"message":msg},ensure_ascii=False).encode()
        self.send_response(200);self.send_header("Content-Type","application/json; charset=utf-8");self.send_header("Content-Length",str(len(data)));self.end_headers();self.wfile.write(data)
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
    old=load("regime_snapshot.json",None)
    if old: STATE.update(old,status="BOOTING")
    threading.Thread(target=worker,daemon=True).start()
    print("PROFIT PILOT HTTP ready; paper only",flush=True)
    ThreadingHTTPServer(("0.0.0.0",int(os.environ.get("PORT",8080))),Handler).serve_forever()
