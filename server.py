import os, json, time, threading, urllib.request, urllib.parse, urllib.error, webbrowser
from concurrent.futures import ThreadPoolExecutor, as_completed
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from pathlib import Path
from engine import bars, indicators, market, scan
from pump_radar import run_radar, initial_state
RADAR=initial_state()
ROOT=Path(__file__).resolve().parent
LOCK=threading.Lock(); RATE=threading.Lock(); LAST=0; STATE={'running':False,'done':0,'total':0,'rows':[],'errors':[],'market':None,'message':'Tarama başlatılmadı.','cutoff':None}; CACHE={}

def get(base,path,**params):
    global LAST
    url=base+path+('?' + urllib.parse.urlencode(params) if params else '')
    for attempt in range(2):
        while True:
            with RATE:
                now=time.monotonic()
                wait=max(0,LAST+.13-now)
                if not wait:
                    LAST=now
                    break
            time.sleep(wait)
        started=time.monotonic()
        try:
            req=urllib.request.Request(url,headers={'User-Agent':'Ceto-V12.2/1.0','Accept':'application/json'})
            with urllib.request.urlopen(req,timeout=6) as f:
                result=json.load(f)
            elapsed=time.monotonic()-started
            if elapsed>2: print(f"Slow Binance request: {path} {params.get('symbol','')} {elapsed:.2f}s",flush=True)
            return result
        except urllib.error.HTTPError as e:
            print(f"Binance HTTP {e.code}: {path} {params.get('symbol','')}",flush=True)
            if e.code in (418,429):
                try: delay=max(10,float(e.headers.get('Retry-After','60')))
                except (ValueError,TypeError): delay=60
                with RATE: LAST=max(LAST,time.monotonic()+delay)
                if e.code==418 or delay>60:
                    raise RuntimeError(f'Binance hız sınırı: {e.code}; bekleme {delay:.0f}s') from e
            elif e.code<500: raise RuntimeError(f'Binance HTTP {e.code}: bölgesel erişim / API hatası') from e
        except (TimeoutError,urllib.error.URLError) as e:
            print(f"Binance connection failure: {path} {params.get('symbol','')} {type(e).__name__}",flush=True)
        if attempt==0: time.sleep(1)
    raise RuntimeError('Binance bağlantısı başarısız veya hız sınırı aşıldı')

F='https://fapi.binance.com'; S='https://api.binance.com'
def candles(symbol,interval,cutoff,spot=False):
    span=3600000 if interval=='1h' else 14400000
    bucket=cutoff//span*span
    key=(symbol,interval,bucket,spot)
    if key not in CACHE:
        raw=get(S if spot else F,'/api/v3/klines' if spot else '/fapi/v1/klines',symbol=symbol,interval=interval,endTime=bucket-1,limit=499)
        a=indicators(bars(raw,cutoff))
        if not a or a[-1]['end']!=bucket-1: raise ValueError('Son kapanmış mum eksik')
        CACHE[key]=a
    return CACHE[key]
def run(limit):
    try:
        cutoff=int(get(F,'/fapi/v1/time')['serverTime']); cutoff=cutoff//3600000*3600000
        # A single snapshot: all pairs evaluated for the same hour, even across a new close.
        for key in list(CACHE):
            span=3600000 if key[1]=='1h' else 14400000
            if key[2]!=cutoff//span*span: CACHE.pop(key,None)
        btc1=candles('BTCUSDT','1h',cutoff,True); btc4=candles('BTCUSDT','4h',cutoff,True)
        m=market(btc1,btc4)
        info=get(F,'/fapi/v1/exchangeInfo'); syms=[]
        for s in info['symbols']:
            if s.get('status')!='TRADING' or s.get('contractType')!='PERPETUAL' or s.get('quoteAsset')!='USDT': continue
            filters={x['filterType']:x for x in s['filters']}; syms.append((s['symbol'],float(filters['PRICE_FILTER']['tickSize']),float(filters['LOT_SIZE']['minQty'])))
        # Sort by turnover for optional short scans; full scan includes all eligible contracts.
        if limit:
            tickers=get(F,'/fapi/v1/ticker/24hr'); vols={x['symbol']:float(x['quoteVolume']) for x in tickers}; syms.sort(key=lambda x:vols.get(x[0],0),reverse=True); syms=syms[:limit]
        else: syms.sort()
        with LOCK: STATE.update(total=len(syms),market=m,cutoff=cutoff,message='Tarama sürüyor')
        def work(item):
            s,tick,minqty=item
            started=time.monotonic()
            try:
                return scan(s,candles(s,'1h',cutoff),candles(s,'4h',cutoff),btc4,tick,minqty)
            finally:
                elapsed=time.monotonic()-started
                if elapsed>3: print(f'Slow scan symbol: {s} {elapsed:.2f}s',flush=True)
        with ThreadPoolExecutor(max_workers=8) as pool:
            jobs={pool.submit(work,s):s[0] for s in syms}
            for fut in as_completed(jobs):
                try:
                    row=fut.result()
                    with LOCK: STATE['rows'].append(row)
                except Exception as e:
                    with LOCK: STATE['errors'].append({'symbol':jobs[fut],'error':str(e)})
                finally:
                    with LOCK: STATE['done']+=1
        print(f"Scan complete: {STATE['done']}/{STATE['total']}, errors={len(STATE['errors'])}",flush=True)
        with LOCK: STATE['message']='Tarama tamamlandı' if not STATE['errors'] else 'Tarama tamamlandı; bazı pariteler değerlendirilemedi.'
    except Exception as e:
        with LOCK: STATE['message']='Tarama başarısız: '+str(e)
    finally:
        with LOCK: STATE['running']=False
class Handler(BaseHTTPRequestHandler):
    def reply(self,data,code=200,mime='application/json; charset=utf-8'):
        payload=json.dumps(data,ensure_ascii=False,allow_nan=False).encode() if mime.startswith('application/json') else data
        self.send_response(code); self.send_header('Content-Type',mime); self.send_header('Cache-Control','no-store'); self.send_header('Content-Length',str(len(payload))); self.end_headers(); self.wfile.write(payload)
    def do_GET(self):
        path=urllib.parse.urlsplit(self.path).path.rstrip('/') or '/'
        if path in ('/','/index.html'): return self.reply((ROOT/'index.html').read_bytes(),mime='text/html; charset=utf-8')
        if path=='/radar': return self.reply((ROOT/'radar.html').read_bytes(),mime='text/html; charset=utf-8')
        if path=='/api/radar/status':
            with LOCK: data=json.loads(json.dumps(RADAR))
            return self.reply(data)
        if path=='/favicon.ico': return self.reply(b'',204,'image/x-icon')
        if path=='/api/status':
            with LOCK: data=json.loads(json.dumps(STATE))
            return self.reply(data)
        self.reply({'error':'Bulunamadı'},404)
    def do_POST(self):
        path=urllib.parse.urlsplit(self.path).path.rstrip('/')
        if path not in ('/api/scan','/api/radar/scan'): return self.reply({'error':'Bulunamadı'},404)
        try:
            data=json.loads(self.rfile.read(min(int(self.headers.get('Content-Length',0)),4096)) or b'{}'); limit=int(data.get('limit',0)); assert limit in (0,25,100)
        except Exception: return self.reply({'error':'Geçersiz tarama kapsamı'},400)
        if path=='/api/radar/scan':
            with LOCK:
                if STATE['running'] or RADAR['running']: return self.reply({'error':'Başka bir tarama sürüyor'},409)
                RADAR.clear(); RADAR.update(initial_state()); RADAR.update(running=True,message='Binance verileri alınıyor…')
            threading.Thread(target=run_radar,args=(get,limit,RADAR,LOCK),daemon=True).start()
            return self.reply({'ok':True})
        with LOCK:
            if STATE['running'] or RADAR['running']: return self.reply({'error':'Başka bir tarama sürüyor'},409)
            STATE.update(running=True,done=0,total=0,rows=[],errors=[],market=None,message='Binance verileri alınıyor…',cutoff=None)
        threading.Thread(target=run,args=(limit,),daemon=True).start(); self.reply({'ok':True})
    def log_message(self,fmt,*args):
        print('%s %s' % (self.command, self.path.split('?')[0]),flush=True)
if __name__=='__main__':
    server=ThreadingHTTPServer(('0.0.0.0',int(os.environ.get('PORT','8765'))),Handler)
    print('ÇETO V12.2 server ready',flush=True)
    # Hosted service: do not open a local browser.
    try: server.serve_forever()
    except KeyboardInterrupt: server.server_close()
