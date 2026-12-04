"""ÇETO scanner v2: bounded requests, compact exact-window cache, cancellation."""
from email.utils import parsedate_to_datetime
import os, sys, json, time, threading, http.client, urllib.parse, zlib
from concurrent.futures import ThreadPoolExecutor, as_completed
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from pathlib import Path
from engine import bars, indicators, market, scan
from pump_radar import run_radar, initial_state
from multi_engine import evaluate
import guardian

ROOT=Path(__file__).resolve().parent
F='https://fapi.binance.com'; S='https://api.binance.com'
LOCK=threading.Lock()
RATE=threading.Lock()
CANCEL=threading.Event()
LOCAL=threading.local()
NEXT=0.0
BLOCKED={}
COOLDOWN=guardian.PATH.with_name('binance-cooldown.json')
META={}
VERSION='guardian-f4'
AUTO=os.environ.get('CETO_AUTO_SCAN','0')=='1'
LAST_START=0.0
MIN_RETRY=60

def restore_cooldown():
    try:
        blocks=json.loads(COOLDOWN.read_text())
        for host,until in blocks.items():
            if isinstance(until,(int,float)) and time.time()<until<float('inf'): BLOCKED[host]=float(until)
    except (OSError,ValueError,TypeError,AttributeError): pass
    # Carry an already observed upstream retry deadline over a migration/restart.
    value=os.environ.get('CETO_FAPI_RETRY_UNTIL','')
    try:
        if time.time()<float(value)<float('inf'): BLOCKED['fapi.binance.com']=max(BLOCKED.get('fapi.binance.com',0),float(value))
    except ValueError: pass

def set_block(host,delay):
    with RATE:
        BLOCKED[host]=max(BLOCKED.get(host,0),time.time()+delay)
        try:
            COOLDOWN.parent.mkdir(parents=True,exist_ok=True)
            tmp=COOLDOWN.with_suffix('.tmp')
            tmp.write_text(json.dumps(BLOCKED))
            os.replace(tmp,COOLDOWN)
        except OSError as exc: print('Binance cooldown storage:',type(exc).__name__,flush=True)

def retry_delay(value,status,now=None):
    now=time.time() if now is None else now
    try:
        seconds=float(value)
        if not 0 <= seconds < float('inf'): raise ValueError()
        return max(MIN_RETRY,seconds)
    except (ValueError,TypeError):
        try: return max(MIN_RETRY,parsedate_to_datetime(value).timestamp()-now)
        except (TypeError,ValueError,OverflowError): return 3600 if status==418 else MIN_RETRY

def blocked_until():
    with RATE:
        now=time.time()
        return max((int(x)+1 for x in BLOCKED.values() if x>now),default=None)

def data_status():
    until=blocked_until()
    return dict(retry_at=until*1000 if until else None, auto_scan=AUTO and guardian.persistent())

def exchange_meta(base,path,ttl):
    key=(base,path)
    old=META.get(key)
    if old and old[0]>time.monotonic(): return old[1]
    result=get(base,path)
    META[key]=(time.monotonic()+ttl,result)
    return result

CACHE={}
WORKERS=10
STARTED=0.0
RADAR=initial_state()

def fresh():
    return dict(running=False,done=0,total=0,rows=[],errors=[],market=None,
                message='Tarama başlatılmadı.',cutoff=None,elapsed_seconds=0,
                version=VERSION,cancelled=False)
STATE=fresh()

class Stopped(Exception): pass
class RateLimited(Exception): pass

def check():
    if CANCEL.is_set(): raise Stopped('Tarama durduruldu')

def reserve(host):
    global NEXT
    while True:
        check()
        with RATE:
            now=time.monotonic()
            if time.time()<BLOCKED.get(host,0):
                raise RateLimited('Binance hız sınırı; tekrar denemeden önce bekleyin')
            wait=max(0,NEXT-now)
            if wait==0:
                NEXT=now+.35
                return
        CANCEL.wait(min(wait,.35))

def connection(host):
    if not hasattr(LOCAL,'connections'): LOCAL.connections={}
    if host not in LOCAL.connections:
        LOCAL.connections[host]=http.client.HTTPSConnection(host,timeout=7)
    return LOCAL.connections[host]

def disconnect(host):
    if hasattr(LOCAL,'connections'):
        conn=LOCAL.connections.pop(host,None)
        if conn: conn.close()

def get(base,path,**params):
    host=urllib.parse.urlsplit(base).hostname
    target=path+('?' + urllib.parse.urlencode(params) if params else '')
    last=None
    for attempt in range(2):
        reserve(host)
        try:
            conn=connection(host)
            conn.request('GET',target,headers={'User-Agent':'Ceto-Scanner/2.0','Accept':'application/json','Accept-Encoding':'gzip'})
            res=conn.getresponse()
            status=res.status
            retry=res.getheader('Retry-After')
            used=res.getheader('X-MBX-USED-WEIGHT-1M')
            encoding=res.getheader('Content-Encoding')
            body=res.read(8_000_001)
            if len(body)>8_000_000:
                disconnect(host)
                raise RuntimeError('Binance yanıtı çok büyük')
            if res.will_close: disconnect(host)
            if status in (418,429):
                delay=retry_delay(retry,status)
                set_block(host,delay)
                print(f'Binance limit {status} {host}; cooldown={delay:.0f}s',flush=True)
                raise RateLimited(f'Binance HTTP {status}; hız sınırı, {delay:.0f}s bekleme')
            if status>=500: raise OSError(f'HTTP {status}')
            if status!=200: raise RuntimeError(f'Binance HTTP {status}: {path}')
            # Leave headroom for other processes sharing the egress IP.
            if used and used.isdigit() and int(used)>=1000: set_block(host,MIN_RETRY)
            if encoding=='gzip': body=zlib.decompress(body,16+zlib.MAX_WBITS)
            check()
            return json.loads(body)
        except (OSError,http.client.HTTPException) as exc:
            last=exc
            disconnect(host)
            if attempt==0: CANCEL.wait(.35)
    raise RuntimeError(f'Binance bağlantı hatası: {path}: {last}')

def candles(symbol,interval,cutoff,spot=False):
    check()
    span={'1h':3600000,'4h':14400000}[interval]
    bucket=cutoff//span*span
    key=(symbol,interval,spot)
    old=CACHE.get(key)
    if old and old[0]==bucket:
        raw=json.loads(zlib.decompress(old[1]))
    else:
        base=S if spot else F
        endpoint='/api/v3/klines' if spot else '/fapi/v1/klines'
        def fetch(**kwargs):
            return [x[:7] for x in get(base,endpoint,symbol=symbol,interval=interval,endTime=bucket-1,**kwargs)]
        raw=[]
        if old and 0<bucket-old[0]<=span*24:
            previous=json.loads(zlib.decompress(old[1]))
            delta=(bucket-old[0])//span
            new=fetch(startTime=old[0],limit=delta)
            if len(new)==delta and all(int(x[0])==old[0]+i*span for i,x in enumerate(new)):
                raw=(previous+new)[-499:]
        if not raw: raw=fetch(limit=499)
        if not raw or int(raw[-1][6])!=bucket-1:
            raise ValueError('Son kapanmış mum eksik')
        if any(int(y[0])-int(x[0])!=span for x,y in zip(raw,raw[1:])):
            raise ValueError('Mum geçmişinde boşluk var')
        CACHE[key]=(bucket,zlib.compress(json.dumps(raw,separators=(',',':')).encode(),1))
    return indicators(bars(raw,cutoff))

def elapsed(): return round(max(0,time.monotonic()-STARTED),1)

def run(limit):
    pool=None
    try:
        cutoff=int(get(F,'/fapi/v1/time')['serverTime'])//3600000*3600000
        info=exchange_meta(F,'/fapi/v1/exchangeInfo',6*3600)
        symbols=[]
        for s in info['symbols']:
            if s.get('status')!='TRADING' or s.get('contractType')!='PERPETUAL' or s.get('quoteAsset')!='USDT': continue
            fs={x['filterType']:x for x in s['filters']}
            if 'PRICE_FILTER' in fs and 'LOT_SIZE' in fs:
                symbols.append((s['symbol'],float(fs['PRICE_FILTER']['tickSize']),float(fs['LOT_SIZE']['minQty'])))
        ticks=exchange_meta(F,'/fapi/v1/ticker/24hr',60)
        vols={x['symbol']:float(x['quoteVolume']) for x in ticks}
        prices={x['symbol']:float(x['lastPrice']) for x in ticks if x.get('lastPrice')}
        if limit==20:
            symbols=sorted((x for x in symbols if x[0] in guardian.SYMBOLS))
        elif limit:
            symbols.sort(key=lambda x:(-vols.get(x[0],0),x[0]))
            symbols=symbols[:limit]
        else: symbols.sort()
        with LOCK: STATE.update(total=len(symbols),cutoff=cutoff,message='BTC piyasa verileri alınıyor…')
        pool=ThreadPoolExecutor(max_workers=WORKERS)
        a=pool.submit(candles,'BTCUSDT','1h',cutoff,True)
        b=pool.submit(candles,'BTCUSDT','4h',cutoff,True)
        btc1,btc4=a.result(),b.result()
        with LOCK: STATE.update(market=market(btc1,btc4),message='Tarama sürüyor')
        active={s[0] for s in symbols}
        # Keep the previous raw window for incremental updates; drop delisted symbols.
        if not limit:
            for key in list(CACHE):
                if not key[2] and key[0] not in active: CACHE.pop(key,None)
        def work(item):
            check()
            s,tick,minqty=item
            h=candles(s,'1h',cutoff)
            row=evaluate(s,h,candles(s,'4h',cutoff),btc1,btc4,tick,minqty,prices.get(s))
            return guardian.apply(row,h,cutoff,record='--self-test' not in sys.argv)
        jobs={pool.submit(work,s):s[0] for s in symbols}
        for fut in as_completed(jobs):
            if CANCEL.is_set():
                for task in jobs: task.cancel()
                break
            try:
                row=fut.result()
                with LOCK: STATE['rows'].append(row); STATE['done']+=1
            except Stopped:
                break
            except RateLimited as e:
                with LOCK:
                    STATE['errors'].append(dict(symbol=jobs[fut],error=str(e)))
                    STATE['done']+=1
                    STATE['message']=str(e)
                CANCEL.set()
                for task in jobs: task.cancel()
                break
            except Exception as e:
                with LOCK:
                    STATE['errors'].append(dict(symbol=jobs[fut],error=str(e)))
                    STATE['done']+=1
        with LOCK:
            if CANCEL.is_set():
                STATE['cancelled']=True
                if not STATE['message'].startswith('Binance'): STATE['message']='Tarama durduruldu; sonuçlar kısmi.'
            else:
                STATE['message']='Tarama tamamlandı' if not STATE['errors'] else 'Tarama tamamlandı; bazı pariteler değerlendirilemedi.'
    except Stopped:
        with LOCK: STATE.update(cancelled=True,message='Tarama durduruldu; sonuçlar kısmi.')
    except Exception as e:
        with LOCK: STATE['message']='Tarama başarısız: '+str(e)
    finally:
        if pool: pool.shutdown(wait=True,cancel_futures=True)
        with LOCK:
            STATE.update(running=False,elapsed_seconds=elapsed())
            print(f"GUARDIAN done={STATE['done']}/{STATE['total']} valid={len(STATE['rows'])} errors={len(STATE['errors'])} seconds={STATE['elapsed_seconds']} message={STATE['message']}",flush=True)

def start(limit):
    global STARTED,LAST_START
    with LOCK:
        if STATE['running'] or RADAR['running']: return 409,'Başka bir tarama sürüyor'
        if blocked_until(): return 429,'Binance bekleme süresi bitmedi'
        if time.monotonic()-LAST_START<60 and LAST_START: return 429,'Yeni tarama için 60 sn bekle'
        LAST_START=time.monotonic()
        CANCEL.clear(); STARTED=time.monotonic()
        STATE.clear(); STATE.update(fresh(),running=True,message='Binance verileri alınıyor…')
    threading.Thread(target=run,args=(limit,),daemon=True).start()
    return 200,None

def auto_runner():
    while True:
        now=time.time()
        # Wait for official close publication; no overlapping scans or retry storms.
        target=int((now-30)//3600)*3600+3630
        time.sleep(max(1,target-now))
        start(20)

class Handler(BaseHTTPRequestHandler):
    def reply(self,data,code=200,mime='application/json; charset=utf-8'):
        payload=json.dumps(data,ensure_ascii=False,allow_nan=False).encode() if mime.startswith('application/json') else data
        self.send_response(code); self.send_header('Content-Type',mime); self.send_header('Cache-Control','no-store')
        self.send_header('Content-Length',str(len(payload))); self.end_headers()
        try: self.wfile.write(payload)
        except (BrokenPipeError,ConnectionResetError): pass
    def do_GET(self):
        path=urllib.parse.urlsplit(self.path).path.rstrip('/') or '/'
        if path in ('/','/index.html'): return self.reply((ROOT/'index.html').read_bytes(),mime='text/html; charset=utf-8')
        if path=='/radar': return self.reply((ROOT/'radar.html').read_bytes(),mime='text/html; charset=utf-8')
        if path=='/favicon.ico': return self.reply(b'',204,'image/x-icon')
        if path in ('/api/status','/api/radar/status'):
            with LOCK:
                data=json.loads(json.dumps(STATE if path=='/api/status' else RADAR))
                if path=='/api/status' and data['running']: data['elapsed_seconds']=elapsed()
            return self.reply(data)
        if path=='/api/guardian': return self.reply(dict(guardian.status(),**data_status()))
        if path=='/health': return self.reply({'ok':True,'version':VERSION})
        self.reply({'error':'Bulunamadı'},404)
    def do_POST(self):
        path=urllib.parse.urlsplit(self.path).path.rstrip('/')
        if path=='/api/stop':
            with LOCK:
                running=STATE['running']
                if running: CANCEL.set()
            return self.reply({'ok':running})
        if path not in ('/api/scan','/api/radar/scan'): return self.reply({'error':'Bulunamadı'},404)
        try:
            n=int(self.headers.get('Content-Length',0))
            if not 0<=n<=4096: raise ValueError()
            data=json.loads(self.rfile.read(n) or b'{}')
            if not isinstance(data,dict): raise ValueError()
            limit=int(data.get('limit',20))
            if limit not in (0,20,25,100): raise ValueError()
        except Exception: return self.reply({'error':'Geçersiz tarama kapsamı'},400)
        if path=='/api/scan':
            code,error=start(limit)
            return self.reply({'error':error,**data_status()},code) if error else self.reply({'ok':True})
        with LOCK:
            busy=STATE['running'] or RADAR['running']
            if blocked_until(): return self.reply({'error':'Binance bekleme süresi bitmedi',**data_status()},429)
            if not busy:
                CANCEL.clear()
                RADAR.clear(); RADAR.update(initial_state()); RADAR.update(running=True,message='Binance verileri alınıyor…')
        if busy: return self.reply({'error':'Başka bir tarama sürüyor'},409)
        threading.Thread(target=run_radar,args=(get,limit,RADAR,LOCK),daemon=True).start()
        return self.reply({'ok':True})
    def log_message(self,fmt,*args):
        if '/api/status' not in self.path: print(self.command,self.path.split('?')[0],flush=True)

def self_test():
    global get,STARTED
    real_get=get
    cutoff=14400000*1000
    calls=[]
    def fake(base,path,**p):
        calls.append((path,dict(p)))
        if path.endswith('/time'): return {'serverTime':cutoff+1000}
        if path.endswith('/exchangeInfo'):
            return {'symbols':[dict(symbol=f'TEST{i}USDT',status='TRADING',contractType='PERPETUAL',quoteAsset='USDT',filters=[dict(filterType='PRICE_FILTER',tickSize='.01'),dict(filterType='LOT_SIZE',minQty='.001')]) for i in range(25)]}
        if path.endswith('/ticker/24hr'): return [dict(symbol=f'TEST{i}USDT',quoteVolume=str(i),lastPrice='100') for i in range(25)]
        span=3600000 if p['interval']=='1h' else 14400000
        end=p['endTime']+1
        n=p['limit']
        first=p.get('startTime',end-span*n)
        return [[first+i*span,'100','102','99',str(100+(first//span+i)%11*.1),'500',first+(i+1)*span-1] for i in range(n)]
    try:
        get=fake; CANCEL.clear(); STARTED=time.monotonic()
        STATE.clear(); STATE.update(fresh(),running=True)
        run(25)
        assert STATE['done']==25 and len(STATE['rows'])==25 and not STATE['errors'],(STATE['message'],STATE['errors'][:3])
        assert all(len(r['motors'])==5 and r['side']=='BEKLE' for r in STATE['rows'])
        guardian.self_test()
        first_rows={r['symbol']:r for r in STATE['rows']}
        first_calls=len([c for c in calls if c[0].endswith('/klines')])
        assert first_calls==52,first_calls
        STATE.clear(); STATE.update(fresh(),running=True); STARTED=time.monotonic()
        run(25)
        assert {r['symbol']:r for r in STATE['rows']}==first_rows
        assert len([c for c in calls if c[0].endswith('/klines')])==52
        cutoff+=3600000
        inc=candles('TEST0USDT','1h',cutoff)
        assert calls[-1][1]['limit']==1
        CACHE.pop(('TEST0USDT','1h',False))
        full=candles('TEST0USDT','1h',cutoff)
        assert inc==full
        CANCEL.set()
        try: candles('TEST0USDT','1h',cutoff); raise AssertionError('cancel not checked')
        except Stopped: pass
        print('SELFTEST PASS F2: five motor evaluations per symbol, 25 symbols, same-hour identical results, no duplicate requests, exact incremental window, cancellation',flush=True)
    finally:
        get=real_get; CACHE.clear(); CANCEL.clear()

if __name__=='__main__':
    if '--self-test' in sys.argv: self_test(); sys.exit(0)
    server=ThreadingHTTPServer(('0.0.0.0',int(os.environ.get('PORT','8765'))),Handler)
    restore_cooldown()
    print('ÇETO '+VERSION+' ready',flush=True)
    if AUTO and guardian.persistent(): threading.Thread(target=auto_runner,daemon=True).start()
    if os.environ.get('CETO_SMOKE')=='1': start(20)
    try: server.serve_forever()
    except KeyboardInterrupt: server.server_close()
