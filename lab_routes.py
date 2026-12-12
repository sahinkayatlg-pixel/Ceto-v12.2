import os,time,json,threading,uuid,math,base64,hmac,re
from http.cookies import SimpleCookie
from http.server import ThreadingHTTPServer,BaseHTTPRequestHandler
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor,as_completed
from urllib.parse import urlparse
from lab_engine import signal,radar,radar_reason,exit_reason,STEP
from lab_market import universe,live,get,cooldown_status,cooldown_remaining,stream_status,radar_row,closed_since,btc_direction
ROOT=Path(__file__).parent; DATA=Path(os.getenv('DATA_DIR','/data/signal-lab')); DATA.mkdir(parents=True,exist_ok=True)
PUBLIC=True
SCAN_INTERVAL=300_000
L=threading.RLock(); state={'running':False,'done':0,'total':0,'errors':0,'error':'','signals':[],'radar':[],'finished':None,'mode':'pullback','ok':0,'groups':[],'results':[],'active_group':None}
try: positions=json.loads((DATA/'positions.json').read_text())
except FileNotFoundError: positions=[]
try: radar_book=json.loads((DATA/'radar.json').read_text())
except (OSError,ValueError): radar_book={}
if not isinstance(radar_book,dict): radar_book={}
try: signal_book=json.loads((DATA/'signals.json').read_text())
except (OSError,ValueError): signal_book={}
if not isinstance(signal_book,dict):signal_book={}
prices_now={}
btc_market={'price':None,'price_time':None,'directions':{},'error':''}
SIGNAL_BATCH=12
signal_retry={}
RADAR_RECHECK=60
RADAR_BATCH=12
radar_retry={}
def save():
    p=DATA/'positions.tmp'; p.write_text(json.dumps(positions,ensure_ascii=False,allow_nan=False)); p.replace(DATA/'positions.json')
def save_signals():
    p=DATA/'signals.tmp';p.write_text(json.dumps(signal_book,ensure_ascii=False,allow_nan=False));p.replace(DATA/'signals.json')
def signal_key(s):return f"{s['symbol']}:{s['tf']}"
def terminal(s):return s.get('status') in ('TP','SL')
def keep_signals(items):
    # One unresolved candidate per symbol / time frame. Original prices never move.
    with L:
        changed=False
        for item in items:
            if not item.get('liquid'):continue
            k=signal_key(item);old=signal_book.get(k)
            if old and (not terminal(old) or item['signal_t']<=old['signal_t'] or item['signal_t']<old.get('closed',0)):continue
            signal_book[k]=dict(item,status='AKTİF',cursor=item['signal_t'],error='',closed=None)
            changed=True
        if changed:save_signals()
def price_snapshot(symbol,now):
    p=prices_now.get(symbol)
    return (p[0],p[1]) if p and now-p[1]<=120000 else (None,p[1] if p else None)
def signal_snapshot():
    now=int(time.time()*1000)
    out=[]
    for old in signal_book.values():
        if terminal(old):continue
        p,t=price_snapshot(old['symbol'],now)
        r=dict(old,last=p,price_time=t)
        q=1 if r['side']=='LONG' else -1
        pending=p is None or now//STEP*STEP>r['cursor'] or bool(r.get('error'))
        outside=p is not None and (q*(p-r['stop'])<=0 or q*(p-r['tp'])>=0)
        r['status']='TEYİT BEKLİYOR' if pending or outside else 'AKTİF'
        r['entry_ready']=not pending and not outside and abs(r['tp']-p)>=1.2*abs(p-r['stop'])
        out.append(r)
    return sorted(out,key=lambda s:-s['score'])
def verify_touches(s,rows):
    q=1 if s['side']=='LONG' else -1
    for r in rows:
        stop=float(r[3])<=s['stop'] if q==1 else float(r[2])>=s['stop']
        tp=float(r[2])>=s['tp'] if q==1 else float(r[3])<=s['tp']
        s['cursor']=int(r[6])+1
        if stop or tp:
            s.update(status='SL' if stop else 'TP',closed=s['cursor'],reason='Aynı mumda TP ve SL; sıra bilinmiyor, ihtiyatlı SL' if stop and tp else 'Kapanmış mumda seviye teması')
            break
    return s
def fixed_monitor():
    while True:
        now=int(time.time()*1000)
        try:
            if not cooldown_remaining():
                ticks=get('/fapi/v1/ticker/24hr')
                with L:
                    for x in ticks:
                        p=float(x['lastPrice']); stamp=int(x.get('closeTime',0))
                        if math.isfinite(p) and p>0 and 0<=now-stamp+5000<=180000:prices_now[x['symbol']]=(p,stamp)
                    btc_market['price'],btc_market['price_time']=price_snapshot('BTCUSDT',int(time.time()*1000))
                    btc_market['error']=''
                    dirs=btc_market['directions']
                if any(dirs.get(tf,{}).get('asof')!=now//ms*ms for tf,ms in [('4h',16*STEP),('1d',96*STEP)]):
                    try:
                        d=btc_direction(now)
                        with L:btc_market['directions']=d
                    except Exception as e:
                        with L:btc_market['error']='BTC yön teyidi: '+str(e)[:140]
                with L:
                    due=sorted((dict(s) for s in signal_book.values() if not terminal(s) and s['cursor']<now//STEP*STEP and now>=signal_retry.get(signal_key(s),0)),key=lambda s:s['cursor'])[:SIGNAL_BATCH]
                for s in due:
                    if cooldown_remaining():break
                    k=signal_key(s)
                    try:
                        rows,_=closed_since(s['symbol'],s['cursor'],now)
                        verify_touches(s,rows);s['error']=''
                        with L:
                            old=signal_book.get(k)
                            if old and old['signal_t']==s['signal_t'] and not terminal(old):
                                signal_book[k]=s;save_signals()
                            signal_retry.pop(k,None)
                    except Exception as e:
                        msg=str(e)[:160]
                        with L:
                            old=signal_book.get(k)
                            if old and old['signal_t']==s['signal_t']:old['error']=msg
                            signal_retry[k]=int(time.time()*1000)+300000
                        if any(x in msg for x in ('418','429','451','403','bekleme')):break
        except Exception as e:
            with L:btc_market['error']=str(e)[:160]
        time.sleep(60)
def market_snapshot():
    now=int(time.time()*1000)
    r=dict(btc_market);r['price'],r['price_time']=price_snapshot('BTCUSDT',now)
    r['directions']={tf:dict(d,stale=d['asof']!=now//ms*ms) for tf,ms in [('4h',16*STEP),('1d',96*STEP)] if (d:=r['directions'].get(tf))}
    return r
def save_radar():
    p=DATA/'radar.tmp'; p.write_text(json.dumps(radar_book,ensure_ascii=False,allow_nan=False)); p.replace(DATA/'radar.json')
def apply_radar(symbol,row,candidate,volume,group):
    stamp=int(row.end)+1
    with L:
        old=radar_book.get(symbol)
        if old and stamp<=old['asof']:return
        if not candidate and not old:return
        if old and old['status']=='İPTAL' and not candidate:return
        if candidate:
            status='KIRILIM TEYİDİ' if candidate['kind']=='KIRILIM' else 'AKTİF ADAY'
            if volume<1_000_000: status='İPTAL'
            reason='24 saatlik hacim 1M USDT altında' if status=='İPTAL' else ('Kapanmış mumda hacimli kırılım teyidi' if candidate['kind']=='KIRILIM' else 'Hazırlık koşulları devam ediyor')
            score=int(candidate['score'])
            record=dict(candidate,symbol=symbol,group=group,quote_volume=volume,liquid=volume>=1_000_000,asof=stamp,status=status,reason=reason,score=score,previous_score=old['score'] if old else None,first_seen=old['first_seen'] if old and old['status']!='İPTAL' else stamp,checked=int(time.time()*1000),error='')
        else:
            reason=radar_reason(row,old['kind'])
            if reason is None:raise RuntimeError('Radar göstergeleri eksik')
            record=dict(old,status='İPTAL',reason=reason,previous_score=old['score'],score=None,asof=stamp,checked=int(time.time()*1000),error='')
        radar_book[symbol]=record
        save_radar()
def radar_snapshot():
    now=int(time.time()*1000)
    out=[]
    for old in radar_book.values():
        r=dict(old)
        if r['status']!='İPTAL' and (now>=r['asof']+STEP or r.get('error')):
            r['status']='TAKİPTE'
            r['reason']=r.get('error') or 'Yeni kapanmış 15 dk mumunun teyidi bekleniyor'
        out.append(r)
    return sorted(out,key=lambda x:(x['status']=='İPTAL',-(x.get('score') or 0),-x['asof']))
def radar_monitor():
    while True:
        try:
            now=int(time.time()*1000)
            with L:
                due=sorted((dict(x) for x in radar_book.values() if x['status']!='İPTAL' and now>=x['asof']+STEP and now>=radar_retry.get(x['symbol'],0)),key=lambda x:x['asof'])[:RADAR_BATCH]
            if due and not cooldown_remaining():
                volumes={x['symbol']:float(x['quoteVolume']) for x in get('/fapi/v1/ticker/24hr')}
                for old in due:
                    if cooldown_remaining():break
                    s=old['symbol']
                    try:
                        row=radar_row(s,int(time.time()*1000))
                        if s not in volumes:raise RuntimeError('Güncel hacim verisi yok')
                        apply_radar(s,row,radar(row),volumes[s],old['group'])
                        with L:radar_retry.pop(s,None)
                    except Exception as e:
                        msg=str(e)[:180]
                        with L:
                            if s in radar_book and radar_book[s]['asof']==old['asof']:
                                radar_book[s]['error']='Veri teyidi bekleniyor: '+msg
                            radar_retry[s]=int(time.time()*1000)+300000
                        if any(x in msg for x in ('418','429','451','403','bekleme')):break
        except Exception as e:print('Radar monitor:',str(e)[:180],flush=True)
        time.sleep(RADAR_RECHECK)
def inspect(s,vol,mode,now,group):
    frames=live(s,now,all_frames=True); out=[]; pumps=[]
    liquid=vol>=1_000_000
    for tf,x in frames.items():
        if x.empty: raise RuntimeError(f'{tf} dk mum yok')
        r=x.iloc[-1]; sig=signal(r,mode if tf==15 else 'both'); pump=radar(r) if tf==15 else None
        if now-(int(r.end)+1)>tf*60_000+120_000: raise RuntimeError(f'{tf} dk veri güncel değil')
        for p in (sig,pump):
            if p: p.update(symbol=s,quote_volume=vol,asof=int(r.end)+1,tf=tf,group=group,liquid=liquid,experimental=tf!=15 or p is pump,expires=int(r.end)+1+min(tf*60_000,1_800_000))
        if sig: out.append(sig)
        if pump: pumps.append(pump)
    apply_radar(s,frames[15].iloc[-1],pumps[0] if pumps else None,vol,group)
    return out,pumps,liquid
def new_groups():
    return [dict(id=i+1,total=0,done=0,ok=0,errors=0,signals=0,radar=0,low_volume=0,status='BEKLİYOR') for i in range(8)]
def scan(mode):
    try:
        symbols,vol=universe()
        if not symbols: raise RuntimeError('Borsa aktif sembol döndürmedi')
        groups=[symbols[i::8] for i in range(8)]
        with L:
            state['total']=len(symbols)
            for g,ss in zip(state['groups'],groups): g['total']=len(ss)
        halt=False
        with ThreadPoolExecutor(max_workers=1) as pool:
            for gi,ss in enumerate(groups):
                g=state['groups'][gi]
                with L: g['status']='TARANIYOR'; state['active_group']=gi+1
                for off in range(0,len(ss),1):
                    jobs={pool.submit(inspect,s,vol.get(s,0),mode,int(time.time()*1000),gi+1):s for s in ss[off:off+1]}
                    for f in as_completed(jobs):
                        sym=jobs[f]
                        try:
                            sig,pump,liquid=f.result()
                            with L:
                                keep_signals(sig); state['signals'].extend(sig); state['radar'].extend(pump)
                                g['ok']+=1; g['signals']+=len(sig); g['radar']+=len(pump); g['low_volume']+=not liquid
                                state['ok']+=1
                                state['results'].append(dict(symbol=sym,group=gi+1,status='OK',signals=len(sig),radar=len(pump),liquid=liquid))
                        except Exception as e:
                            msg=str(e)[:240]
                            with L:
                                state['errors']+=1; g['errors']+=1; state['error']=msg
                                state['results'].append(dict(symbol=sym,group=gi+1,status='HATA',error=msg))
                            halt |= any(k in msg for k in ('418','429','bekleme süresi','HTTP 451','HTTP 403','Binance API bekleme','HTTP Error 451','HTTP Error 403'))
                        finally:
                            with L: state['done']+=1; g['done']+=1
                    if halt: break
                with L: g['status']='DURDU' if halt and g['done']<g['total'] else ('HATALI' if g['errors'] else 'TAMAM')
                if halt: break
    except Exception as e:
        print('Signal Lab scan error:',str(e)[:240],flush=True)
        with L: state['error']=str(e)[:240]
    finally:
        with L:
            state['running']=False; state['active_group']=None; state['finished']=int(time.time()*1000)
            for g in state['groups']:
                if g['status']=='BEKLİYOR': g['status']='TARANMADI'
            print(f"SIGNAL LAB scan {state['done']}/{state['total']} ok={state['ok']} errors={state['errors']}",flush=True)
def track(p,prices):
    now=int(time.time()*1000); q=1 if p['side']=='LONG' else -1; price=prices.get(p['symbol']); x=live(p['symbol'],now); r=x.iloc[-1]
    if price is None: raise RuntimeError('Anlık fiyat yok')
    p['last']=price; p['updated']=now; p['pnl_pct']=100*q*(price/p['entry']-1); p['error']=''
    subsequent=x[x.index>=p['started']]; reason=None; trigger=None
    for t,z in subsequent.iterrows():
        sl=z.l<=p['stop'] if q==1 else z.h>=p['stop']; tp=z.h>=p['tp'] if q==1 else z.l<=p['tp']
        if sl or tp: reason='SL TEMASI' if sl else 'TP TEMASI'; trigger=p['stop'] if sl else p['tp']; break
        er=exit_reason(z,p,max(1,(int(t)+STEP-p['started'])//STEP))
        if er: reason=er; trigger=float(z.c); break
    if not reason:
        if q*(price-p['stop'])<=0: reason='SL TEMASI'; trigger=price
        elif q*(price-p['tp'])>=0: reason='TP TEMASI'; trigger=price
        elif now-p['started']>=p['bars']*STEP: reason='ZAMAN DOLDU'; trigger=price
    if reason: p.update(status='ÇIKIŞ UYARISI',reason=reason,trigger=trigger,alerted=now)
def monitor():
    while True:
        with L: active=[dict(p) for p in positions if p['status']=='TAKİPTE']
        if active and not cooldown_remaining():
            try: prices={r['symbol']:float(r['price']) for r in get('/fapi/v1/ticker/price')}
            except Exception as e: prices={}; err=str(e)
            for p in active:
                try:
                    if not prices: raise RuntimeError(err)
                    track(p,prices)
                except Exception as e: p['error']=str(e)[:240]
                with L:
                    for i,old in enumerate(positions):
                        if old['id']==p['id'] and old['status']=='TAKİPTE': positions[i]=p; save(); break
        time.sleep(60)
class LabRoutes:
    def browser_id(self):
        if not PUBLIC: return 'private'
        if not hasattr(self,'_browser'):
            try:
                jar=SimpleCookie(self.headers.get('Cookie','')); token=jar['radar_session'].value
                if not re.fullmatch(r'[a-f0-9]{32}',token): raise ValueError()
                self._browser=token
            except (KeyError,ValueError): self._browser=uuid.uuid4().hex; self._new_browser=True
        return self._browser
    def cookie_header(self):
        if PUBLIC and getattr(self,'_new_browser',False):
            self.send_header('Set-Cookie',f'radar_session={self._browser}; Path=/; HttpOnly; Secure; SameSite=Strict; Max-Age=2592000')
    def lab_send(self,obj,status=200):
        b=json.dumps(obj,ensure_ascii=False,allow_nan=False).encode(); self.send_response(status); self.send_header('Content-Type','application/json; charset=utf-8'); self.send_header('Cache-Control','no-store'); self.cookie_header(); self.end_headers(); self.wfile.write(b)
    def lab_authorized(self):
        if PUBLIC: self.browser_id(); return True
        password=os.getenv('RADAR_PASSWORD','')
        if not password:
            if os.getenv('RENDER') or os.getenv('RAILWAY_ENVIRONMENT_ID'): self.lab_send({'error':'RADAR_PASSWORD yapılandırılmadı'},503); return False
            return True
        expected='Basic '+base64.b64encode(('radar:'+password).encode()).decode()
        if hmac.compare_digest(self.headers.get('Authorization',''),expected): return True
        self.send_response(401); self.send_header('WWW-Authenticate','Basic realm="Signal Lab"'); self.send_header('Cache-Control','no-store'); self.end_headers(); return False
    def lab_head(self):
        self.send_response(200); self.send_header('Cache-Control','no-store'); self.end_headers()
    def lab_get(self):
        path=urlparse(self.path).path.removeprefix('/signal-lab')
        if path=='/health': return self.lab_send({'ok':True,'market_blocked':bool(cooldown_remaining())})
        if not self.lab_authorized(): return
        if path in ('','/'):
            b=(ROOT/'lab_index.html').read_bytes(); self.send_response(200); self.send_header('Content-Type','text/html; charset=utf-8'); self.send_header('Cache-Control','no-store'); self.cookie_header(); self.end_headers(); self.wfile.write(b)
        elif path=='/api/state':
            with L:
                v={**state,'feed':stream_status(),'cooldown_remaining':cooldown_remaining(),'error':cooldown_status() or state['error'],'signals':signal_snapshot(),'btc':market_snapshot(),'radar':radar_snapshot(),'positions':[{k:v for k,v in p.items() if k!='owner'} for p in positions if not PUBLIC or p.get('owner')==self.browser_id()],'server_time':int(time.time()*1000)}; self.lab_send(v)
        else: self.lab_send({'error':'Bulunamadı'},404)
    def lab_post(self):
        if not self.lab_authorized(): return
        try:
            assert self.headers.get('Content-Type','').split(';')[0]=='application/json'; n=int(self.headers.get('Content-Length','0')); assert 0<=n<=16000; d=json.loads(self.rfile.read(n) or b'{}'); path=urlparse(self.path).path.removeprefix('/signal-lab')
            with L:
                if path=='/api/scan':
                    if state['running']: return self.lab_send({'error':'Tarama zaten çalışıyor'},409)
                    if cooldown_remaining(): return self.lab_send({'error':cooldown_status()},429)
                    if PUBLIC and state['finished'] and int(time.time()*1000)-state['finished']<SCAN_INTERVAL: return self.lab_send({'error':'Kota koruması: yeni tarama için önceki tarama bitiminden itibaren 5 dakika bekleyin.'},429)
                    mode=d.get('mode','pullback'); assert mode in ('both','breakout','pullback')
                    state.update(running=True,done=0,total=0,ok=0,errors=0,error='',signals=[],radar=[],results=[],groups=new_groups(),active_group=None,finished=None,mode=mode); threading.Thread(target=scan,args=(mode,),daemon=True).start()
                elif path=='/api/track':
                    s=next((s for s in signal_snapshot() if s['symbol']==d.get('symbol') and s['signal_t']==d.get('signal_t') and s['tf']==d.get('tf')),None)
                    if not s or not s['entry_ready']: return self.lab_send({'error':'Sinyal kapandı, veri teyidi bekliyor veya güncel fiyat risk/getiri şartını karşılamıyor.'},400)
                    owner=self.browser_id()
                    if PUBLIC and (sum(p['status']=='TAKİPTE' for p in positions)>=12 or sum(p.get('owner')==owner and p['status']=='TAKİPTE' for p in positions)>=3): return self.lab_send({'error':'Kota koruması: aktif takip sınırı doldu'},429)
                    if any(p['symbol']==s['symbol'] and p['status']!='KAPALI' and (not PUBLIC or p.get('owner')==owner) for p in positions): return self.lab_send({'error':'Bu coin zaten takipte'},409)
                    entry=float(d.get('entry',s['entry'])); q=1 if s['side']=='LONG' else -1; assert math.isfinite(entry) and entry>0 and q*(entry-s['stop'])>0 and q*(s['tp']-entry)>0 and abs(s['tp']-entry)>=1.2*abs(entry-s['stop'])
                    bars=int(d.get('bars',s['bars'])); assert 1<=bars<=192
                    positions.append({**s,'owner':owner,'entry':entry,'bars':bars,'id':uuid.uuid4().hex,'started':int(time.time()*1000),'status':'TAKİPTE','reason':'','last':entry,'pnl_pct':0,'error':'','updated':None}); save()
                elif path=='/api/close':
                    p=next(p for p in positions if p['id']==d['id'] and (not PUBLIC or p.get('owner')==self.browser_id())); p['status']='KAPALI'; p['closed']=int(time.time()*1000); save()
                else: return self.lab_send({'error':'Bulunamadı'},404)
            self.lab_send({'ok':True})
        except Exception as e: self.lab_send({'error':str(e) or 'Geçersiz fiyat, risk/getiri veya süre'},400)
def verify_live_once():
    # Requested acceptance test, exactly once on the persistent volume.
    import urllib.request
    marker=DATA/'acceptance-20261212-fixed-signals.json'
    try:
        with marker.open('x') as f:json.dump({'status':'STARTING'},f)
    except FileExistsError:return
    def result(obj):
        tmp=marker.with_suffix('.tmp');tmp.write_text(json.dumps(obj,ensure_ascii=False));tmp.replace(marker)
        print('SIGNAL LAB ACCEPTANCE '+json.dumps(obj,ensure_ascii=False),flush=True)
    base='http://127.0.0.1:'+os.getenv('PORT','10000')+'/signal-lab'
    def load(path,data=None):
        req=urllib.request.Request(base+path,data=json.dumps(data).encode() if data is not None else None,headers={'Content-Type':'application/json'})
        with urllib.request.urlopen(req,timeout=20) as r:return r.status,r.read()
    try:
        for i in range(12):
            try:
                code,page=load('')
                if code==200 and b'btcprice' in page and b'signals15' in page:break
            except Exception:time.sleep(5)
        else:raise RuntimeError('Local HTTP dashboard unavailable')
        code,body=load('/api/state')
        before=json.loads(body)
        if not before['running']:
            code,body=load('/api/scan',{'mode':'pullback'})
            if code!=200 or not json.loads(body).get('ok'):raise RuntimeError('Scan request rejected')
        print('SIGNAL LAB ACCEPTANCE START: dashboard and state HTTP 200',flush=True)
        last=-1
        while True:
            time.sleep(30)
            code,body=load('/api/state');s=json.loads(body)
            if s['done']//50!=last:
                last=s['done']//50
                print(f"SIGNAL LAB ACCEPTANCE progress {s['done']}/{s['total']} ok={s['ok']} errors={s['errors']}",flush=True)
            if not s['running']:
                result(dict(status='PASS' if s['total']>0 and s['done']==s['total'] and s['ok']==s['total'] and s['errors']==0 else 'FAIL',total=s['total'],attempted=s['done'],successful=s['ok'],errors=s['errors'],error=s.get('error',''),signals=len(s['signals']),radar=len(s['radar']),btc_price=s.get('btc',{}).get('price'),btc_directions=s.get('btc',{}).get('directions'),finished=s.get('finished')))
                return
    except Exception as e:result(dict(status='FAIL',error=str(e)[:240]))
def start_monitor():
    threading.Thread(target=monitor,daemon=True).start()
    threading.Thread(target=radar_monitor,daemon=True).start()
    threading.Thread(target=fixed_monitor,daemon=True).start()
    threading.Thread(target=verify_live_once,daemon=True).start()

def radar_selftest():
    global radar_book,DATA
    from types import SimpleNamespace
    from tempfile import TemporaryDirectory
    saved_book,saved_data=radar_book,DATA
    try:
        with TemporaryDirectory() as folder:
            DATA=Path(folder);radar_book={}
            t=int(time.time()*1000)//STEP*STEP
            row=SimpleNamespace(end=t-STEP-1,atr=1.,c=99.5,hi=100.,atrbase=1.,vr=3.,o=99.,rsi=60.)
            row.m30_c=3.;row.m30_e=2.;row.m30_s=1.
            class R(SimpleNamespace):
                def __getitem__(self,k):return getattr(self,k)
            row=R(**vars(row))
            apply_radar('TESTUSDT',row,radar(row),2e6,1)
            assert radar_snapshot()[0]['status']=='TAKİPTE'
            assert radar_snapshot()[0]['score']==85
            row.end=t-1;row.vr=2.
            apply_radar('TESTUSDT',row,radar(row),2e6,1)
            assert radar_book['TESTUSDT']['score']==75 and radar_book['TESTUSDT']['previous_score']==85
            row.end+=STEP;row.vr=.5
            apply_radar('TESTUSDT',row,radar(row),2e6,1)
            assert radar_book['TESTUSDT']['status']=='İPTAL' and 'Hacim' in radar_book['TESTUSDT']['reason']
            assert json.loads((DATA/'radar.json').read_text())['TESTUSDT']['previous_score']==75
    finally:radar_book,DATA=saved_book,saved_data
    print('RADAR LIFECYCLE SELFTEST PASS',flush=True)

def fixed_selftest():
    global signal_book,DATA
    from tempfile import TemporaryDirectory
    old_book,old_data=signal_book,DATA
    try:
        with TemporaryDirectory() as folder:
            DATA=Path(folder);signal_book={}
            t=int(time.time()*1000)//STEP*STEP
            s=dict(symbol='TESTUSDT',tf=15,signal_t=t-2*STEP,entry=10.,tp=12.,stop=9.,side='LONG',liquid=True,score=85)
            keep_signals([s]);keep_signals([dict(s,entry=11.,signal_t=t-STEP)])
            a=signal_book['TESTUSDT:15']
            assert a['entry']==10. and len(signal_snapshot())==1
            verify_touches(a,[[t-2*STEP,10,11,9.5,10,0,t-STEP-1]])
            assert not terminal(a)
            verify_touches(a,[[t-STEP,10,12,8,10,0,t-1]])
            assert a['status']=='SL' and not signal_snapshot()
            s=dict(s,signal_t=t)
            keep_signals([s]);assert signal_book['TESTUSDT:15']['status']=='AKTİF'
            assert json.loads((DATA/'signals.json').read_text())['TESTUSDT:15']['entry']==10.
    finally:signal_book,DATA=old_book,old_data
    print('FIXED SIGNAL SELFTEST PASS',flush=True)
