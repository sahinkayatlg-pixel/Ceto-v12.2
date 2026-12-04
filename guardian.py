"""F3 experimental paper-only watchdog; no order execution."""
import json, os, threading, math, time
from pathlib import Path
from multi_engine import MOTORS

DAY=86400000
HOUR=3600000
FEE=.0005
SLIP=.0002
LOCK=threading.RLock()
ROOT=Path(__file__).resolve().parent
SEED=json.loads((ROOT/'guardian_seed.json').read_text())
SYMBOLS=set(SEED['symbols'])
DISK=os.environ.get('CETO_GUARDIAN_DISK')
PATH=Path(os.environ.get('CETO_GUARDIAN_STATE', str(Path(DISK)/'guardian.json') if DISK else '/tmp/ceto_guardian_state.json'))
def persistent():
    return bool(DISK and PATH.resolve().is_relative_to(Path(DISK).resolve()) and Path(DISK).is_mount())

def metrics(trades,m,d,asof):
    a=sorted((x for x in trades if x['m']==m and x['d']==d and asof-60*DAY<=x['t'] and x['end']<asof),key=lambda x:(x['end'],x['s']))
    b=[x for x in a if x['t']>=asof-30*DAY]
    net=sum(x['p'] for x in a)
    recent=sum(x['p'] for x in b)
    er=(sum(x['p']/x['r'] for x in a if x['r']>0)-.5)/(len(a)+10)
    reason=('AZ VERİ' if len(a)<15 else 'NEGATİF GETİRİ' if net<=0 or er<=0 else
            'AZ GÜNCEL VERİ' if len(b)<5 else 'SON 30 GÜN NEGATİF' if recent<=0 else
            '3 ARDIŞIK KAYIP' if len(a)>=3 and all(x['p']<=0 for x in a[-3:]) else 'UYGUN')
    return dict(motor=m,side='LONG' if d==1 else 'SHORT',n=len(a),net=round(net,2),n30=len(b),net30=round(recent,2),expected_r=round(er,4),reason=reason,ok=reason=='UYGUN')

def initial():
    return dict(version=1,seed_asof=SEED['asof'],trades=SEED['trades'].copy(),pending={},open={},last_seen={},gaps=0,mode='PAPER_ONLY')
def load():
    try:
        x=json.loads(PATH.read_text())
        if x.get('version')==1 and x.get('seed_asof')==SEED['asof'] and x.get('mode')=='PAPER_ONLY': return x
    except FileNotFoundError: return initial()
    except (OSError,ValueError,TypeError,AttributeError): pass
    return dict(initial(),storage_error=True,read_only=True)

STATE=load()
def save():
    if STATE.get('read_only'): return
    try:
        PATH.parent.mkdir(parents=True,exist_ok=True)
        tmp=PATH.with_suffix('.tmp')
        tmp.write_text(json.dumps(STATE,separators=(',',':'),allow_nan=False))
        os.replace(tmp,PATH)
        STATE.pop('storage_error',None)
    except (OSError,ValueError):
        # The service remains paper-only even if local persistence fails.
        STATE['storage_error']=True

def finish(key,p,b,why):
    STATE['trades'].append(dict(s=p['s'],m=p['m'],d=p['d'],t=p['t'],end=b['end'],p=p['pnl'],r=p['risk'],score=p['score'],source='paper',why=why))
    STATE['open'].pop(key,None)

def fill(p,price,share):
    px=price*(1-p['d']*SLIP)
    p['pnl']+=p['qty']*share*(p['d']*(px-p['entry'])-FEE*px)
    p['rem']-=share

def advance(symbol,h):
    # Missing bars never turn into imaginary wins. Abandon unresolved trades if
    # their required next bar is outside the retrieved history.
    by_t={b['t']:b for b in h}
    for key,p in list(STATE['pending'].items()):
        if p['s']!=symbol: continue
        if p['t'] not in by_t:
            if p['t']<h[0]['t']:
                STATE['pending'].pop(key,None); STATE['gaps']+=1
            continue
        b=by_t[p['t']]
        d=p['d']; gap=d*(b['o']-p['signal'])
        STATE['pending'].pop(key,None)
        if not -.5*p['dist']<=gap<=.35*p['dist']: continue
        entry=b['o']*(1+d*SLIP)
        p.update(entry=entry,pnl=-p['qty']*entry*FEE,rem=1.,hit=False,last=p['t']-HOUR,close_next=False)
        STATE['open'][key]=p
    for key,p in list(STATE['open'].items()):
        if p['s']!=symbol: continue
        if p['last']+HOUR<h[0]['t']:
            STATE['open'].pop(key,None); STATE['gaps']+=1; continue
        d=p['d']; L=d==1
        for b in h:
            if b['t']<=p['last'] or b['t']<p['t']: continue
            if b['t']!=p['last']+HOUR:
                STATE['open'].pop(key,None); STATE['gaps']+=1; break
            p['last']=b['t']
            if p['close_next']:
                fill(p,b['o'],p['rem']); finish(key,p,b,'TIME/TREND'); break
            if (b['l']<=p['sl'] if L else b['h']>=p['sl']):
                fill(p,min(b['o'],p['sl']) if L else max(b['o'],p['sl']),p['rem'])
                finish(key,p,b,'STOP'); break
            if not p['hit'] and (b['h']>=p['tp1'] if L else b['l']<=p['tp1']):
                fill(p,p['tp1'],.5); p['hit']=True
            if (b['h']>=p['tp2'] if L else b['l']<=p['tp2']):
                fill(p,p['tp2'],p['rem']); finish(key,p,b,'TP2'); break
            if p['hit']:
                be=p['entry']*(1+d*.001)
                if d*(p['tp2']-be)>0: p['sl']=max(p['sl'],be) if L else min(p['sl'],be)
            rev=(b['e20']<b['e50'] and b['c']<b['e50']) if L else (b['e20']>b['e50'] and b['c']>b['e50'])
            if b['t']-p['t']>=72*HOUR or rev: p['close_next']=True

def apply(row,h,cutoff,record=True):
    with LOCK:
        s=row['symbol']
        original=row.get('side','BEKLE')
        row['f2_side']=original
        eligible=[]
        # Only the 20-coin research cohort updates the common motor evidence.
        if s in SYMBOLS:
            if record: advance(s,h)
            prev=STATE['last_seen'].get(s)
            if record and (prev is None or cutoff>prev):
                if prev is None:
                    STATE['gaps']+=max(0,(cutoff-SEED['asof'])//HOUR-1)
                else: STATE['gaps']+=max(0,(cutoff-prev)//HOUR-1)
                STATE['last_seen'][s]=cutoff
        asof=cutoff
        for m,arr in row.get('motors',{}).items():
            for x in arr:
                d=1 if x['side']=='LONG' else -1
                ev=metrics(STATE['trades'],m,d,asof)
                x['guardian']=ev
                # Register both approved and rejected motor directions as shadow
                # trades if the underlying F2 setup is valid at signal close.
                key=s+':'+m
                reason=x.get('reason')
                valid=reason is None or reason in ('Güncel fiyat yok','Fiyat girişten uzak')
                dist=d*(row['price']-x['stop'])
                if record and s in SYMBOLS and valid and x['score']>=65 and dist>0 and x['risk']>0 and key not in STATE['pending'] and key not in STATE['open']:
                    # Never register the same completed hour twice.
                    if prev is None or cutoff>prev:
                        STATE['pending'][key]=dict(s=s,m=m,d=d,t=cutoff,signal=row['price'],dist=dist,risk=x['risk'],qty=x['risk']/dist,sl=x['stop'],tp1=x['tp1'],tp2=x['tp2'],score=x['score'])
                if reason is None and ev['ok'] and s in SYMBOLS: eligible.append(x)
        eligible.sort(key=lambda x:(-x['guardian']['expected_r'],-x['score'],MOTORS.index(x['motor'])))
        best=eligible[0] if eligible else None
        if best and any(x['side']!=best['side'] and best['guardian']['expected_r']-x['guardian']['expected_r']<.05 for x in eligible): best=None
        # Always paper-only. Research evidence is not live validation.
        row['paper_candidate']=dict(best) if best else None
        row['side']='BEKLE'
        row['setup']=best['motor'] if best else '—'
        row['score']=best['score'] if best else None
        row['stop']=best['stop'] if best else None
        row['tp1']=best['tp1'] if best else None
        row['tp2']=best['tp2'] if best else None
        row['risk']=best['risk'] if best else None
        row['qty']=None
        row['rejected']='SANAL ADAY '+best['side'] if best else ('Kapsam dışı / doğrulanmadı' if s not in SYMBOLS else 'Guardian: izin yok')
        if record:
            STATE['trades']=[x for x in STATE['trades'] if x['t']>=cutoff-65*DAY]
            save()
        return row

def status(asof=None):
    with LOCK:
        now=int(time.time()*1000) if asof is None else asof
        cutoff=now//HOUR*HOUR
        last=max(STATE['last_seen'].values(),default=None)
        paper=sum(x.get('source')=='paper' for x in STATE['trades'])
        return dict(mode='PAPER_ONLY',seed_asof=SEED['asof'],asof=cutoff,cohort=sorted(SYMBOLS),observed=len(STATE['last_seen']),fresh=sum(t>=now-HOUR*2 for t in STATE['last_seen'].values()),gaps=STATE['gaps'],paper_open=len(STATE['open']),paper_pending=len(STATE['pending']),paper_closed=paper,last_observed=last,evidence='seed_only' if not last else 'seed_and_paper' if paper else 'observed_no_settled_trades',storage='persistent' if persistent() else 'ephemeral',storage_error=STATE.get('storage_error',False),motors=[dict(metrics(STATE['trades'],m,d,cutoff),paper_n=metrics([x for x in STATE['trades'] if x.get('source')=='paper'],m,d,cutoff)['n']) for m in MOTORS for d in (1,-1)])

def self_test():
    global STATE
    original=STATE
    try:
        STATE=initial()
        asof=SEED['asof']
        assert metrics(STATE['trades'],'PULLBACK',-1,asof)['ok']
        assert not metrics(STATE['trades'],'PULLBACK',1,asof)['ok']
        assert not metrics([], 'SWEEP',1,asof)['ok']
        good=[dict(s='X',m='SWEEP',d=1,t=asof-DAY,end=asof-1,p=1.,r=2.) for _ in range(20)]
        assert metrics(good,'SWEEP',1,asof)['ok']
        bad=good+[dict(s='X',m='SWEEP',d=1,t=asof-DAY,end=asof,p=999,r=2.)]
        assert metrics(bad,'SWEEP',1,asof)==metrics(good,'SWEEP',1,asof)
        t=asof+HOUR
        p=dict(s='BTCUSDT',m='PULLBACK',d=1,t=t,signal=100.,dist=2.,risk=2.,qty=1.,sl=98.,tp1=102.5,tp2=106.,score=90)
        STATE['pending']['BTCUSDT:PULLBACK']=p
        advance('BTCUSDT',[dict(t=t,end=t+HOUR-1,o=100.,h=107.,l=97.,c=100.,e20=101.,e50=99.)])
        assert STATE['trades'][-1]['why']=='STOP' and STATE['trades'][-1]['p']<0
        assert not STATE['pending'] and not STATE['open']
        row=dict(symbol='BTCUSDT',side='SHORT',setup='PULLBACK',score=90,price=100.,motors={m:[] for m in MOTORS})
        row['motors']['PULLBACK']=[dict(motor='PULLBACK',side='SHORT',score=90,reason=None,stop=102.,tp1=97.5,tp2=94.,risk=2.)]
        apply(row,[],asof,record=False)
        assert row['side']=='BEKLE'
        print('GUARDIAN SELFTEST PASS: seed, minimum sample, no future outcomes, stop-first, paper-only',flush=True)
    finally: STATE=original
if __name__=='__main__': self_test()
