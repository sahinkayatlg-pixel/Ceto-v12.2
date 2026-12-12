"""Signal Lab V2. Closed candles, no future data."""
import numpy as np
import pandas as pd
STEP=900_000
MODES=('breakout','pullback','both')
def frame(rows, now):
    d=pd.DataFrame([r[:7] for r in rows],columns=['t','o','h','l','c','v','end'])
    if d.empty: return d.set_index('t')
    d=d.astype({'t':'int64','end':'int64','o':'float64','h':'float64','l':'float64','c':'float64','v':'float64'})
    return d[d.end<now].drop_duplicates('t').sort_values('t').set_index('t')
def aggregate(d,n):
    g=d.groupby((d.index//(STEP*n))*(STEP*n))
    a=g.agg(o=('o','first'),h=('h','max'),l=('l','min'),c=('c','last'),v=('v','sum'),end=('end','max'))
    return a[g.size()==n]
def ema(s,n): return s.ewm(span=n,adjust=False,min_periods=n).mean()
def rma(s,n):
    a=s.to_numpy(float); b=np.full(len(a),np.nan); good=np.flatnonzero(np.isfinite(a))
    if len(good)>=n:
        k=good[n-1]; b[k]=a[good[:n]].mean()
        for i in range(k+1,len(a)):
            b[i]=(b[i-1]*(n-1)+a[i])/n if np.isfinite(a[i]) else b[i-1]
    return pd.Series(b,index=s.index)
def features(d):
    c=d.c; p=c.shift(); tr=pd.concat([d.h-d.l,(d.h-p).abs(),(d.l-p).abs()],axis=1).max(axis=1)
    diff=c.diff(); up=rma(diff.clip(lower=0),14); down=rma(-diff.clip(upper=0),14)
    return d.assign(e=ema(c,20),s=ema(c,50),atr=rma(tr,14),rsi=(100-100/(1+up/down.replace(0,np.nan))).mask((down==0)&(up>0),100).mask((up==0)&(down==0),50),vr=d.v/d.v.shift().rolling(20).mean().replace(0,np.nan),hi=d.h.shift().rolling(20).max(),lo=d.l.shift().rolling(20).min(),hi60=d.h.shift().rolling(60).max(),lo60=d.l.shift().rolling(60).min(),lo8=d.l.shift().rolling(8).min(),hi8=d.h.shift().rolling(8).max(),atrbase=rma(tr,14).shift().rolling(20).mean())
def aligned(base,higher,prefix):
    f=features(higher); f.index=f.end+1
    cols=['c','e','s','rsi','hi60','lo60']
    return base.join(f[cols].reindex(base.index,method='ffill').add_prefix(prefix))
def prepare(d15,d4,d1,trigger=15):
    if min(len(d15),len(d4),len(d1))<65: raise ValueError('Yetersiz mum geçmişi')
    if trigger not in (15,30,60): raise ValueError('Geçersiz zaman dilimi')
    x=features(d15 if trigger==15 else aggregate(d15,trigger//15))
    for h,p,minutes in [(aggregate(d15,2),'m30_',30),(aggregate(d15,4),'h1_',60),(d4,'h4_',240),(d1,'d1_',1440)]:
        if minutes==trigger:
            for k in ('c','e','s','rsi','hi60','lo60'): x[p+k]=x[k]
        else: x=aligned(x,h,p)
    return x
def trend(r,p):
    c,e,s=(r[p+k] for k in ('c','e','s'))
    return 1 if c>e>s else -1 if c<e<s else 0
def radar(r):
    a=r.atr; c=r.c
    if not np.isfinite(a) or a<=0 or c<=0: return None
    near=(r.hi-c)/a; compression=r.atr/r.atrbase if r.atrbase>0 else np.nan
    if 0<=near<=0.7 and compression<=1.05 and r.vr>=1.35 and c>r.o and 52<=r.rsi<=70 and trend(r,'m30_')>=0:
        return {'kind':'HAZIRLIK','score':min(95,round(55+10*min(r.vr,3)+10*(1-min(compression,1)))),'trigger':float(r.hi),'volume':float(r.vr),'atrpct':100*a/c}
    if c>r.hi and c-r.hi<=0.75*a and r.vr>=2 and c>r.o and r.rsi<=78:
        return {'kind':'KIRILIM','score':min(95,round(60+10*min(r.vr,3))),'trigger':float(r.hi),'volume':float(r.vr),'atrpct':100*a/c}
    return None
def radar_reason(r,previous_kind):
    """Describe actual failed gates; do not invent a probability or a new score."""
    a,c=r.atr,r.c
    if not all(np.isfinite(x) for x in (a,c,r.hi,r.vr,r.rsi,r.o)) or a<=0 or c<=0:
        return None
    near=(r.hi-c)/a
    compression=r.atr/r.atrbase if r.atrbase>0 else np.nan
    if previous_kind=='HAZIRLIK':
        failures=[]
        if not 0<=near<=.7: failures.append('Dirence yakınlık koşulu bozuldu')
        if not np.isfinite(compression): return None
        if compression>1.05: failures.append('Sıkışma koşulu bozuldu')
        if r.vr<1.35: failures.append(f'Hacim {r.vr:.2f}x; gereken 1.35x')
        if c<=r.o: failures.append('Pozitif mum kapanışı yok')
        if not 52<=r.rsi<=70: failures.append(f'RSI {r.rsi:.1f}; hazırlık aralığı 52–70')
        if trend(r,'m30_')<0: failures.append('30 dk trendi aşağı döndü')
    else:
        failures=[]
        if c<=r.hi: failures.append('Kırılım teyidi yok; güncel direnç üzerinde kapanmadı')
        elif c-r.hi>.75*a: failures.append('Kırılım bölgesinden fazla uzaklaştı')
        if r.vr<2: failures.append(f'Hacim {r.vr:.2f}x; gereken 2.00x')
        if c<=r.o: failures.append('Pozitif mum kapanışı yok')
        if r.rsi>78: failures.append(f'RSI {r.rsi:.1f}; üst sınır 78')
    return '; '.join(failures) or 'Radar koşulları artık birlikte sağlanmıyor'
def signal(r,mode='both'):
    a,c=r.atr,r.c
    if not np.isfinite(a) or a<=0 or c<=0 or not .0015<=a/c<=.06: return None
    d=trend(r,'d1_'); h=trend(r,'h4_'); t=trend(r,'h1_'); m=trend(r,'m30_')
    if d==0 or not d==h==t==m: return None
    q=d; body=q*(c-r.o); ext=q*(c-r.e)/a
    if body<=0 or ext>2.5 or q*(c-r.e)<=0: return None
    if not (52<=r.rsi<=74 if q==1 else 26<=r.rsi<=48): return None
    level=r.hi if q==1 else r.lo
    br=q*(c-level)>0 and q*(c-level)<=.75*a and r.vr>=1.4
    pb=(r.l<=r.e+.2*a if q==1 else r.h>=r.e-.2*a) and body>=.25*a and r.vr>=1.05 and ext<=1.25
    kind='breakout' if br and mode in ('both','breakout') else 'pullback' if pb and mode in ('both','pullback') else None
    if not kind: return None
    pivot=r.lo8 if q==1 else r.hi8
    risk=max(1.2*a,q*(c-pivot)+.2*a)
    if not np.isfinite(risk) or risk>2.8*a: return None
    barriers=[r[k] for k in (('hi60','h1_hi60','h4_hi60') if q==1 else ('lo60','h1_lo60','h4_lo60')) if np.isfinite(r[k]) and q*(r[k]-c)>0]
    room=min([q*(b-c)-.15*a for b in barriers],default=2.5*risk)
    if room<1.5*risk: return None
    reward=min(2.5*risk,room); tp=c+q*reward
    style='BEKLET' if reward>=2.2*risk and abs(r.h4_e-r.h4_s)/c>=.007 else 'HIZLI'
    if style=='HIZLI': reward=min(reward,1.8*risk); tp=c+q*reward
    score=min(99,round(65+min(15,5*r.vr)+min(10,4*reward/risk)+(5 if kind=='breakout' else 3)))
    return dict(side='LONG' if q==1 else 'SHORT',method=kind,style=style,score=score,entry=float(c),stop=float(c-q*risk),tp=float(tp),risk_pct=100*risk/c,target_pct=100*reward/c,rr=reward/risk,volume=float(r.vr),bars=32 if style=='BEKLET' else 8,signal_t=int(r.end)+1)
def exit_reason(r,p,elapsed):
    q=1 if p['side']=='LONG' else -1
    if elapsed>=p['bars']: return 'ZAMAN DOLDU'
    if q*(r.c-r.e)<0 and (r.rsi<48 if q==1 else r.rsi>52): return 'ERKEN ÇIK: momentum kaybı'
    if trend(r,'m30_')==-q or trend(r,'h4_')==-q: return 'ERKEN ÇIK: trend tersine döndü'
    if elapsed>=4 and q*(r.c-p['entry'])<0.25*abs(p['entry']-p['stop']): return 'ERKEN ÇIK: ilerleme yok'
    return None
def backtest(x,mode='both',start=None,end=None,fee=.0012,trigger=15):
    trades=[]; p=None; pending=None
    for i,(t,r) in enumerate(x.iterrows()):
        if start is not None and t<start: continue
        if end is not None and t>=end: break
        if pending:
            s=pending; pending=None; q=1 if s['side']=='LONG' else -1
            if q*(r.o-s['stop'])>0 and q*(s['tp']-r.o)>0 and q*(s['tp']-r.o)>=1.2*abs(r.o-s['stop']):
                p={**s,'entry':float(r.o),'i':i,'t':int(t)}
        if p:
            q=1 if p['side']=='LONG' else -1; stop=r.l<=p['stop'] if q==1 else r.h>=p['stop']; tp=r.h>=p['tp'] if q==1 else r.l<=p['tp']
            reason=None; price=r.c
            if stop: reason='SL'; price=min(r.o,p['stop']) if q==1 else max(r.o,p['stop'])
            elif tp: reason='TP'; price=p['tp']
            else: reason=exit_reason(r,p,(i-p['i']+1)*(trigger//15))
            if reason:
                ret=q*(price/p['entry']-1)-fee; trades.append(dict(entry_t=p['t'],exit_t=int(r.end)+1,side=p['side'],method=p['method'],reason=reason,net_pct=100*ret)); p=None
        if not p and not pending: pending=signal(r,mode)
    return trades
def stats(trades):
    v=[t['net_pct'] for t in trades]; n=len(v); gains=sum(z for z in v if z>0); losses=-sum(z for z in v if z<0)
    return dict(n=n,win_pct=round(100*sum(z>0 for z in v)/n,2) if n else None,tp_pct=round(100*sum(t['reason']=='TP' for t in trades)/n,2) if n else None,mean_net=round(sum(v)/n,4) if n else None,profit_factor=round(gains/losses,3) if losses else None,net_sum=round(sum(v),3))
