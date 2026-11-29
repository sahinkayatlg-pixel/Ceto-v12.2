"""V12.2 default entry rules port; candidate scanner, not TradingView broker emulator."""
from bisect import bisect_right
from math import sqrt

def bars(raw, cutoff):
    return [dict(t=int(x[0]), end=int(x[6]), o=float(x[1]),h=float(x[2]),l=float(x[3]),c=float(x[4]),v=float(x[5])) for x in raw if int(x[6]) < cutoff]

def indicators(a):
    e20=e50=e200=atr=atr10=up=down=adx=g=l=su=sl=None
    sd=1
    def ema(p,v,n): return v if p is None else p+(v-p)*2/(n+1)
    def rma(p,v,n): return v if p is None else p+(v-p)/n
    for i,b in enumerate(a):
        p=a[i-1] if i else b
        tr=max(b['h']-b['l'],abs(b['h']-p['c']),abs(b['l']-p['c']))
        u=b['h']-p['h']; d=p['l']-b['l']; delta=b['c']-p['c']
        e20=ema(e20,b['c'],20); e50=ema(e50,b['c'],50); e200=ema(e200,b['c'],200)
        atr=rma(atr,tr,14); atr10=rma(atr10,tr,10)
        up=rma(up,u if u>d and u>0 else 0,14); down=rma(down,d if d>u and d>0 else 0,14)
        dp=100*up/max(atr,1e-30); dm=100*down/max(atr,1e-30); adx=rma(adx,100*abs(dp-dm)/max(dp+dm,1e-30),14)
        g=rma(g,max(delta,0),14); l=rma(l,max(-delta,0),14)
        rsi=100-100/(1+g/l) if l else (100 if g else 50)
        ub=(b['h']+b['l'])/2+3*atr10; lb=(b['h']+b['l'])/2-3*atr10
        ub=ub if su is None or ub<su or p['c']>su else su
        lb=lb if sl is None or lb>sl or p['c']<sl else sl
        sd=(-1 if b['c']>ub else 1) if sd==1 else (1 if b['c']<lb else -1)
        su,sl=ub,lb
        w=a[max(0,i-19):i+1]; mean=sum(x['c'] for x in w)/len(w)
        vol=sum(x['v'] for x in w)/len(w); bb=4*sqrt(sum((x['c']-mean)**2 for x in w)/len(w))/mean if mean else 0
        b.update(e20=e20,e50=e50,e200=e200,atr=atr,dp=dp,dm=dm,adx=adx,rsi=rsi,st=sd,vol=vol,bb=bb)
    return a

def continuous(a,span): return all(y['t']-x['t']==span for x,y in zip(a,a[1:]))

def market(h,f):
    """New independent heuristics, not a V12.2 entry filter."""
    b,p=h[-1],h[-2]; q=f[-1]
    d1=1 if b['c']>b['e50'] else -1 if b['c']<b['e50'] else 0
    d4=1 if q['c']>q['e50'] else -1 if q['c']<q['e50'] else 0
    low=min(x['l'] for x in h[-6:-1]); high=max(x['h'] for x in h[-6:-1]); vr=b['v']/max(b['vol'],1e-30)
    sweep=b['l']<low<b['c'] and b['c']>b['o'] and b['rsi']>p['rsi'] and vr>=1.1
    reverse=b['h']>high>b['c'] and b['c']<b['o'] and b['rsi']<p['rsi'] and vr>=1.1
    if sweep: label='SHORT tuzağı ihtimali'; reason='1S önceki 5 mumun dibini süpürdü ve üstünde kapandı; RSI yükseldi, hacim teyidi var.'; tone='amber'
    elif reverse: label='LONG tuzağı ihtimali'; reason='1S önceki 5 mumun tepesini aştı ancak altında kapandı; RSI düştü, hacim teyidi var.'; tone='amber'
    elif d4<0 and (d1>0 or (b['c']>b['e20'] and b['rsi']>p['rsi'] and b['c']>p['c'])): label='Tepki yükselişi'; reason='4S EMA50 altında; 1S kısa vadeli toparlanma gösteriyor.'; tone='amber'
    elif d4>0 and (d1<0 or (b['c']<b['e20'] and b['rsi']<p['rsi'] and b['c']<p['c'])): label='Yükselişte düzeltme'; reason='4S EMA50 üstünde; 1S momentum zayıflıyor.'; tone='amber'
    elif d1==d4==-1 and b['e50']<h[-6]['e50'] and b['adx']>=20: label='Düşüş devam ediyor'; reason='1S ve 4S EMA50 altında; 1S EMA50 eğimi negatif, ADX ≥20.'; tone='red'
    elif d1==d4==1 and b['e50']>h[-6]['e50'] and b['adx']>=20: label='Yükseliş devam ediyor'; reason='1S ve 4S EMA50 üstünde; 1S EMA50 eğimi pozitif, ADX ≥20.'; tone='green'
    else: label='Kararsız / yatay'; reason='Yön, eğim ve trend gücü yeterince uyumlu değil.'; tone='neutral'
    def card(x,d): return dict(direction='YUKARI' if d>0 else 'AŞAĞI' if d<0 else 'NÖTR',close=x['c'],ema=x['e50'],rsi=x['rsi'],adx=x['adx'],end=x['end'],series=[z['c'] for z in (h if x is b else f)[-32:]])
    return dict(label=label,reason=reason,tone=tone,h1=card(b,d1),h4=card(q,d4))

def scan(symbol,h,f,btc,tick,minqty):
    if min(len(h),len(f),len(btc))<110: raise ValueError('Yetersiz geçmiş mum')
    if not continuous(h,3600000) or not continuous(f,14400000) or not continuous(btc,14400000): raise ValueError('Mum geçmişinde boşluk var')
    fts=[x['end'] for x in f]; bts=[x['end'] for x in btc]
    ml=ms=pi=pr=None; prevdip=False; result=None
    def hi(i,n): return max(x['h'] for x in h[i-n+1:i+1])
    def lo(i,n): return min(x['l'] for x in h[i-n+1:i+1])
    for i in range(110,len(h)):
        b,p,z=h[i],h[i-1],h[i-3]; c,o,H,L,v,e20,e50,a,dp,dm,adx,r,va=(b[k] for k in ('c','o','h','l','v','e20','e50','atr','dp','dm','adx','rsi','vol'))
        # Pine lookahead_on with [1]: higher-timeframe bar closed BEFORE 1H bar starts.
        j=bisect_right(fts,b['t']-1)-1; k=bisect_right(bts,b['t']-1)-1
        if j<3 or k<0 or a<=0: continue
        q,qp,qo=f[j],f[j-1],f[j-3]; bt=btc[k]
        bull=q['c']>q['e50']>qo['e50'] and q['st']<0; bear=q['c']<q['e50']<qo['e50'] and q['st']>0
        eb=bull or (q['c']>qp['c'] and q['c']>=q['e50']-2*q['atr']); es=bear or (q['c']<qp['c'] and q['c']<=q['e50']+2*q['atr'])
        bb=bt['c']>bt['e50']; bs=bt['c']<bt['e50']
        upper,lower=hi(i-1,20),lo(i-1,20); up=c>upper and p['c']<=hi(i-2,20); dn=c<lower and p['c']>=lo(i-2,20)
        rng=max(H-L,tick); rl=c-e20; rs=e20-c
        trendL=e20>e50>h[i-5]['e50'] and c>e50 and dp>dm; trendS=e20<e50<h[i-5]['e50'] and c<e50 and dm>dp
        brL=up and c>o and v>va*1.25 and 50<=r<76; brS=dn and c<o and v>va*1.25 and 24<r<=50
        pl=p['l']<=p['e20'] and p['c']>p['e20'] and c>p['h'] and c>o and c>e20 and v>=va*.75 and 48<=r<=70
        ps=p['h']>=p['e20'] and p['c']<p['e20'] and c<p['l'] and c<o and c<e20 and v>=va*.75 and 30<=r<=52
        coreL=bull and bb and trendL and adx>=20 and rl<a*2 and H-L<a*2.8 and (brL or pl)
        coreS=bear and bs and trendS and adx>=20 and rs<a*2 and H-L<a*2.8 and (brS or ps)
        old=min(x['bb'] for x in h[i-90:i]); sq=old>0 and min(x['bb'] for x in h[i-6:i])<=old*1.8
        il=c>e50 and c>e20>z['e20'] and dp>dm and 51<=r<80; is_=c<e50 and c<e20<z['e20'] and dm>dp and 20<r<=49
        baseL=sq and up and c>o and (c-L)/rng>=.7 and v>=va*1.5 and eb and bb and il and adx>=14 and rng<=a*4 and rl<a*3
        if baseL: pi=(i,upper)
        demand=v>=va*.8 and r>=52 and dp>dm; notext=0<=rl<=a*2
        ignL=bool(pi and i==pi[0]+1 and c>pi[1] and c>p['c'] and c>o and (c-L)/rng>=.6 and demand and notext and il and adx>=14 and eb and bb)
        if pi and i>=pi[0]+1: pi=None
        ignS=sq and dn and c<o and (H-c)/rng>=.7 and v>=va*1.5 and es and bs and is_ and adx>=14 and rng<=a*4 and rs<a*3
        if up and c>o and v>=va*1.5 and (rng>a*2.8 or rl>a*2): ml=(i,upper)
        if dn and c<o and v>=va*1.5 and (rng>a*2.8 or rs>a*2): ms=(i,lower)
        if ml and i-ml[0]>12: ml=None
        if ms and i-ms[0]>12: ms=None
        rtL=bool(ml and i>ml[0] and L<=ml[1]+a*.35 and c>ml[1] and c>o and c>e20 and eb and bb and il and adx>=14)
        if rtL and pr is None: pr=(i,ml[1])
        retL=bool(pr and i==pr[0]+1 and c>p['h'] and c>pr[1] and c>e20 and c>o and (c-L)/rng>=.6 and demand and notext and il and adx>=14 and eb and bb)
        if pr and i>=pr[0]+1: pr=None
        retS=bool(ms and i>ms[0] and H>=ms[1]-a*.35 and c<ms[1] and c<o and c<e20 and es and bs and is_ and adx>=14)
        dipraw=lo(i-1,3)<=lo(i-1,8) and c>o and c>p['h'] and c>e20 and (e20>=p['e20'] or c>=e50) and 46<=r<=63 and r>p['rsi'] and v>=va*.75 and rl<=a*1.1 and c<hi(i-1,8)
        dip=dipraw and not prevdip and not(coreS or ignS or retS) and not(e20<e50<z['e50'] and (c<=e50 or dp<=dm)); prevdip=dipraw
        long=coreL or ((ignL or retL) and eb and r<=70) or dip; short=coreS or ignS or retS
        direction=1 if long and not short else -1 if short and not long else 0
        # Candidate mode intentionally does not pretend to know broker-position state or reset retest levels on actual fills.
        if i!=len(h)-1: continue
        name='—'; stop=tp1=tp2=qty=risk=None; rejected=None
        if direction:
            if direction==1:
                tight=(retL and not coreL and not ignL) or (dip and not coreL and not ignL and not retL)
                stop=lo(i,4 if tight else 8)-a*.25
                name=('BREAK' if brL else 'TREND') if coreL else 'IGNITE HOLD' if ignL else 'TREND / DIP' if dip else 'SECOND CHANCE CONF'
            else:
                stop=hi(i,4 if retS and not coreS and not ignS else 8)+a*.25
                name=('BREAK' if brS else 'TREND') if coreS else 'IGNITE' if ignS else 'SECOND CHANCE'
            dist=direction*(c-stop); qty=min(165/c,4/max(dist,tick)); risk=qty*dist
            if not (dist>tick*2 and dist<=a*3.5 and dist/c<=.045 and qty>=minqty): rejected='Stop mesafesi / minimum miktar'; direction=0
            else: tp1=c+direction*dist*1.25; tp2=c+direction*dist*3.5
        result=dict(symbol=symbol,side='LONG' if direction>0 else 'SHORT' if direction<0 else 'BEKLE',setup=name,price=c,stop=stop if direction else None,tp1=tp1,tp2=tp2,qty=qty if direction else None,risk=risk if direction else None,adx=adx,rsi=r,volume=v/max(va,1e-30),end=b['end'],rejected=rejected)
    if result is None: raise ValueError('Yeterli eşleşen mum yok')
    return result
