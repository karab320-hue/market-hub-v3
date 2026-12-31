import time,sqlite3
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import numpy as np,pandas as pd,requests,streamlit as st,plotly.graph_objects as go
from sklearn.preprocessing import StandardScaler
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import make_pipeline
from threadpoolctl import threadpool_limits
from zoneinfo import ZoneInfo


from urllib.parse import quote
import threading
from html import escape
ET=ZoneInfo('America/New_York')
Q=pd.Timedelta(minutes=15)
DB=Path(__file__).with_name('kalshi_v3.sqlite')
GROUPS={
'Crypto':{c:(c if c!='HYPE' else 'HYPE32196')+'-USD' for c in ['BTC','SOL','ETH','XRP','DOGE','ZEC','NEAR','HYPE']},
'Metals':{'Gold':'GC=F','Silver':'SI=F','Copper':'HG=F','Platinum':'PL=F','Palladium':'PA=F'},
'Energy':{'WTI Crude Oil':'CL=F','Natural Gas':'NG=F','Brent Crude Oil':'BZ=F'},
'Treasuries':{'2-year note':'ZT=F','5-year note':'ZF=F','10-year note':'ZN=F','Long bond (20Y proxy)':'ZB=F'},
'Forex':{'AUD/USD':'AUDUSD=X','USD/MXN':'MXN=X','USD/CAD':'USDCAD=X','GBP/USD':'GBPUSD=X','EUR/USD':'EURUSD=X','USD/JPY':'JPY=X'}}
SYMS={n:s for items in GROUPS.values() for n,s in items.items()}
TYPE={n:g for g,items in GROUPS.items() for n in items}
def label(t):return t.tz_convert(ET).strftime('%b %d · %I:%M %p')
IDS=[('Crypto.BTC/USD', 'e62df6c8b4a85fe1a67db44dc12de5db330f7ac66b72dc658afedf0f4a415b43'), ('Crypto.SOL/USD', 'ef0d8b6fda2ceba41da15d4095d1da392a0d2f8ed0c6c7bc0f4cfac8c280b56d'), ('Crypto.ETH/USD', 'ff61491a931112ddf1bd8147cd1b641375f79f5825126d665480874634fd0ace'), ('Crypto.XRP/USD', 'ec5d399846a9209f3fe5881d70aae9268c94339ff9817e8d18ff19fa05eea1c8'), ('Crypto.DOGE/USD', 'dcef50dd0a4cd2dcc17e45df1676dcb336a11a61c69df7a0299b0150c672d25c'), ('Crypto.ZEC/USD', 'be9b59d178f0d6a97ab4c343bff2aa69caa1eaae3e9048a65788c529b125bb24'), ('Crypto.NEAR/USD', 'c415de8d2eba7db216527dff4b60e8f3a5311c740dadb233e13e12547e226750'), ('Crypto.HYPE/USD', '4279e31cc369bbcc2faf022b382b080e32a8e689ff20fbc530d2a603eb6cd98b'), ('Metal.XAU/USD', '765d2ba906dbc32ca17cc11f5310a89e9ee1f6420508c63861f2f8ba4ee34bb2'), ('Metal.XAG/USD', 'f2fb02c32b055c805e7238d628e5e9dadef274376114eb1f012337cabe93871e'), ('Commodities.Index.COPPER/USD', '4073f4c331bf7920a3887536093b57c78ea535e88ac09c761e5b949221c33414'), ('Metal.XPT/USD', '398e4bbc7cbf89d6648c21e08019d878967677753b3096799595c78f805a34e5'), ('Metal.XPD/USD', '80367e9664197f37d89a07a804dffd2101c479c7c4e8490501bc9d9e1e7f9021'), ('Commodities.Index.PYTHOIL/USD', '67784f72e95ac01337edb7d7bd5bbd1c03669101b7068a620df228ed4e52ef14'), ('Commodities.Index.NATGAS/USD', '45f95717fbe158e896415d1cea33814d73e54169022a8f7bcbb815ebef92f71c'), ('Commodities.Index.BRENT/USD', 'f33ce961935076ef4dc98be75cf2126046eac1bffdcd7a0fa05ccf18b746fda6'), ('InterestRate.US2Y', '7d01ec0cb9d38918cd497f97b24cb6cea5552993f5da05863886e6a2d33ee0aa'), ('InterestRate.US5Y', '7d220b081152db0d74a93d3ce383c61d0ec5250c6dd2b2cdb2d1e4b8919e1a6e'), ('InterestRate.US10Y', '9c196541230ba421baa2a499214564312a46bb47fb6b61ef63db2f70d3ce34c1'), ('InterestRate.US20Y', 'd95ba41330c700be721a7ef0931a7a995ddbf7efaac98aad11995a4822cd8dc2'), ('FX.AUD/USD', '67a6f93030420c1c9e3fe37c1ab6b77966af82f995944a9fefce357a22854a80'), ('FX.USD/MXN', 'e13b1c1ffb32f34e1be9545583f01ef385fde7f42ee66049d30570dc866b77ca'), ('FX.USD/CAD', '3112b03a41c910ed446852aacf67118cb1bec67b2cd0b9a214c58cc0eaa2ecca'), ('FX.GBP/USD', '84c2dde9633d93d1bcad84e7dc41c9d56578b7ec52fabedc1f335d673df0a7c1'), ('FX.EUR/USD', 'a995d00bb36a63cef7fd2c287dc105fc8f3d93779f062f09551b0af3e81ec30b'), ('FX.USD/JPY', 'ef2c98c804ba503c6a707e38be4dfbb16683775f195b091252bf24693042fd52')]
import json
API='https://external-api.kalshi.com/trade-api/v2/markets'
NAMES=list(SYMS)
NAMES[NAMES.index('Long bond (20Y proxy)')]='20-year yield'
SERIES=dict(zip(NAMES,'BTC SOL ETH XRP DOGE ZEC NEAR HYPE GOLD SILVER COPPER PLATINUM PALLADIUM WTI NATGAS BRENT 2YRRATE 5YRRATE 10YRRATE NONE AUDUSD USDMXN USDCAD GBPUSD EURUSD USDJPY'.split()))
def pyth(key):
    r=requests.get('https://hermes.pyth.network/v2/updates/price/latest',params=[('ids[]',i) for _,i in IDS[8:]],headers={'Authorization':'Bearer '+key},timeout=10)
    r.raise_for_status()
    prices={}
    byid={i:n for n,(_,i) in zip(NAMES,IDS)}
    for obj in r.json()['parsed']:
        p=obj['price'];k=byid.get(obj['id'].removeprefix('0x'))
        if k:prices[k]=(float(p['price'])*10**p['expo'],int(p['publish_time']),float(p['conf'])*10**p['expo'])
    return prices
def markets(n,status):
    r=requests.get(API,params={'series_ticker':'KX'+SERIES[n]+'15M','status':status,'limit':300 if status=='settled' else 5},timeout=14)
    r.raise_for_status()
    return [m for m in r.json()['markets'] if m['ticker'].startswith('KX'+SERIES[n]+'15M-')]
NAMES[19]='20-year yield'
def ticker(n,s):
    end=pd.Timestamp(s+900,unit='s',tz='UTC').tz_convert(ET)
    return 'KX'+SERIES[n]+'15M-'+end.strftime('%y%b%d%H%M-%M').upper()

def candidates(n,s):
    t=ticker(n,s)
    if '/' not in n:return (t,)
    return tuple(t[:-2]+suffix for suffix in ('00','15','30','45'))

def match(cur,n,s):
    hits=[cur[k] for k in candidates(n,s) if k in cur and valid(cur[k],n,s)]
    return hits[0] if len(hits)==1 else None

def epoch(x):return int(pd.Timestamp(x).timestamp())
def valid(m,n,s):
    return (m.get('ticker') in candidates(n,s) and epoch(m['open_time'])==s and epoch(m['close_time'])==s+900
        and m.get('strike_type')=='greater_or_equal' and 'at least' in m.get('rules_primary','').lower())
def batch(ids):
    r=requests.get(API,params={'tickers':','.join(ids),'limit':100},timeout=10)
    r.raise_for_status()
    if r.headers.get('Date') and abs(time.time()-epoch(r.headers['Date']))>45:
        raise ValueError('Old response')
    return {m['ticker']:m for m in r.json()['markets'] if m['ticker'] in ids}
def kmodel(n,s):
    # Conditional historical YES frequency given the last two target changes.
    data=markets(n,'settled')
    rows={}
    for m in data:
        a=epoch(m['open_time'])
        if (a+900<=s and m.get('settlement_ts') and epoch(m['settlement_ts'])<=s and
            valid(m,n,a) and m.get('status')=='finalized' and m.get('result') in ('yes','no') and m.get('floor_strike') is not None):
            rows[a]=(float(m['floor_strike']),int(m['result']=='yes'))
    return rows

def conditional(rows,s,target):
    prices={a:v[0] for a,v in rows.items()}
    prices[s]=target
    def pattern(a):
        if any(a-j*2700 not in prices for j in (0,1,2)):return None
        return tuple(int(np.sign(prices[a-j*2700]-prices[a-(j+1)*2700])) for j in (0,1))
    # Prior interval may not yet be finalized. Use opening targets spaced 45 minutes apart.
    key=pattern(s)
    if key is None:return None,0
    ys=[v[1] for a,v in rows.items() if pattern(a)==key]
    return ((sum(ys)+10)/(len(ys)+20) if len(ys)>=30 else None),len(ys)

@st.cache_resource
def kpool():return ThreadPoolExecutor(4),{},threading.Lock()
def async_read(key,ttl,fn,*args):
    workers,cache,lock=kpool()
    with lock:
        for k in list(cache):
            if not isinstance(k,tuple) or not k or k[0] not in ('live','resolve','minute','hist'):
                continue
            # V4.2 history keys held the instrument name instead of an epoch.
            if len(k)<2 or not isinstance(k[1],(int,float)) or k[1]<time.time()-3600:
                cache.pop(k,None)
        item=cache.setdefault(key,dict(next=0,data=None,at=0,err=''))
        f=item.get('job')
        if f and f.done():
            try:
                value,received=f.result()
                item.update(data=value,at=received,err='',next=received+ttl)
            except Exception as ex:
                code=getattr(getattr(ex,'response',None),'status_code',None)
                item.update(err=str(code or type(ex).__name__),next=time.time()+(60 if code==429 else 25),data=None)
            item['job']=None
        if time.time()>=item['next'] and not item.get('job'):
            item['job']=workers.submit(lambda:(fn(*args),int(time.time())))
        return item['data'],item['at'],item['err']

def quote_pair(m):
    try:
        b,a=map(float,[m['yes_bid_dollars'],m['yes_ask_dollars']])
        if 0<b<=a<1 and a-b<=.150001:return (a+b)/2
    except (ValueError,KeyError,TypeError):pass
    return None

MODES={'Standard':55,'Precision':65,'High confidence':70,'Selective':75}
MINUTES={'Standard':4,'Precision':3,'High confidence':3,'Selective':4}

def decision(q,p,level,agree):
    side='YES' if q>=level/100 else 'NO' if q<=(100-level)/100 else 'PASS'
    if side!='PASS' and agree and (p is None or not np.isfinite(p) or p==.5 or (q>=.5)!=(p>=.5)):return 'PASS'
    return side

def display_call(call,elapsed,mid,age,level):
    if call not in ('YES','NO'):return call
    if elapsed>=120:return 'EXPIRED'
    if elapsed<60 or mid is None or not 0<=age<=20:return 'WAIT • checking quote'
    if decision(mid,None,level,False)!=call:return 'PASS • price changed'
    return call

def calc(df,level,agree,cost):
    g=df[(df.prob>=level/100)|(df.prob<=(100-level)/100)]
    if agree:g=g[g.model.notna()&(g.model!=.5)&((g.model>=.5)==(g.prob>=.5))]
    hits=((g.prob>=.5)==g.result).astype(int)
    net=100*(hits-g.ask)-cost
    return {'Calls':len(g),'Correct':int(hits.sum()),'Accuracy':pct(hits.mean()) if len(g) else '—',
            'Coverage':pct(len(g)/len(df)) if len(df) else '—','Priced':net.count(),
            'Est. ¢ per priced call':round(float(net.mean()),2) if net.count() else None}

def eligible(d):
    return d[d.result.isin([0,1]) & d.prob.between(0,1) & (d.received>=d.start+d.minute*60) & (d.received<d.start+(d.minute+1)*60)].copy()

def report(log,now,mode,confirm,cost):
    st.subheader('Forward test • all modes')
    st.caption('Each mode uses its own completed minute, received within the following 60 seconds. Only finalized results count. Coverage uses those eligible quotes. Agreement requires an on-time opening forecast. A 50/50 opening estimate is neutral. Results replay each filter on stored quotes, before any live price changes.')
    log=log.copy()
    log.loc[~((log.recorded>=log.start)&(log.recorded<log.start+60)),'model']=np.nan
    for name,t in MODES.items():
        for agree in [False,True]:
            log[name+(' + agree' if agree else '')]=[decision(q,p,t,agree) if pd.notna(q) and m==MINUTES[name] and 0<=r-s-60*m<60 else 'Excluded' for q,p,r,s,m in zip(log.prob,log.model,log.received,log.start,log.minute)]
    st.download_button('Export all forecasts and modes',log.to_csv(index=False),'V4_4_forward.csv')
    window=st.radio('Period',['24 hours','7 days','30 days'],horizontal=True)
    selected=log[log.start>=now-{'24 hours':1,'7 days':7,'30 days':30}[window]*86400]
    all_modes=eligible(selected)
    selected=selected[selected.minute==MINUTES[mode]]
    d=eligible(selected)
    st.caption(f'{len(d)} eligible • {selected.result.isna().sum()} pending • {selected.result.notna().sum()-len(d)} excluded. All markets are tracked regardless of display filter.')
    rows=[{'Mode':k,'Minute':MINUTES[k],'Cutoff':str(t)+'%','Agreement':'Required' if a else 'Optional',**calc(all_modes[all_modes.minute==MINUTES[k]],t,a,cost)} for k,t in MODES.items() for a in [False,True]]
    st.dataframe(rows,hide_index=True,width='stretch')
    if d.empty:
        st.info('Waiting for finalized on-time results. Keep this page active through the first five minutes of each interval.')
        return
    key=mode+(' + agree' if confirm else '')
    recent=d[d[key].isin(['YES','NO'])].sort_values('start',ascending=False).head(50).copy()
    if len(recent):
        recent['Outcome']=np.where(recent.result==1,'YES','NO')
        recent['Correct']=recent[key]==recent.Outcome
        recent['Open ET']=pd.to_datetime(recent.start,unit='s',utc=True).dt.tz_convert(ET).dt.strftime('%b %d %H:%M')
        st.write(f"Last {len(recent)} settled calls under these filters • {recent.Correct.sum()} correct • {recent.Correct.mean():.1%}")
        st.caption('Scores include original calls even if the quote later changed or the card expired. Ties in opening time share the same interval.')
        with st.expander('Review individual results'):
            st.dataframe(recent[['Open ET','name',key,'Outcome','Correct']],hide_index=True)
    st.caption('Estimates assume one contract at the minute-close ask, or one minus the YES bid for NO, less your cost assumption. Historical quotes may no longer be executable. Missing asks are omitted from cost estimates.')
    st.write('Selected mode by market')
    st.dataframe([{'Market':n,**calc(g,MODES[mode],confirm,cost)} for n,g in d.groupby('name')],hide_index=True,width='stretch')
    both=d[d.model.notna() & (d.model!=.5)]
    if len(both):
        same=(both.model>=.5)==(both.prob>=.5)
        st.write('Same versus opposite direction at the selected cutoff')
        st.dataframe([{'Direction':label,**calc(g,MODES[mode],False,cost)} for label,g in [('Same',both[same]),('Opposite',both[~same])]],hide_index=True)

def minute_data(ids,s):
    r=requests.get(API+'/candlesticks',params={'market_tickers':','.join(ids),'start_ts':s,'end_ts':s+60,'period_interval':1},timeout=14)
    r.raise_for_status()
    return read_bars(r.json()['markets'],s)
def read_bars(bars,s):
    out={}
    for market in bars:
        for b in market['candlesticks']:
            if b['end_period_ts']!=s+60:continue
            try:q=quote_pair({'yes_bid_dollars':b['yes_bid']['close_dollars'],'yes_ask_dollars':b['yes_ask']['close_dollars']})
            except (KeyError,TypeError):continue
            if q is not None:out[market["market_ticker"]]= (round(q,6),round(float(b["yes_ask"]["close_dollars"]) if q>=.5 else 1-float(b["yes_bid"]["close_dollars"]),6))
    return out
def settle(db,answers):
    for tick,n,s in db.execute('select ticker,name,start from matched where result is null').fetchall():
        m=answers.get(tick)
        if m and valid(m,n,s) and m['status']=='finalized' and m.get('result') in ('yes','no'):
            db.execute('update matched set result=? where ticker=?',(int(m['result']=='yes'),tick))

def interval(now):
    start=now//900*900
    return start,start+900-now

def cf(n,k,pem):
    import base64
    from cryptography.hazmat.primitives import serialization,hashes
    from cryptography.hazmat.primitives.asymmetric import padding
    path='/trade-api/v2/cfbenchmarks/values'
    idx='BRTI' if n=='BTC' else n+'USD_RTI'
    stamp=str(int(time.time()*1000))
    private=serialization.load_pem_private_key(pem.encode(),password=None)
    signature=private.sign((stamp+'GET'+path).encode(),padding.PSS(mgf=padding.MGF1(hashes.SHA256()),salt_length=padding.PSS.DIGEST_LENGTH),hashes.SHA256())
    headers={'KALSHI-ACCESS-KEY':k,'KALSHI-ACCESS-TIMESTAMP':stamp,'KALSHI-ACCESS-SIGNATURE':base64.b64encode(signature).decode()}
    r=requests.get('https://external-api-read.kalshi.com'+path,headers=headers,params={'id':idx},allow_redirects=False,timeout=8)
    r.raise_for_status()
    data=r.json()['data']['payload']
    if isinstance(data,dict):data=data.get('values',[data])
    out=[]
    for obj in data:
        if not isinstance(obj,dict) or obj.get('id',idx)!=idx:continue
        t=obj.get('time',obj.get('timestamp'))
        if t is None or obj.get('value') is None:continue
        ts=float(t) if str(t).replace('.','',1).isdigit() else epoch(t)
        out.append((int(ts/1000 if ts>1e11 else ts),float(obj['value'])))
    ts,v=max(out)
    return v,ts
def secret(k):
    try:return st.secrets.get(k,'')
    except Exception:return ''
def pct(v):return '—' if v is None else f'{v:.1%}'
def chartline(history,s,target):
    a=sorted(history.items())[-32:]
    if not a:return ''
    vals=[v[0] for _,v in a]+[target]
    lo=min(vals);span=max(vals)-lo or 1
    coords=' '.join(f'{j*300/(len(vals)-1):.1f},{55-(v-lo)*50/span:.1f}' for j,v in enumerate(vals))
    return f'<svg viewBox="0 0 300 60" width="100%"><polyline points="{coords}" stroke="#55d6cb" fill="none" stroke-width="2"/></svg>'

@st.fragment(run_every=1)
def panel(group,focus,mode,confirm,cost):
    now=int(time.time())
    s,left=interval(now)
    body=st.empty()
    # Clear the previous interval before rendering a new timer or signal.
    if st.session_state.get('display_start')!=s:
        body.info('Checking the new Kalshi interval…')
        st.session_state.display_start=s
    with body.container():
        render(group,focus,mode,confirm,cost,now,s,left)
    if interval(int(time.time()))[0]!=s:
        body.info('Interval closed. Checking the next contract…')
        st.rerun()

def render(group,focus,mode,confirm,cost,now,s,left):
    keys=[n for n in NAMES if SERIES[n]!='NONE']
    cur,at,error=async_read(('live',s),10,batch,tuple(k for n in keys for k in candidates(n,s)))
    if now-at>40:cur=None
    heading,timer=st.columns([4,1])
    start=pd.Timestamp(s,unit='s',tz='UTC')
    heading.subheader(label(start)+' – '+(start+Q).tz_convert(ET).strftime('%I:%M %p %Z'))
    timer.metric('Next interval',f'{left//60:02}:{left%60:02}')
    if not cur:st.info('Checking current Kalshi contracts. Estimates hidden until verified. '+error)
    else:st.caption(f'Kalshi snapshot fetched {now-at}s ago • YES includes equality • bid/ask snapshot age does not establish the last trade time.')
    pk=secret('PYTH_API_KEY');kid=secret('KALSHI_KEY_ID');pem=secret('KALSHI_PRIVATE_KEY')
    py,_,pe=async_read('pyth',15,pyth,pk) if pk else ({},0,'')
    notices=[];cards={};sources=[];series={};rules={}
    if pe:notices.append('Pyth '+pe)
    bars={}; problem=''
    minute=MINUTES[mode]
    due=s+minute*60
    active=(now-s)//60
    st.caption(f'{mode} • minute {minute} • {(start+pd.Timedelta(minutes=minute)).tz_convert(ET):%I:%M:%S %p} ET • expires 60 seconds later')
    if active in (3,4) and now-s>=active*60+2 and cur:
        wanted=tuple(sorted(m['ticker'] for n in keys if (m:=match(cur,n,s)) and m.get('status')=='active'))
        if wanted:
            bars,_,problem=async_read(('minute',s,active),10,minute_data,wanted,s+(active-1)*60)
            bars=bars or {}
    if problem:st.caption('Checkpoint data unavailable. Retrying • '+problem)
    with sqlite3.connect(DB,timeout=10) as db:
        db.execute('create table if not exists matched(ticker text primary key,name text,start int,recorded int,model real,mid real,result int)')
        db.execute('create table if not exists minute_v4(ticker text primary key,prob real,received int)')
        db.execute('create table if not exists fills41(ticker text primary key,ask real)')
        db.execute('create table if not exists checkpoints44(ticker text,minute integer,prob real,received integer,ask real,primary key(ticker,minute))')
        pending=[x[0] for x in db.execute('select ticker from matched where result is null and start<? order by start desc',(s,))]
        if pending:
            j=(now//120)%((len(pending)+59)//60)
            answers,_,se=async_read(('resolve',s,j),45,batch,tuple(pending[j*60:j*60+60]))
            if answers:settle(db,answers)
        for n in NAMES:
            crypto=n in GROUPS['Crypto']
            src='CF Benchmarks' if crypto else 'Pyth'
            ref=(py or {}).get(n)
            cause='Waiting' if pk else 'Key needed'
            if crypto:
                cause='Key and entitlement needed'
                if kid and pem:
                    ref,_,ce=async_read(('cf',n),25,cf,n,kid,pem)
                    cause=ce or 'Waiting'
            if ref:
                age=now-ref[1]
                cause=f'{ref[0]:.8g} · {age}s' if 0<=age<=45 else 'Stale • hidden'
            sources.append({'Instrument':n,'Reference':src,'Value · age or status':cause})
            m=match(cur or {},n,s);tick=m['ticker'] if m else ticker(n,s)
            text='No verified open market';line='';status='WAIT';color='#b8c8db'
            if SERIES[n]=='NONE':text='Reference only • no verified 20-year contract'
            elif m and valid(m,n,s) and m.get('status')=='active' and m.get('floor_strike') is not None:
                rules[n]=m;target=float(m['floor_strike'])
                hist,_,he=async_read(('hist',s,n),900,kmodel,n,s)
                if he:notices.append(n+' history '+he)
                mid=quote_pair(m)
                text=f'Target {target:.8g} · YES midpoint {pct(mid)}'
                old=db.execute('select model,recorded from matched where ticker=?',(tick,)).fetchone()
                p,count=None,0
                if hist:
                    p,count=conditional(hist,s,target)
                    series[n]=hist;line=chartline(hist,s,target)
                if old and old[0] is None:old=None
                if old:p=old[0]
                stamp=int(time.time())
                if p is not None and not old and s<=stamp<s+60 and 0<=stamp-at<=40 and at>=s:
                    db.execute('insert or ignore into matched values(?,?,?,?,?,?,NULL)',(tick,n,s,stamp,p,mid))
                    old=(p,stamp)
                if p is not None:
                    color='#6be0bd' if p>=.55 else '#ff8b94' if p<=.45 else '#cad6ef'
                    status=f'YES {pct(p)} · NO {pct(1-p)}'
                    text+='<br>'+('Frozen • logged' if old else 'Late • excluded')
                else:text+='<br>'+('History loading' if not hist else f'Insufficient history · {count} matches')
            if n in keys and n in rules:
                text+='<br>Opening model • '+status
                val=bars.get(tick)
                stamp=int(time.time())
                if val is not None and active in (3,4) and 0<=stamp-s-active*60<60:
                    db.execute('insert or ignore into checkpoints44 values(?,?,?,?,?)',(tick,active,val[0],stamp,val[1]))
                    db.execute('insert or ignore into matched values(?,?,?,?,?,?,NULL)',(tick,n,s,stamp,None,None))
                entry=db.execute('select prob,received from checkpoints44 where ticker=? and minute=?',(tick,minute)).fetchone()
                status=f'Waiting for minute {minute}' if stamp<due+2 else ('EXPIRED' if stamp>=due+60 else 'Checking candle')
                color='#cad6ef'
                if entry:
                    q,received=entry
                    ontime=due<=received<due+60
                    frozen=old[0] if old and s<=old[1]<s+60 else None
                    same=frozen is not None and frozen!=.5 and (frozen>=.5)==(q>=.5)
                    tag='NEUTRAL' if frozen==.5 else ('AGREE' if same else 'DISAGREE') if frozen is not None else 'Opening call missing'
                    status=decision(q,frozen,MODES[mode],confirm) if ontime else 'LATE • excluded'
                    original=status
                    status=display_call(original,stamp-due+60,mid if at>=due else None,stamp-at,MODES[mode])
                    reason='Below cutoff' if max(q,1-q)+1e-9<MODES[mode]/100 else 'Agreement required'
                    color='#6be0bd' if status=='YES' else '#ff8b94' if status=='NO' else '#cad6ef'
                    text+=f'<br>Minute {minute} • YES {q:.1%} / NO {1-q:.1%}<br>{tag}'
                    if frozen is not None:text+=f' · gap {abs(frozen-q)*100:.1f} pp'
                    if status=='PASS':text+='<br>'+reason
                    if ontime and original in ('YES','NO'):
                        text+=f'<br>Recorded at minute {minute} • {original}'
            cards[n]=f'<section style="background:#102138;color:white;border-radius:14px;padding:15px"><b>{n}</b><div style="font-size:18px;color:{color};margin:7px 0">{status}</div>{line}<div style="color:#c6d6e9;font-size:13px">{text}<br>{src} · {escape(cause)}</div></section>'

    if int(time.time())>=s+900:return
    for g,names in GROUPS.items():
        if group not in ('All',g):continue
        st.subheader(g)
        st.html('<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,270px),1fr));gap:12px">'+''.join(cards['20-year yield' if n.startswith('Long bond') else n] for n in names)+'</div>')
    if focus in rules:
        st.subheader(focus+' • Kalshi targets')
        m=rules[focus];st.write(m['rules_primary'])
        st.caption(f"{m['ticker']} · YES bid {m.get('yes_bid_dollars')} / ask {m.get('yes_ask_dollars')}")
        if focus in series:
            hist=series[focus]
            vals={a:v[0] for a,v in hist.items()};vals[s]=m['floor_strike']
            z=pd.Series(vals).sort_index();z.index=pd.to_datetime(z.index,unit='s',utc=True).tz_convert(ET)
            fig=go.Figure(go.Scatter(x=z.index,y=z,name='Opening target'))
            for span,c in [(5,'green'),(9,'orange'),(20,'royalblue')]:
                fig.add_scatter(x=z.index,y=z.ewm(span=span,adjust=False).mean(),name=f'EMA {span}',line_color=c)
            st.plotly_chart(fig,width='stretch')
    with st.expander('Reference feed status'):
        st.dataframe(sources,hide_index=True)
        if notices:st.caption('Retrying • '+', '.join(notices))
@st.fragment(run_every=15)
def results(mode,confirm,cost):
    with sqlite3.connect(DB,timeout=10) as db:
        log=pd.read_sql_query('select m.*,c.minute,c.prob,c.received,c.ask from matched m join checkpoints44 c using(ticker) order by start desc',db)
        legacy=pd.read_sql_query('select m.*,v.prob,v.received,f.ask from matched m join minute_v4 v using(ticker) left join fills41 f using(ticker) order by start desc',db)
    if not legacy.empty:st.download_button('Export earlier minute-one history',legacy.to_csv(index=False),'minute_one.csv')
    report(log,int(time.time()),mode,confirm,cost)

def main():
    st.set_page_config(page_title='Market Hub PRO V4.4',layout='wide')
    left,right=st.columns([4,1]);left.title('Market Hub PRO V4.4')
    left.caption('KALSHI   /   15 MINUTES   /   EASTERN TIME   /   PAPER RESEARCH')

    st.warning('Paper research • Precision and High confidence use minute 3. Standard and Selective use minute 4. It has no demonstrated edge over market prices.')
    st.caption('Signals expire one minute after their checkpoint. A changed or unavailable quote hides the signal. Percentages are market prices, not measured accuracy. Opening model shown below for comparison. Lines show past opening targets, not live spot prices. Optional authenticated quotes are reference only. Treasury contracts track yields.')
    a,b=st.columns(2)
    group=a.selectbox('Show',['All']+list(GROUPS))
    focus=b.selectbox('Detailed target chart',[n for n in NAMES if SERIES[n]!='NONE'])
    mode=st.radio('Minimum market midpoint',list(MODES),index=3,format_func=lambda k:f'{k} · {MODES[k]}%',horizontal=True)
    confirm=st.checkbox('Require agreement with the on-time opening model',value=True)
    cost=st.number_input('Assumed costs per contract in cents (0 = before fees)',0.,100.,0.,.1)
    st.caption('All eight combinations are tracked. PASS means the selected filters were not met. A late opening estimate cannot confirm a signal. Keep the dashboard open from before the interval through minute five.')
    panel(group,focus,mode,confirm,cost)
    results(mode,confirm,cost)
    with st.expander('Forecast method'):
        st.write('The midpoint averages the YES bid and ask at the selected checkpoint. Ignore missing, crossed or wider than 15 cent spreads. The selected cutoff applies to both the checkpoint midpoint and the latest snapshot. The earlier V3 estimate uses matching opening-target patterns and remains separate. Only the exact contract and candle ending at the scheduled checkpoint qualify. No orders are placed. Export often as storage can reset.')
if __name__=='__main__':main()
