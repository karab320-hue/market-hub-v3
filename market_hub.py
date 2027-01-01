"""Market Hub Simple. Read-only public data, no account credentials."""
import time, threading
from concurrent.futures import ThreadPoolExecutor
from zoneinfo import ZoneInfo
import requests, streamlit as st, pandas as pd, numpy as np
ET=ZoneInfo("America/New_York")
API='https://external-api-read.kalshi.com/trade-api/v2/markets'
GROUPS={
'Crypto':['BTC','SOL','ETH','XRP','DOGE','ZEC','NEAR','HYPE'],
'Metals':['Gold','Silver','Copper','Platinum','Palladium'],
'Energy':['WTI Crude Oil','Natural Gas','Brent Crude Oil'],
'Treasuries':['2-year yield','5-year yield','10-year yield','20-year yield'],
'Forex':['AUD/USD','USD/MXN','USD/CAD','GBP/USD','EUR/USD','USD/JPY']}
NAMES=sum(GROUPS.values(),[])
SERIES=dict(zip(NAMES,'BTC SOL ETH XRP DOGE ZEC NEAR HYPE GOLD SILVER COPPER PLATINUM PALLADIUM WTI NATGAS BRENT 2YRRATE 5YRRATE 10YRRATE NONE AUDUSD USDMXN USDCAD GBPUSD EURUSD USDJPY'.split()))
def markets(n,status):
    r=requests.get(API,params={'series_ticker':'KX'+SERIES[n]+'15M','status':status,'limit':300 if status=='settled' else 5},timeout=14)
    r.raise_for_status()
    return [m for m in r.json()['markets'] if m['ticker'].startswith('KX'+SERIES[n]+'15M-')]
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
def kpool():return ThreadPoolExecutor(6),{},threading.Lock(),ThreadPoolExecutor(2)
def async_read(key,ttl,fn,*args):
    workers,cache,lock,quotes=kpool()
    if key[0]=='live':workers=quotes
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

def clock(t):
    return pd.Timestamp(t,unit='s',tz='UTC').tz_convert(ET).strftime('%I:%M %p').lstrip('0')

def timing(now):
    start=now//900*900
    window=start if now-start<300 else start+900
    return start,window,180<=now-start<300

def pair(p):
    if p is None or not np.isfinite(p) or not 0<=p<=1:
        return '—','—'
    a=round(p*1000)
    return f'{a/10:.1f}%',f'{(1000-a)/10:.1f}%'

def card(name,p,q):
    def line(title,v):
        up,down=pair(v)
        return f'<div class="mhline"><span>{title}</span><b style="color:#64ebc3">{up}</b><b style="color:#ffa097">{down}</b></div>'
    return (f'<article class="mhcard"><strong>{name}</strong>'
        '<div class="mhline mhsmall"><span></span><span>↑ UP</span><span>↓ DOWN</span></div>'
        +line('Bot · open',p)+line('Kalshi',q)+'</article>')

KEYS=[n for n in NAMES if SERIES[n]!='NONE']

def minute_quotes(markets,tid,start,done):
    points={}
    for market in markets:
        if market.get('market_ticker')!=tid:continue
        for bar in market.get('candlesticks',[]):
            try:
                minute,rem=divmod(bar['end_period_ts']-start,60)
                if rem or not 1<=minute<=min(15,done):continue
                p=quote_pair({f'yes_{side}_dollars':bar[f'yes_{side}']['close_dollars']
                              for side in ('bid','ask')})
                if p is not None:points[minute]=p
            except (KeyError,TypeError,ValueError):continue
    return points

def load_minutes(name,start,done):
    market=match(batch(candidates(name,start)),name,start)
    if not market:return {}
    tid=market['ticker']
    response=requests.get(API+'/candlesticks',params={
        'market_tickers':tid,'start_ts':start,'end_ts':start+60*done,
        'period_interval':1},timeout=10)
    response.raise_for_status()
    return minute_quotes(response.json()['markets'],tid,start,done)

def minute_chart(s,now):
    with st.expander('Minute by minute · Kalshi',expanded=True):
        a,b=st.columns(2)
        name=a.selectbox('Market',KEYS,key='minute_market')
        previous=b.selectbox('15-minute interval',['Current','Previous'],key='minute_period')=='Previous'
        start=s-900 if previous else s
        done=min(15,(now-start)//60)
        st.caption(f'{name} · {clock(start)} – {clock(start+900)} ET · Kalshi midpoint at each minute close')
        if not done:
            st.caption('Minute 1 appears after the first minute closes.')
            return
        points,_,error=async_read(('minute',start,name,done),15 if now<start+1020 else 180,
                                   load_minutes,name,start,done)
        history=st.session_state.setdefault('minute_history',{})
        for key in list(history):
            if key[0]<s-900:history.pop(key)
        values=history.setdefault((start,name),{})
        if points:values.update(points)
        if not values:
            st.caption('Retrying minute data…' if error else 'Loading minute data…' if points is None else 'No verified minute quotes for this interval.')
            return
        lines=['<div class="mhminutes"><div class="mhrow mhhead"><span>Min</span><span>↑ UP</span><span></span><span>↓ DOWN</span></div>']
        for i in range(1,done+1):
            p=values.get(i)
            up,down=pair(p)
            bar='' if p is None else f'<div style="width:{up};height:100%;background:#64ebc3"></div>'
            lines.append(f'<div class="mhrow"><span>{i:02}</span><b style="color:#64ebc3">{up}</b>'
                         f'<div class="mhbar" style="background:{"#ffa097" if bar else "#31465c"}">{bar}</div>'
                         f'<b style="color:#ffa097">{down}</b></div>')
        st.markdown(''.join(lines)+'</div>',unsafe_allow_html=True)
        if error:st.caption('Showing verified minutes while the feed reconnects.')
        elif points is None:st.caption('Updating the latest minute…')
        st.caption('These percentages track Kalshi. The bot’s opening estimate stays fixed below.')

@st.fragment(run_every=2)
def dashboard():
    now=int(time.time())
    s,w,active=timing(now)
    left=s+900-now
    ids=tuple(k for n in KEYS for k in candidates(n,s))
    cur,at,error=async_read(('live',s),8,batch,ids)
    if not 0<=now-at<=30:cur=None
    title='Suggested entry window' if w==s else 'Next entry window'
    shade='#9cf1d6' if active else '#e5eefc'
    st.markdown(f"""<div style="background:{shade};color:#142841;border-radius:14px;padding:14px 18px">
    <b>{title} · {clock(w+180)} – {clock(w+300)} ET</b><br>
    {clock(s)} – {clock(s+900)} ET &nbsp; · &nbsp; {left//60:02}:{left%60:02} left</div>""",unsafe_allow_html=True)
    st.caption('Manual only · Bot estimates stay fixed for 15 minutes. Kalshi shows the latest bid/ask midpoint. A dash means no verified estimate.')
    if not cur:st.caption('Refreshing Kalshi quotes…' if not error else 'Kalshi data unavailable. Retrying automatically.')
    minute_chart(s,now)
    for group,names in GROUPS.items():
        cards=[]
        for n in names:
            p=q=None
            if n in KEYS and cur:
                try:
                    m=match(cur,n,s)
                    if m and m.get('status')=='active':
                        q=quote_pair(m)
                        rows,_,_=async_read(('hist',s,n),900,kmodel,n,s)
                        target=float(m['floor_strike'])
                        if rows and np.isfinite(target):
                            memo=st.session_state.setdefault('opening',{})
                            if memo.get('start')!=s:memo.clear();memo['start']=s
                            if n not in memo:memo[n]=conditional(rows,s,target)[0]
                            p=memo[n]
                except (TypeError,ValueError,KeyError,OverflowError):
                    p=None
            cards.append(card(n,p,q))
        st.markdown(f'<h3>{group}</h3><div class="mhgrid">{"".join(cards)}</div>',unsafe_allow_html=True)
    with st.expander('How to read the numbers'):
        st.write('UP includes finishing exactly at the target. DOWN means finishing below it. The bot compares the last two 45-minute target changes with past settled contracts, requiring 30 matching patterns and smoothing toward 50%. Kalshi percentages can change throughout the interval. Quotes with spreads over 15¢ are hidden. No dedicated 20-year contract is configured.')
        st.write('The suggested window covers minutes 3 and 4 after opening. It is a timing reminder only. No entry time is proven best. This dashboard cannot place orders.')
        st.write('Historical check · Dec 23–30, 2026 · The opening model was correct on 2,193 of 4,297 eligible directional calls (51.0%). This excludes tied estimates and requires a valid first-minute quote. It measures direction only, before trading costs.')

def main():
    st.set_page_config(page_title='Market Hub Simple',layout='wide')
    st.markdown("""<style>
    .mhgrid{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,245px),1fr));gap:12px}
    .mhcard{background:#102239;color:#fff;padding:16px;border-radius:15px;font-size:17px;font-variant-numeric:tabular-nums}
    .mhline{display:grid;grid-template-columns:1.25fr 1fr 1fr;align-items:center;text-align:right;line-height:1.8}
    .mhline span:first-child{text-align:left;color:#c4d3e7;font-size:14px}
    .mhsmall{color:#c4d3e7;font-size:12px;letter-spacing:1px;margin-top:6px}
    .mhminutes{background:#102239;color:#d6e2ef;border-radius:14px;padding:10px 12px;font-variant-numeric:tabular-nums}
    .mhrow{display:grid;grid-template-columns:26px 52px 1fr 62px;align-items:center;gap:5px;font-size:14px;line-height:1.85;text-align:right}
    .mhrow span:first-child{text-align:left}
    .mhhead{font-size:12px;letter-spacing:.4px}
    .mhbar{height:10px;border-radius:6px;overflow:hidden}
    </style>""",unsafe_allow_html=True)
    st.title('Market Hub Simple')
    dashboard()

if __name__=='__main__':main()
