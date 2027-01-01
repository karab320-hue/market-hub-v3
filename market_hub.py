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

# Settled Kalshi contracts Nov 25–Dec 22, 2026 ET. Each row is a minute,
# each column a 5-point favorite band starting at 50. Cells are [wins, cases].
HOLDS = {'UP': [[[1920, 3622], [1864, 3294], [1529, 2516], [1161, 1776], [700, 975], [486, 606], [166, 197], [60, 69], [20, 20], [4, 4]],
        [[1341, 2654], [1456, 2524], [1368, 2245], [1355, 2017], [1111, 1556], [835, 1086], [492, 586], [250, 291], [104, 110], [11, 12]],
        [[1126, 2167], [1252, 2157], [1290, 2060], [1270, 1879], [1124, 1599], [1005, 1287], [812, 990], [476, 546], [257, 278], [34, 36]],
        [[935, 1812], [1074, 1854], [1152, 1862], [1201, 1752], [1156, 1623], [1036, 1317], [961, 1174], [740, 847], [476, 521], [145, 151]],
        [[799, 1544], [961, 1639], [967, 1536], [1064, 1606], [1118, 1526], [1067, 1365], [1068, 1293], [923, 1054], [773, 825], [289, 295]],
        [[768, 1377], [811, 1371], [868, 1393], [929, 1403], [1042, 1421], [1110, 1446], [1142, 1378], [1108, 1253], [998, 1068], [592, 611]],
        [[607, 1147], [688, 1147], [803, 1272], [851, 1274], [957, 1349], [1099, 1384], [1147, 1395], [1152, 1299], [1271, 1376], [1037, 1061]],
        [[506, 1011], [624, 1056], [661, 1065], [764, 1138], [869, 1210], [1010, 1288], [1094, 1333], [1271, 1455], [1493, 1624], [1570, 1604]],
        [[419, 875], [493, 874], [555, 925], [680, 987], [748, 1070], [870, 1126], [1078, 1305], [1237, 1418], [1629, 1769], [2257, 2297]],
        [[378, 739], [477, 828], [484, 799], [570, 857], [697, 967], [822, 1067], [970, 1162], [1091, 1246], [1605, 1719], [2936, 2993]],
        [[331, 625], [352, 629], [407, 659], [467, 707], [560, 772], [643, 876], [860, 1050], [1105, 1257], [1641, 1754], [3467, 3537]],
        [[261, 521], [318, 574], [286, 466], [379, 598], [457, 655], [532, 692], [722, 882], [925, 1070], [1513, 1618], [4129, 4204]],
        [[208, 369], [237, 441], [239, 398], [270, 408], [373, 505], [432, 575], [551, 685], [786, 893], [1283, 1384], [4264, 4330]],
        [[118, 239], [127, 221], [152, 245], [154, 240], [208, 303], [286, 371], [361, 443], [495, 571], [946, 1027], [3398, 3467]]],
 'DOWN': [[[1799, 3401], [1691, 2894], [1398, 2186], [990, 1443], [564, 775], [300, 375], [140, 161], [42, 50], [19, 20], [7, 7]],
          [[1380, 2537], [1450, 2477], [1367, 2135], [1101, 1592], [925, 1289], [646, 827], [390, 468], [150, 167], [79, 83], [12, 12]],
          [[1110, 2081], [1215, 2032], [1173, 1835], [1258, 1806], [1059, 1424], [800, 1042], [670, 808], [387, 424], [203, 220], [41, 42]],
          [[934, 1691], [1106, 1842], [1053, 1662], [1089, 1598], [1105, 1480], [1020, 1318], [789, 949], [653, 743], [391, 418], [119, 121]],
          [[802, 1513], [870, 1520], [984, 1548], [1072, 1530], [1103, 1474], [1040, 1345], [1050, 1254], [795, 906], [696, 742], [241, 243]],
          [[675, 1281], [767, 1311], [888, 1368], [900, 1318], [1019, 1363], [1129, 1423], [1092, 1300], [1011, 1137], [952, 1016], [514, 525]],
          [[616, 1155], [711, 1191], [763, 1195], [829, 1172], [940, 1288], [1057, 1305], [1123, 1348], [1106, 1237], [1162, 1227], [889, 907]],
          [[518, 974], [585, 1013], [694, 1071], [786, 1094], [834, 1125], [899, 1111], [1124, 1332], [1098, 1264], [1388, 1470], [1410, 1433]],
          [[442, 839], [532, 889], [623, 931], [655, 952], [741, 1018], [875, 1104], [984, 1180], [1181, 1352], [1500, 1597], [1976, 2011]],
          [[364, 694], [450, 710], [498, 796], [531, 794], [727, 954], [762, 994], [875, 1079], [1125, 1260], [1645, 1750], [2691, 2743]],
          [[306, 600], [341, 590], [420, 656], [493, 717], [555, 772], [717, 908], [814, 951], [987, 1126], [1590, 1702], [3387, 3447]],
          [[276, 497], [318, 535], [348, 527], [375, 576], [442, 628], [544, 706], [714, 853], [874, 980], [1432, 1535], [4040, 4103]],
          [[188, 358], [221, 367], [275, 429], [300, 429], [354, 499], [422, 538], [526, 646], [821, 900], [1303, 1389], [4190, 4261]],
          [[120, 224], [125, 214], [125, 217], [168, 241], [230, 313], [262, 327], [334, 415], [451, 513], [947, 1016], [3377, 3427]]]}

def hold_stat(minute,p):
    if p is None or not 1<=minute<=14 or not 0<p<1 or pair(p)[0]==pair(p)[1]:
        return '—','No leader or no remaining time'
    side='UP' if p>.5 else 'DOWN'
    band=min(9,(round(max(p,1-p)*10000)-5000)//500)
    wins,total=HOLDS[side][minute-1][band]
    if total<100:return '—','Fewer than 100 matches'
    arrow='↑' if side=='UP' else '↓'
    low=50+band*5
    return f'{arrow} {wins/total:.1%}',f'{side} won {wins:,} of {total:,} times with a {low}% to under {low+5}% lead probability'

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
        lines=['<div class="mhminutes"><div class="mhrow mhhead"><span>Min</span><span>↑ UP</span><span></span><span>↓ DOWN</span><span>HOLD %</span></div>']
        for i in range(1,done+1):
            p=values.get(i)
            up,down=pair(p)
            hold,detail=hold_stat(i,p)
            bar='' if p is None else f'<div style="width:{up};height:100%;background:#64ebc3"></div>'
            lines.append(f'<div class="mhrow"><span>{i:02}</span><b style="color:#64ebc3">{up}</b>'
                         f'<div class="mhbar" style="background:{"#ffa097" if bar else "#31465c"}">{bar}</div>'
                         f'<b style="color:#ffa097">{down}</b><b style="color:#ffe09c" title="{detail}">{hold}</b></div>')
        st.markdown(''.join(lines)+'</div>',unsafe_allow_html=True)
        if error:st.caption('Showing verified minutes while the feed reconnects.')
        elif points is None:st.caption('Updating the latest minute…')
        st.caption('Hold % shows how often the leading side (↑ UP or ↓ DOWN) won at settlement, even if it temporarily lost the lead. Based on the same minute and similar Kalshi odds across 25 markets.')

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
        st.write('Hold % uses 25,000 settled contracts from Nov 25–Dec 22, 2026 ET, grouped by minute, leading side and five-point odds range. For example, 72% UP uses UP readings from 70% to under 75%. Hover over a rate for the counts. A dash appears for missing quotes, ties, fewer than 100 matches or minute 15 when the interval ends. These historical rates do not guarantee the result.')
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
    .mhrow{display:grid;grid-template-columns:24px 49px minmax(0,1fr) 54px 70px;align-items:center;gap:5px;font-size:14px;line-height:1.85;text-align:right}
    .mhrow span:first-child{text-align:left}
    .mhhead{font-size:12px;letter-spacing:.4px}
    @media(max-width:520px){.mhminutes{padding:8px 4px}.mhrow{grid-template-columns:22px 43px minmax(0,1fr) 50px 60px;gap:3px;font-size:12px}.mhhead{font-size:10px}}
    .mhbar{height:10px;border-radius:6px;overflow:hidden}
    </style>""",unsafe_allow_html=True)
    st.title('Market Hub Simple')
    dashboard()

if __name__=='__main__':main()
