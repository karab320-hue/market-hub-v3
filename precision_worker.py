"""Standalone Market Hub Precision worker. Never import from the public app.

Run python precision_worker.py for local simulation. For exchange demo use
--demo and DEMO_KEY_ID, DEMO_PEM_FILE. For production use --live and
LIVE_KEY_ID, LIVE_PEM_FILE. Store the private key outside the repository.
Use one dedicated account, one machine and persistent home storage. Do not
trade manually in the account. Never delete the ledger to clear a lock.
Ctrl+C or create STOP in the printed state folder to stop new submissions.
An unresolved submission stops the worker. Check Kalshi orders and fills
before any manual recovery. This does not close existing positions.
"""
import argparse, base64, os, sqlite3, time, uuid
from decimal import Decimal as D
from pathlib import Path
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding
import requests
import market_hub as h

PATH='/trade-api/v2/portfolio/events/orders'
NAMES=[n for n in h.NAMES if h.SERIES[n]!='NONE']
def ledger(file):
    db=sqlite3.connect(file)
    db.execute('PRAGMA synchronous=FULL')
    db.execute("""CREATE TABLE IF NOT EXISTS attempts(
        ticker TEXT PRIMARY KEY, ts INTEGER, state TEXT, payload TEXT, receipt TEXT)""")
    return db

def reserve(db,tick,now,body):
    import json
    with db:
        db.execute('BEGIN IMMEDIATE')
        used=db.execute("SELECT count(*) FROM attempts WHERE ts>=? OR state!='closed'",(now-86400,)).fetchone()[0]
        if used>=5 or db.execute("SELECT 1 FROM attempts WHERE state='unknown'").fetchone():
            return False
        return bool(db.execute("INSERT OR IGNORE INTO attempts VALUES(?,?,'unknown',?,NULL)",
                               (tick,now,json.dumps(body))).rowcount)

def order(m,side,ask):
    if side not in ('YES','NO') or m.get('status')!='active':return
    y=D(m['yes_ask_dollars'] if side=='YES' else m['yes_bid_dollars'])
    cost=y if side=='YES' else 1-y
    # No worse than recorded ask. Reserve at least 20 cents for fees.
    if not D('0.01')<=cost<=min(D('.90'),D(str(ask))):return
    tick=m['ticker']
    return dict(ticker=tick,client_order_id=str(uuid.uuid5(uuid.NAMESPACE_URL,'precision-v5/'+tick)),
                side='bid' if side=='YES' else 'ask',price=f'{y:.4f}',count='2.00',
                time_in_force='fill_or_kill',self_trade_prevention_type='taker_at_cross',
                exchange_index=int(m['exchange_index']))

def send(host,key,keyid,body):
    stamp=str(int(time.time()*1000))
    signature=key.sign((stamp+'POST'+PATH).encode(),padding.PSS(
        mgf=padding.MGF1(hashes.SHA256()),salt_length=padding.PSS.DIGEST_LENGTH),hashes.SHA256())
    headers={'KALSHI-ACCESS-KEY':keyid,'KALSHI-ACCESS-TIMESTAMP':stamp,
             'KALSHI-ACCESS-SIGNATURE':base64.b64encode(signature).decode()}
    r=requests.post(host+PATH,json=body,headers=headers,allow_redirects=False,timeout=4)
    if r.status_code!=201:raise RuntimeError(f'Order HTTP {r.status_code}. Reconcile before restart.')
    data=r.json()
    if D(data['remaining_count'])!=0 or D(data['fill_count']) not in (0,2):
        raise RuntimeError('Unexpected fill. Check account.')
    if D(data['fill_count']) and D(data['average_fee_paid'])>D('.10'):
        raise RuntimeError('Fee reserve exceeded. Check account.')
    return data

def run(mode):
    import json
    root=Path.home()/'.market-hub-precision'/mode
    root.mkdir(parents=True,exist_ok=True,mode=0o700)
    stop=root/'STOP'
    print(mode,root,flush=True)
    host='https://external-api.'+('demo.kalshi.co' if mode=='demo' else 'kalshi.com')
    h.API=host.replace('external-api.','external-api-read.')+'/trade-api/v2/markets'
    db=ledger(root/'risk.sqlite')
    if db.execute("SELECT 1 FROM attempts WHERE state='unknown'").fetchone():
        raise RuntimeError('Unconfirmed attempt. Reconcile with Kalshi. No automatic retry.')
    if mode!='paper':
        keyid=os.environ[mode.upper()+'_KEY_ID']
        key=serialization.load_pem_private_key(Path(os.environ[mode.upper()+'_PEM_FILE']).read_bytes(),password=None)
    start=None
    while not stop.exists():
        now=int(time.time())
        s=now//900*900
        if s!=start:
            start=s
            opening,quotes={},{}
            ids=tuple(t for n in NAMES for t in h.candidates(n,s))
            pending=[r[0] for r in db.execute("SELECT ticker FROM attempts WHERE state='open'")]
            if pending:
                with db:
                    for tick,m in h.batch(pending).items():
                        if m.get('status')=='finalized' and m.get('result') in ('yes','no'):
                            db.execute("UPDATE attempts SET state='closed' WHERE ticker=?",(tick,))
        if now-s<60:
            markets=h.batch(ids)
            for n in NAMES:
                if stop.exists() or time.time()>=s+60:break
                m=h.match(markets,n,s)
                if not m or m.get('status')!='active' or m['ticker'] in opening:continue
                p,_=h.conditional(h.kmodel(n,s),s,float(m['floor_strike']))
                if time.time()<s+60:opening[m['ticker']]=(n,p,m['floor_strike'])
                time.sleep(.15)
        elif 182<=now-s<237 and opening:
            missing=tuple(t for t in opening if t not in quotes)
            if missing:quotes.update(h.minute_data(missing,s+120))
            current=h.batch(tuple(opening))
            fetched=time.time()
            for tick,(q,ask) in sorted(quotes.items(),key=lambda item:-abs(item[1][0]-.5)):
                if tick not in opening:continue
                n,p,target=opening[tick]
                m=h.match(current,n,s)
                if not m or m['ticker']!=tick or m.get('floor_strike')!=target:continue
                side=h.decision(q,p,65,True)
                if side not in ('YES','NO') or h.display_call(side,now-s-120,h.quote_pair(m),time.time()-fetched,65)!=side:continue
                body=order(m,side,ask)
                ts=int(time.time())
                if not body or not 182<=ts-s<237 or stop.exists():continue
                if not reserve(db,tick,ts,body):continue
                if stop.exists() or time.time()>=s+237:raise RuntimeError('Stopped before submission')
                receipt={'simulation':True} if mode=='paper' else send(host,key,keyid,body)
                with db:
                    db.execute("UPDATE attempts SET state='open',receipt=? WHERE ticker=?",(json.dumps(receipt),tick))
                print(ts,tick,side,mode,receipt.get('fill_count','simulated'),flush=True)
        time.sleep(4)

if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    choice=parser.add_mutually_exclusive_group()
    for name in ('live','demo'):
        choice.add_argument('--'+name,action='store_const',const=name,dest='mode')
    run(parser.parse_args().mode or 'paper')
