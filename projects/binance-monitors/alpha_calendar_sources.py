"""Combine Binance active claims with Alpha123's earlier public announcements."""

from datetime import datetime, timezone, timedelta

CST = timezone(timedelta(hours=8))
MIRROR = 'https://alpha123.net/api/data?fresh=1'

def mirror():
    import requests
    with requests.get(MIRROR, timeout=12) as r:
        r.raise_for_status()
        payload=r.json()
    rows=payload['airdrops']; today=datetime.now(CST).date().isoformat()
    if not isinstance(rows,list): raise ValueError('invalid mirror schema')
    result=[]
    for row in rows:
        if not isinstance(row,dict) or not row.get('token') or not row.get('date'): raise ValueError('invalid calendar event')
        if str(row['date'])>=today and str(row.get('status','')).lower() not in {'ended','finished','expired','cancelled','closed'}: result.append(dict(row))
    return result

def collect(official, log, get_mirror=None):
    events={}; sources=[]; checked=0; errors=[]
    def ident(row):return (str(row.get('token','')).strip().upper(),str(row.get('date') or ''),str(row.get('phase') or 1))
    try:
        page=official();checked=page['checked_configs'];sources.append('binance_official')
        for row in page['airdrops']:events[ident(row)]=dict(row)
    except Exception as e: errors.append('binance_official:'+type(e).__name__)
    try:
        rows=(get_mirror or mirror)();sources.append('alpha123.net')
        for row in rows:
            key=ident(row);old=events.get(key,{})
            events[key]={**old,**{k:v for k,v in row.items() if v not in (None,'') or k not in old}}
    except Exception as e: errors.append('alpha123.net:'+type(e).__name__)
    if errors:log('calendar degraded: '+', '.join(errors))
    if not sources:raise RuntimeError('all calendar sources unavailable')
    for key,row in events.items():
        if key[1] and key[0] not in ('ALPHA 盲盒',''):row['calendar_id']=':'.join(key)
    return {'airdrops':list(events.values()),'source':'+'.join(sources),'checked_configs':checked,'partial':bool(errors)}
