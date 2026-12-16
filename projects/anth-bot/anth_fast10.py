"""RC10. No network access or order ownership in this module."""
import sys,json,threading,time,math,functools
from pathlib import Path
from collections import deque
from eth_utils import keccak
from eth_account.messages import hash_domain
import anth_book10
_base=str(Path(__file__).resolve().parent/'_anth_vendor10')
sys.path.insert(0,_base)
try:
    import orjson,coincurve
finally:
    sys.path.remove(_base)
if orjson.__version__!='3.11.7' or coincurve.__version__!='21.0.0':
    raise RuntimeError('unverified native library version')
# Cache immutable EIP712 domain and the secp256k1 signing context.
_header=b'\x19\x01'+hash_domain(dict(name='AsterSignTransaction',version='1',chainId=1666,verifyingContract='0x'+'00'*20))
_typehash=keccak(text='Message(string msg)')
_clock=threading.Lock()
_last=0
def nonce():
    global _last
    with _clock:
        _last=max(time.time_ns()//1000,_last+1)
        return str(_last)
def signer(raw):
    if isinstance(raw,str):
        raw=bytes.fromhex(raw.removeprefix('0x'))
    return coincurve.PrivateKey(bytes(raw))
def sign(key,qs):
    start=time.perf_counter_ns()
    digest=keccak(_header+keccak(_typehash+keccak(qs.encode())))
    sig=key.sign_recoverable(digest,hasher=None)
    out=qs+'&signature=0x'+(sig[:64]+bytes([sig[64]+27])).hex()
    record('aster.sign',start)
    return out
def book(d,bids,sort=True):
    v=anth_book10.book(d,bids,sort)
    if v is not None:return v
    if sort:return sorted(((float(k),q) for k,q in d.items() if q>0),reverse=bids)
    return (max if bids else min)(map(float,d),default=0.)
# Keep lossless integer handling on control messages and order/fill identifiers.
def loads(raw):
    try:return orjson.loads(raw)
    except orjson.JSONDecodeError:return json.loads(raw)
def arc_loads(raw):
    if any(key in raw for key in ('"post"','"orderId"','"fills"','"orders"','"oid"')):return json.loads(raw)
    return loads(raw)
def encode_ws(obj):
    return orjson.dumps(obj).decode()
def freeze(payload):
    try:
        data=orjson.dumps(payload,option=orjson.OPT_NON_STR_KEYS)
        if b'null' not in data:return data.decode()
    except (ValueError,TypeError):pass
    return json.dumps(payload,ensure_ascii=False)
_stats={}
def record(name,start,failed=False):
    dt=time.perf_counter_ns()-start
    if name not in _stats:_stats[name]=[deque(maxlen=512),0,0]
    s=_stats[name]
    s[0].append(dt)
    s[1]+=1
    s[2]+=int(failed)
def report():
    out={}
    for k,(q,n,err) in list(_stats.items()):
        xs=sorted(q)
        if not xs:continue
        out[k]=dict(count=n,exceptions=err,window=len(xs),p50Ms=round(xs[(len(xs)-1)//2]/1e6,4),
                    p95Ms=round(xs[math.ceil(len(xs)*.95)-1]/1e6,4),maxMs=round(xs[-1]/1e6,4))
    return out
def timed(name,fn):
    @functools.wraps(fn)
    async def observed(*args,**kwargs):
        start=time.perf_counter_ns()
        try:res=await fn(*args,**kwargs)
        except BaseException:
            record(name,start,True)
            raise
        record(name,start)
        return res
    return observed
def attach(cls,state):
    for name in ('arcus','aster','bp','edgex','ondo','lt','arcus_alo','aster_alo'):
        attr='order_'+name
        setattr(cls,attr,timed(name+'.order',getattr(cls,attr)))
    state.save_wal_async=timed('wal.wait',state.save_wal_async)
    cls.cancel_arcus_order=timed('arcus.cancel',cls.cancel_arcus_order)
async def wait(name,operation):
    start=time.perf_counter_ns()
    try:res=await operation
    except BaseException:
        record(name,start,True)
        raise
    record(name,start)
    return res
def evidence(venue,row,oid,spec,buy,size,finite,receipt):
    if not oid or not isinstance(row,dict) or str(row.get('id') or '')!=str(oid):return None
    if venue=='edgex':
        if str(row.get('contractId'))!=str(spec['contract_id']) or row.get('side')!=('BUY' if buy else 'SELL'):return None
        if finite(row.get('size'))!=size:return None
        q,v=finite(row.get('cumFillSize')),finite(row.get('cumFillValue'))
        if finite(row.get('cumMatchSize'))!=q or finite(row.get('cumFailSize'))!=0:return None
    elif venue=='bp':
        if row.get('symbol')!=spec['symbol'] or row.get('side')!=('Bid' if buy else 'Ask'):return None
        if finite(row.get('quantity'))!=size:return None
        q,v=finite(row.get('executedQuantity')),finite(row.get('executedQuoteQuantity'))
    else:return None
    status=str(row.get('status') or '').upper()
    if q is None or q<0 or q>size or (q and (v is None or v<=0)):return None
    if not q and v not in (0,None):return None
    if q and not math.isfinite(v/q):return None
    terminal=(status=='FILLED' and q==size) or status in ('CANCELED','CANCELLED','EXPIRED')
    return receipt(size,q,v/q if q else None,terminal,oid=str(oid))
