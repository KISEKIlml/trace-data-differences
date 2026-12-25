"""Compare payment samples using archived outputs. Never infer the source from table depth."""
from collections import Counter
from datetime import date, timedelta
from decimal import Decimal as D, ROUND_HALF_UP, localcontext
import json

from dashboard_history import signature


def one(seq):
    item, = seq
    return item


def key(row):
    return row["a"], row["z"]


def cents(x):
    return x.quantize(D(".01"), rounding=ROUND_HALF_UP)


def bag(rows):
    return Counter(json.dumps(r,sort_keys=True) for r in rows)


def shape(tables, cols, table=None):
    return one((t, pair) for t, groups in tables.items() for pair in groups if (not table or t==table)
               and all(rows and set(cols.split()) <= rows[0].keys() for rows in pair))


def witness(item, tables, hits, span):
    day = date.fromisoformat(one(item["dates"]))
    prev = str(day-timedelta(days=1))
    col = "f"+item["row"] if span else "val0"
    field = item["field"]
    if (span and field != "example_window_total") or (not span and field!="example_running_total"):
        return
    target, main = shape(tables,"a z param "+col,item["table"])
    label = one(a for a,b,_ in item["fieldEdges"] if b == target+"."+field)
    tag, labels = shape(tables,"a z param "+col,label.rsplit(".",1)[0])
    if label != tag+"."+field:
        return
    charge, features = shape(tables,"a z dt running_value window_value")
    daily, payments = shape(tables,"a z dt amt1 local_amt")
    cumulative, balances = shape(tables,"a z dt amt amt1 c", one(t for t in tables
        if t!=daily and any(pair[0] and "amt1" in pair[0][0] for pair in tables[t])))
    orders, bills = shape(tables,"a z dt rate nominal sig")
    mids = [(t,p) for t,groups in tables.items() for p in groups if t not in (target,tag)
            and all(g and col in g[0] for g in p)]
    if span:
        profile,profiles = one((t,p) for t,p in mids if max(x['dt'] for x in p[0])==str(day))
        feature,wide = one((t,p) for t,p in mids if max(x['dt'] for x in p[0])==prev)
        rates, history = shape(tables,"dt c rate",one(t for t,groups in tables.items()
            if any(g[0] and set(g[0][0])=={"dt","c","rate"} for g in groups)))
        quote = item["first"]
        path = [(target,field),(tag,field),(profile,"window_total"),(feature,"window_total"),
                (charge,"window_total"),(daily,"base_value"),(orders,"conversion_factor"),
                (rates,"exchange_rate"),(quote,"exchange_rate")]
        coins = set().union(*(x["coins"] for x in hits))
        means, changed = exchange(tables[quote], history, coins, day-timedelta(days=1))
        equal = []
    else:
        feature,wide = one(mids)
        path = [(target,field),(tag,field),(feature,field),(charge,field)]
        equal = [cumulative,daily,orders]
        if not all(bag(a)==bag(b) for a,b in [balances,payments,bills]):
            return
    if item['origin'] != '.'.join(path[-1]) or len(set(t for t,c in path))!=len(path):
        return
    def business(row):
        ident = (*key(row),row["param"])
        return ident+(row['joined'],) if span else ident
    found=set()
    expected={s["key"]:s for s in hits}
    if not expected or len(expected)!=len(hits):
        return
    for row in main[0]:
        ident=business(row)
        stamp=signature(ident)
        if stamp not in expected:
            continue
        hit=expected[stamp]
        if stamp in found or (span and row["joined"]!=str(day)):
            return
        found.add(stamp)
        values=list(map(D,hit["target" if span else "pair"]))
        if len(values)!=2 or values[0]==values[1]:
            return
        def sample(rows):
            return [x for x in rows if key(x)==key(row)]
        def match(rows, name, dt=None):
            return D(one(x[name] for x in sample(rows) if not dt or x["dt"]==dt))
        for i in range(2):
            for rows in [main[i],labels[i]]:
                if D(one(x[col] for x in rows if business(x)==ident and (not span or x["dt"]==str(day))))!=values[i]:
                    return
            if match(wide[i], col, prev if span else None)!=values[i]:
                return
            if match(features[i],"window_value" if span else "running_value",prev)!=values[i]:
                return
        if span:
            if any(match(rows,col,str(day))!=v for rows,v in zip(profiles,values)):
                return
            if not replay_order(sample, bills, payments, means, day, hit, values):
                return
        else:
            amounts=[D(x["amt"]) for x in sample(balances[0]) if x["dt"]==prev]
            if not amounts or cents(sum(amounts))!=values[0] or values[0]!=D(hit["now"]) or signature(row["a"])!=hit["account"]:
                return
    if found!=set(expected):
        return
    result = dict(kind="rates" if span else "balance",day=prev,count=len(found),
                  route=[t+"."+c for t,c in path],sources={t:"matched" for t,c in path[1:-1]})
    result["sources"].update({t:"equal" for t in equal})
    if span:
        result.update(coins=len(coins),changed=changed)
    return result


def exchange(quote_groups, history, coins, end):
    expected={(str(end-timedelta(days=i)),c) for i in range(31) for c in coins}
    rates,means=[],[]
    for i in range(2):
        first={}
        seen=set()
        for pair in quote_groups:
            for r in pair[i]:
                k=r["dt"],r["c"]
                if k not in expected:
                    continue
                stamp=r["tm"]
                if (k,stamp) in seen or not stamp.startswith(k[0]):
                    raise ValueError("ambiguous quote")
                seen.add((k,stamp))
                if k not in first or stamp<first[k]["tm"]:
                    first[k]=r
        rows=[r for r in history[i] if (r["dt"],r["c"]) in expected]
        daily={(r["dt"],r["c"]):D(r["rate"]) for r in rows}
        if set(first)!=expected or set(daily)!=expected or len(rows)!=len(expected) or any(
                daily[k]!=D(first[k]["rate"]) for k in expected):
            raise ValueError("incomplete FX window")
        rates.append(daily)
        means.append({c:sum(daily[d,k] for d,k in expected if k==c)/31 for c in coins})
    return means,sorted({k[0] for k in expected if rates[0][k]!=rates[1][k]})


def replay_order(sample,bills,payments,means,day,hit,values):
    prev=str(day-timedelta(days=1))
    orders=[[r for r in sample(rows) if r["dt"]==prev] for rows in bills]
    keys="c fee ch g sub country n orig nominal sig".split()
    if not orders[0] or {r["c"] for r in orders[0]}!=set(hit["coins"]) or (
        Counter(tuple(x[k] for k in keys) for x in orders[0])!=Counter(tuple(x[k] for k in keys) for x in orders[1])):
        return False
    daily,totals=[],[]
    for i,rows in enumerate(orders):
        for x in rows:
            rate=D(x["rate"])
            if not rate or abs(means[i][x["c"]]-rate)>max(D("1e-8"),abs(rate)*D("1e-12")):
                return False
        value=sum((D(x["nominal"])/D(x["rate"])).quantize(D(".000001"),rounding=ROUND_HALF_UP) for x in rows)
        window=[r for r in sample(payments[i]) if str(day-timedelta(days=30))<=r["dt"]<=prev]
        total=sum(D(r["amt1"]) for r in window)
        if (value!=sum(D(r["amt1"]) for r in window if r["dt"]==prev) or value!=D(hit["daily"][i])
                or total!=D(hit["summed"][i]) or cents(total)!=values[i] or D(hit["feature"][i])!=values[i]):
            return False
        daily.append(value)
        totals.append(total)
    return all(cents(totals[i]-daily[i]+daily[1-i])==values[1-i] for i in range(2))



def truncated(item,tables,hits):
    day = one(item["dates"])
    prev = str(date.fromisoformat(day)-timedelta(days=1))
    col = "f"+item["row"]
    field = item["field"]
    target,main = shape(tables,"a z dt "+col,item["table"])
    charge,features = shape(tables,"a z dt running_value",item["first"])
    wide,mid = shape(tables,"a z dt running_value",one(t for t,groups in tables.items() if t!=charge and
        any(g[0] and "running_value" in g[0][0] for g in groups)))
    profile,prevrows = shape(tables,"a z dt "+col,one(t for t,groups in tables.items() if t!=target and
        any(g[0] and col in g[0][0] for g in groups)))
    cumulative,totals = shape(tables,"dt a z amt amt1")
    if bag(totals[0])!=bag(totals[1]) or len({h['key'] for h in hits})!=len(hits):
        return
    for h in hits:
        ident = one(key(x) for x in main[0] if signature(key(x))==h["key"])
        values = list(map(D,h["values"]))
        if values[0]==values[1]:
            return
        for i in range(2):
            for group,alias,dt,expected in ((main,col,day,values[i]),(prevrows,col,day,values[i]),
                    (features,'running_value',prev,D(h['feature'][i])),(mid,'running_value',prev,D(h['feature'][i]))):
                if D(one(x[alias] for x in group[i] if key(x)==ident and x["dt"]==dt))!=expected:
                    return
            if int(D(h['feature'][i]))!=values[i]:
                return
        amounts=[D(x["amt"]) for x in totals[0] if key(x)==ident and x['dt']==prev]
        if not amounts or cents(sum(amounts))!=D(h["feature"][0]):
            return
    return dict(kind="truncated",day=prev,count=len(hits),sources={wide:"matched",profile:"matched",cumulative:"equal"},
                route=[t+"."+field for t in (target,profile,wide,charge)])


def payment_proof(folder,proof,item,linked,read):
    ev=proof["evidence"]
    span=isinstance(ev,dict)
    hits=ev.get("hits") if span else ev
    if (item["field"]=="example_running_total" and item["origin"]==item["first"]+"."+item["field"]
            and isinstance(hits,list) and hits and isinstance(hits[0],dict)
            and {"values","feature","key"} <= hits[0].keys()):
        return truncated(item,read(folder,proof,linked),hits)
    if (not isinstance(hits,list) or not hits or not isinstance(hits[0],dict) or
            not ({"key","daily","summed","coins","feature","target"} if span else
                 {"key","account","pair","now"}) <= hits[0].keys()):
        return
    with localcontext() as ctx:
        ctx.prec=45
        return witness(item,read(folder,proof,linked),hits,span)
