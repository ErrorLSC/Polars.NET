import polars as pl, time, sys, os
D=sys.argv[1]+"/"
print(pl.thread_pool_size())
from decimal import Decimal as M
from datetime import date
li=pl.read_ipc(D+"li.arrow"); t=pl.read_ipc(D+"t.arrow")
c=pl.col
q1=li.lazy().filter(c("l_shipdate")<=date(1998,9,2)).with_columns(dp=c("l_extendedprice")*(1-c("l_discount"))).group_by("l_returnflag","l_linestatus").agg(c("l_quantity").sum(),c("l_extendedprice").sum(),c("dp").sum(),ch=(c("dp")*(1+c("l_tax"))).sum(),aq=c("l_quantity").cast(pl.Float64).mean(),ap=c("l_extendedprice").cast(pl.Float64).mean(),ad=c("l_discount").cast(pl.Float64).mean(),n=pl.len()).sort("l_returnflag","l_linestatus")
q6=li.lazy().filter(c("l_shipdate")>=date(1994,1,1),c("l_shipdate")<date(1995,1,1),c("l_discount")>=M("0.05"),c("l_discount")<=M("0.07"),c("l_quantity")<24).select((c("l_extendedprice")*c("l_discount")).sum())
g=lambda k:t.lazy().group_by(k).agg(pl.len(),c("i0").sum().alias("s"),c("d1").mean(),c("d2").max())
picks=[x for k in("sel","n0","i0") for x in (
 (f"first by {k}: i1, d1",t.lazy().group_by(k).agg(c("i1").first(),c("d1").first())),(f"last by {k}: i1, d1",t.lazy().group_by(k).agg(c("i1").last(),c("d1").last())),
 (f"first and last by {k}: s2",t.lazy().group_by(k).agg(f=c("s2").first(),g=c("s2").last())),(f"last by {k}: not null d1",t.lazy().group_by(k).agg(c("d1").last(ignore_nulls=True))),
 (f"min and max by {k}: s2",t.lazy().group_by(k).agg(f=c("s2").min(),g=c("s2").max())))]+[(f"min and max of all: {s}",t.lazy().select(f=c(s).min(),g=c(s).max())) for s in("s2","s0")]+[
 ("first and last of all: i1, s2",t.lazy().select(f=c("i1").first(),g=c("s2").last()))]
for n,q in [("Q1",q1),("Q6",q6)]+[(f"rows {m+1}% {w}",t.lazy().filter(c("sel")<=m).select(cs)) for m in (98,49,9,0) for w,cs in (("12 columns",pl.all()),("9 numbers",pl.exclude("s0","s1","s2")),("s0",c("s0")),("s2",c("s2")))]+[("group "+k,g(k)) for k in("sel","n0","i0","s0")]+picks:
  if len(sys.argv)>2 and sys.argv[2] not in n: continue
  for e in("in-memory","streaming"):
    ts=[];s=time.time()
    while time.time()-s<1.5 or len(ts)<5:
        a=time.perf_counter(); q.collect(engine=e); ts.append(time.perf_counter()-a)
    ts=sorted(ts[len(ts)//3:]); print(f"{n:20} {e:10} {ts[len(ts)//2]*1e3:8.2f} ms")
