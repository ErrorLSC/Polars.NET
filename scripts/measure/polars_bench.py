import polars as pl, time, sys, os
D=sys.argv[1]+"/"
print(pl.thread_pool_size())
if len(sys.argv)>2 and sys.argv[2]=="group":
 # ROWS rows of (k, v) in the order of k, GROUP rows a key (a list), held in memory and flagged sorted: grouped by k (a count, a sum, the greatest of each),
 # the groups counted and added up, the median of five after one that is dropped; what `GROUP=.. run.sh time grp i64` times.
 import resource
 n=int(os.environ.get("ROWS","20000000"))
 for each in map(int,os.environ.get("GROUP","1,4,1000").split(",")):
  f=pl.DataFrame({"k":pl.int_range(0,n,eager=True)//each,"v":pl.int_range(0,n,eager=True)*7919%10007}); base=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
  q=f.lazy().set_sorted("k").group_by("k").agg(pl.len().alias("n"),pl.col("v").sum().alias("s"),pl.col("v").max().alias("m")).select(pl.len(),pl.col("n").sum(),pl.col("s").sum(),pl.col("m").sum())
  print("sorted-group-by nodes:",q.show_graph(engine="streaming",plan_stage="physical",raw_output=True).count("sorted-group-by"))
  for e in("streaming","in-memory"):
   ts=[]
   for _ in range(6): a=time.perf_counter(); r=q.collect(engine=e); ts.append(time.perf_counter()-a)
   print(f"group: {n} rows, {each} a key, held {e:10} {sorted(ts[1:])[2]:7.3f} s  peak rss over the input {(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss-base)/1024:8.1f} MB  {r.row(0)}")
 sys.exit()
if len(sys.argv)>2 and sys.argv[2]=="join":
 # What `run.sh time mjs fk|rev` times: two tables of (key, value) held in memory in the order of the key, joined by it (a count and a sum of each side),
 # flagged sorted (a merge-join in the streaming engine) and not (hashed), the median of five after one that is dropped. SHAPE: fk (ROWS left rows, two a
 # key, half as many right ones), rev (the sides the other way round), str (fk, the key a string of 11 digits: `mjs str`) or hot (keys of KEYROWS rows,
 # 3000 unless said, on both sides: `mjs hot`, ROWS=60000 or 600000) or wide (fk with two columns more of each side read, a number added up and a string
 # of 27 bytes whose greatest is taken: `WIDE=1 mjs fk`, ROWS=4000000).
 n=int(os.environ.get("ROWS","20000000")); shape=os.environ.get("SHAPE","fk"); rev=shape=="rev"; each=int(os.environ.get("KEYROWS","3000"))
 many=pl.DataFrame({"k":pl.int_range(0,n,eager=True)//2,"a":pl.int_range(0,n,eager=True)*7919%10007}); one=pl.DataFrame({"k":pl.int_range(0,n//2,eager=True),"a":pl.int_range(0,n//2,eager=True)*7919%10007})
 if shape=="hot": many=one=pl.DataFrame({"k":pl.int_range(0,n,eager=True)//each,"a":pl.int_range(0,n,eager=True)*7919%10007})
 if shape=="str": many,one=(t.with_columns(pl.col("k").cast(pl.String).str.zfill(11)) for t in (many,one))
 if shape=="wide": many,one=(t.with_row_index("r").with_columns((pl.col("r")%1013).cast(pl.Int64).alias("a2"),(pl.lit("payload of the row ")+(pl.col("r").cast(pl.Int64)*31%100003).cast(pl.String).str.zfill(8)).alias("as")).drop("r") for t in (many,one))
 l,r=(one,many) if rev else (many,one)
 more=[pl.col("a2").sum(),pl.col("b2").sum(),pl.col("as").max(),pl.col("bs").max()] if shape=="wide" else []
 for flagged in(True,False):
  x=l.lazy().set_sorted("k") if flagged else l.lazy(); y=r.lazy().rename({"k":"rk","a":"b","a2":"b2","as":"bs"},strict=False); y=y.set_sorted("rk") if flagged else y
  q=x.join(y,left_on="k",right_on="rk").select(pl.len(),pl.col("a").sum(),pl.col("b").sum(),*more)
  nodes=q.show_graph(engine="streaming",plan_stage="physical",raw_output=True).count("merge-join")
  for e in("streaming","in-memory"):
   ts=[]
   for _ in range(6): a=time.perf_counter(); res=q.collect(engine=e); ts.append(time.perf_counter()-a)
   print(f"join {shape}: {l.height} left rows, {'flagged sorted' if flagged else 'not flagged':14} {e:10} {sorted(ts[1:])[2]*1000:8.2f} ms  merge-join nodes: {nodes}  {res.row(0)}")
 sys.exit()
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
# Polars has no grouping by several sets: the groupings one behind another.
al=[pl.len(),c("i0").sum().alias("s"),c("d1").mean(),c("d2").max()]
picks+=[(n+": len, sum, mean, max",pl.concat([t.lazy().group_by(s).agg(al) if s else t.lazy().select(al) for s in ss],how="diagonal")) for n,ss in(("rollup n0, sel",(["n0","sel"],["n0"],[])),("rollup sel, n0",(["sel","n0"],["sel"],[])),("rollup s0, sel",(["s0","sel"],["s0"],[])),
 ("cube sel, n0",(["sel","n0"],["sel"],["n0"],[])),("sets n0 and sel",(["n0"],["sel"])),("sets i0 and s0",(["i0"],["s0"])))]
o=lambda k:dict(partition_by=k,order_by="i0")
s1=c("i1").sum(); row=pl.int_range(pl.len(),dtype=pl.UInt32); w3=[s1,c("d1").mean(),c("d2").max()]
windows=[("window: "+k,t.lazy().select(*q)) for k,q in [("sum of all",[s1.over(pl.lit(1))])]+[(f"sum over {k}",[s1.over(k)]) for k in("sel","n0","i0","s0")]+[("sum over n0, sel",[s1.over("n0","sel")])]+
 [(f"sum, mean, max over {k}",[x.over(k) for x in w3]) for k in("n0","i0")]+[(f"row number over {k}",[row.over(k)]) for k in("n0","i0")]+[(f"running sum over {k} by i0",[c("i1").cum_sum().over(**o(k))]) for k in("n0","s0")]+
 [("running sum by i0",[c("i1").cum_sum().over(**o(pl.lit(1)))]),("running sum over n0 by d1",[c("i1").cum_sum().over("n0",order_by="d1")]),("rank over n0 by i0",[c("i0").rank("min").over("n0")]),("lag over n0 by i0",[c("i1").shift(1).over(**o("n0"))]),
  ("lag over n0 by i0: s2",[c("s2").shift(1).over(**o("n0"))]),("running max over n0 by i0",[c("d1").cum_max().over(**o("n0"))]),
  ("sum, rank, lag over n0 by i0",[c("i1").cum_sum().over(**o("n0")),c("i0").rank("min").over("n0"),c("i1").shift(1).over(**o("n0")).alias("l")])]]
R=lambda e,f,w,k,**x:getattr(c(e),"rolling_"+f)(w,min_samples=1,**x).over(**o(k))
of=dict(sum="i1",mean="d1",max="d1")
windows+=[("window: frame, "+k,t.lazy().select(*q)) for k,q in [x for f,e in of.items() for x in ((f"{f} of 4 rows over n0 by i0",[R(e,f,4,"n0")]),(f"{f} of 100 rows over sel by i0",[R(e,f,100,"sel")]),(f"{f} of 10001 rows over sel by i0",[R(e,f,10001,"sel",center=True)]),
  (f"{f} of values over n0 by i0",[getattr(c(e),f"rolling_{f}_by")("i0","10001i").over("n0")]))]+
 [("sum of 4 rows by i0",[R("i1","sum",4,pl.lit(1))]),("sum, mean, max of 4 rows over n0 by i0",[R(e,f,4,"n0").alias(f) for f,e in of.items()])]]
few=t.select("i0","i1",x=c("n0").cast(pl.Int64)*7919%10007).select("i0","i1",wide=c("x").replace_strict({v:(v*0x1E3779B97F4A7C15+2**63)%2**64-2**63 for v in range(10007)},return_dtype=pl.Int64),long=pl.format("a longer text, one of few: {}, and its end",c("x").cast(pl.String).str.zfill(5)))
T=t.lazy()
sorts=[("sort by i0, 12 columns",T.sort("i0",maintain_order=True))]+[(f"sort by {k}, first {m}, 12 columns",T.sort(k,maintain_order=True).head(m)) for k,m in(("i0",10),("i0",10000),("s2",10))]+[
 (f"sort by {k}, i0",T.select(k,"i0").sort(k,"i0",maintain_order=True)) for k in("s2","s0","d1")]+[(f"sort by few {k}, i0",few.lazy().select(k,"i0").sort(k,"i0",maintain_order=True)) for k in("long","wide")]+[
 (f"window: running sum over few {k} by i0",few.lazy().select(c("i1").cum_sum().over(k,order_by="i0"))) for k in("long","wide")]+[
 (f"first {m} over {k} by i1, {w}",T.select(*x,r=c("i1").rank("min").over(k)).filter(c("r")<=m)) for k,m in(("sel",3),("n0",3),("n0",50),("i0",1)) for w,x in(("12 columns",[pl.all()]),("2 columns",[c(k),c("i1")]))]
up=lambda k:(f"fn: upper {k}",T.select(c(k).str.to_uppercase())); cat=lambda *k:pl.concat_str(*k,ignore_nulls=True)
sorts+=[(f"std by {k}: d1",T.group_by(k).agg(c("d1").std())) for k in("sel","n0","i0")]+[("std by n0: d1, n1, mean",T.group_by("n0").agg(c("d1").std(),c("n1").cast(pl.Float64).std(),m=c("d1").mean())),("std of all: d1",T.select(c("d1").std()))]+[
 (f"window: std over {k}",T.select(c("d1").std().over(k))) for k in("n0","i0")]+[up("s0"),up("s2"),("fn: concat store, s0",T.select(cat(pl.lit("store"),"s0"))),("fn: concat store, s2",T.select(cat(pl.lit("store"),"s2"))),("fn: concat s0, s1",T.select(cat("s0","s1"))),("fn: concat s2, store",T.select(cat("s2",pl.lit("store")))),("fn: concat s2, s2",T.select(cat("s2","s2"))),
 ("fn: concat s0 - s1",T.select(pl.concat_str("s0","s1",separator="-",ignore_nulls=True))),("fn: concat s2 - s0 - s1",T.select(pl.concat_str("s2","s0","s1",separator="-",ignore_nulls=True))),
 ("fn: concat store, half of s2",T.select(cat(pl.lit("store"),pl.when(c("sel")<50).then(c("s2"))))),
 ("fn: round d1 to 2",T.select(c("d1").round(2,mode="half_away_from_zero"))),("fn: round l_extendedprice to 0",li.lazy().select(c("l_extendedprice").round(0,mode="half_away_from_zero")))]
# A table in the order its file declares (run.sh time ord writes it): Polars is not told of the order, and sorts.
if os.path.exists(D+"lineitem-sorted.parquet"):
 LF=pl.scan_parquet(D+"lineitem-sorted.parquet"); LM=pl.read_parquet(D+"lineitem-sorted.parquet").lazy()
 four=["l_orderkey","l_partkey","l_extendedprice","l_shipdate"]; two=["l_partkey","l_extendedprice"]
 for w,x in(("file",LF),("memory",LM)):
  sorts+=[(f"ord {w}: sort by l_orderkey, 4 columns",x.sort("l_orderkey",maintain_order=True).select(four)),(f"ord {w}: sort by l_orderkey, 2 other columns",x.sort("l_orderkey",maintain_order=True).select(two)),
   (f"ord {w}: sort by l_orderkey, first 10 of 4 columns",x.sort("l_orderkey",maintain_order=True).select(four).head(10)),
   (f"ord {w}: sorted l_orderkey, 4 columns",x.set_sorted("l_orderkey").sort("l_orderkey",maintain_order=True).select(four))]
 sorts+=[("ord file: rows, 4 columns",LF.select(four)),("ord file: rows, 2 other columns",LF.select(two))]
# lineitem joined with orders by the order key, both in that order (run.sh time mj writes the files). Polars merges frames whose key is
# flagged sorted, on the streaming engine; what it does of files is its own (the plan's nodes are printed once).
if os.path.exists(D+"orders-sorted.parquet") and os.path.exists(D+"lineitem-sorted.parquet"):
 mj=lambda l,o:l.join(o,left_on="l_orderkey",right_on="o_orderkey").select(pl.len(),c("l_partkey").sum(),c("o_custkey").sum())
 lf,of=(pl.scan_parquet(D+f+"-sorted.parquet").select(k) for f,k in(("lineitem",["l_orderkey","l_partkey"]),("orders",["o_orderkey","o_custkey"])))
 lm,om=lf.collect(),of.collect(); plain=lambda f,k:f.select(c(k)+0,pl.exclude(k)).lazy()
 joins=[("mj file",mj(lf,of)),("mj memory: flagged sorted",mj(lm.lazy().set_sorted("l_orderkey"),om.lazy().set_sorted("o_orderkey"))),("mj memory: not flagged",mj(plain(lm,"l_orderkey"),plain(om,"o_orderkey")))]
 if len(sys.argv)>2 and sys.argv[2].startswith("mj"):
  for n,q in joins: print(f"{n:52} merge-join nodes: {q.show_graph(engine='streaming',plan_stage='physical',raw_output=True).count('merge-join')}")
 sorts+=joins
for n,q in sorts+[("Q1",q1),("Q6",q6)]+[(f"rows {m+1}% {w}",t.lazy().filter(c("sel")<=m).select(cs)) for m in (98,49,9,0) for w,cs in (("12 columns",pl.all()),("9 numbers",pl.exclude("s0","s1","s2")),("s0",c("s0")),("s2",c("s2")))]+[("group "+k,g(k)) for k in("sel","n0","i0","s0")]+picks+windows:
  if len(sys.argv)>2 and sys.argv[2] not in n: continue
  for e in("in-memory","streaming"):
    ts=[];s=time.time()
    while time.time()-s<1.5 or len(ts)<5:
        a=time.perf_counter(); q.collect(engine=e); ts.append(time.perf_counter()-a)
    ts=sorted(ts[len(ts)//3:]); print(f"{n:52} {e:10} {ts[len(ts)//2]*1e3:8.2f} ms")
