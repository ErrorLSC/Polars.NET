import polars as pl, sys
D=sys.argv[1]+"/"
N=2_000_000
r=pl.int_range(0,N,eager=False)
h=lambda s: (r.hash(s))
df=pl.select(
 sel=(h(1)%100).cast(pl.Int64),
 i0=(h(2)%1_000_000).cast(pl.Int64), i1=(h(3)%1_000_000).cast(pl.Int64),
 n0=(h(4)%10_000).cast(pl.Int32), n1=(h(5)%10_000).cast(pl.Int32),
 d0=(h(6)%1_000_000).cast(pl.Float64)/1e6, d1=(h(7)%1_000_000).cast(pl.Float64)/1e3,
 d2=(h(8)%1_000_000).cast(pl.Float64)/7, d3=(h(9)%1_000_000+1).cast(pl.Float64)/3,
 s0=pl.format("k{}",(h(10)%10_000_000).cast(pl.String).str.zfill(7)),      # 8 bytes, inline
 s1=pl.format("n{}",(h(11)%100_000_000_000).cast(pl.String).str.zfill(11)), # 12 bytes, inline
 s2=pl.format("a longer text no. {}",(h(12)%1_000_000_000_000).cast(pl.String).str.zfill(12)), # 30 bytes
)
print(df.schema, df.select(pl.col("s0","s1","s2").str.len_bytes().mean()), df.head(2))
df.write_ipc(D+"t.arrow",compression="uncompressed",record_batch_size=65536)
li=pl.read_parquet(sys.argv[2]+"/Polars.Benchmarks/Data/tpch-sf1/lineitem.parquet")
print(li.schema, li.height, li.null_count().row(0))
li.select("l_quantity","l_extendedprice","l_discount","l_tax","l_returnflag","l_linestatus","l_shipdate").write_ipc(D+"li.arrow",compression="uncompressed",record_batch_size=65536)
