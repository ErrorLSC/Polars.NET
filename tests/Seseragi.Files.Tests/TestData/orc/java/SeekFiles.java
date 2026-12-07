// Seek oracle files: ORC Java (orc-core 2.2.1) writes every type in stripes of several row groups, per codec and
// compression block size, so that the reader's seek decode (row groups from their positions) is checked on Java's
// positions for every type and codec (seek_expected.py writes the rows pyarrow reads as seek.arrow).
// Rows 7300, stride 1000 (8 groups), nulls sparse / in runs / late / everywhere; strings direct and dictionary.
// Run: java -cp "<pyspark jars>/*" SeekFiles.java OUT_DIR
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.sql.Timestamp;
import java.util.*;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.common.type.HiveDecimal;
import org.apache.hadoop.hive.ql.exec.vector.*;
import org.apache.orc.*;

public class SeekFiles {
  static final String SCHEMA = "struct<b:boolean,y:tinyint,h:smallint,i:int,l:bigint,late:bigint,none:int,f:float,d:double,"
      + "s:string,sd:string,vc:varchar(20),ch:char(5),bin:binary,ts:timestamp,tz:timestamp with local time zone,dec:decimal(20,3),"
      + "dt:date,lst:array<int>,m:map<string,bigint>,st:struct<a:int,b:string>,u:uniontype<int,string>>";

  static boolean sparse(int i) { return i % 7 != 3; }
  static boolean runs(int i) { return i / 900 % 3 != 1; }

  static void nul(ColumnVector v, int r) { v.noNulls = false; v.isNull[r] = true; }

  static void write(String path, CompressionKind codec, int buffer) throws Exception {
    Files.deleteIfExists(Paths.get(path));
    TypeDescription schema = TypeDescription.fromString(SCHEMA);
    Configuration conf = new Configuration();
    Random random = new Random(17);
    try (Writer w = OrcFile.createWriter(new Path(path), OrcFile.writerOptions(conf).setSchema(schema).compress(codec)
        .rowIndexStride(1000).bufferSize(buffer).enforceBufferSize().stripeSize(256 * 1024).useUTCTimestamp(true))) {
      VectorizedRowBatch batch = schema.createRowBatch(1024);
      int rows = 7300;
      for (int i = 0; i < rows; i++) {
        int r = batch.size++;
        ColumnVector[] c = batch.cols;
        if (sparse(i)) ((LongColumnVector) c[0]).vector[r] = (i % 3 == 0 || i % 17 == 1) ? 1 : 0; else nul(c[0], r);
        if (runs(i)) ((LongColumnVector) c[1]).vector[r] = i % 4 == 0 ? 5 : i % 200 - 100; else nul(c[1], r);
        ((LongColumnVector) c[2]).vector[r] = i * 37 % 30000;
        if (sparse(i)) ((LongColumnVector) c[3]).vector[r] = i / 3; else nul(c[3], r);
        ((LongColumnVector) c[4]).vector[r] = i % 11 == 0 ? random.nextLong() : (long) (random.nextInt(2000) - 1000) * (i % 5 + 1);
        if (i == rows - 5) nul(c[5], r); else ((LongColumnVector) c[5]).vector[r] = i;
        nul(c[6], r);
        if (sparse(i)) ((DoubleColumnVector) c[7]).vector[r] = i * 0.25f; else nul(c[7], r);
        ((DoubleColumnVector) c[8]).vector[r] = i % 13 == 0 ? Double.NaN : i * 1.5;
        if (runs(i)) ((BytesColumnVector) c[9]).setVal(r, ("s" + (i * 7919L)).getBytes(StandardCharsets.UTF_8)); else nul(c[9], r);
        if (sparse(i)) ((BytesColumnVector) c[10]).setVal(r, ("word-number-" + i % 37).getBytes(StandardCharsets.UTF_8)); else nul(c[10], r);
        ((BytesColumnVector) c[11]).setVal(r, ("v" + i % 500).getBytes(StandardCharsets.UTF_8));
        ((BytesColumnVector) c[12]).setVal(r, ("c" + i % 9).getBytes(StandardCharsets.UTF_8));
        if (sparse(i)) {
          byte[] b = new byte[i % 9];
          for (int k = 0; k < b.length; k++) b[k] = (byte) (i + k);
          ((BytesColumnVector) c[13]).setVal(r, b);
        } else nul(c[13], r);
        if (sparse(i)) {
          Timestamp t = new Timestamp(1_600_000_000_000L + i * 1001L);
          t.setNanos((int) ((i * 1_000_123L) % 1_000_000_000 / 1000 * 1000));
          ((TimestampColumnVector) c[14]).set(r, t);
        } else nul(c[14], r);
        ((TimestampColumnVector) c[15]).set(r, new Timestamp(-86_400_000L + i * 1_001L));
        if (runs(i)) ((DecimalColumnVector) c[16]).set(r, HiveDecimal.create(BigDecimal.valueOf(random.nextLong() % 10_000_000_000_000_000L, i % 3 == 0 ? 0 : 3)));
        else nul(c[16], r);
        if (runs(i)) ((LongColumnVector) c[17]).vector[r] = 18000 + i % 400; else nul(c[17], r);
        // list<int>: every 10th null, every 4th empty
        ListColumnVector lst = (ListColumnVector) c[18];
        int n = i % 4 == 0 ? 0 : i % 6;
        if (i % 10 == 9) nul(lst, r);
        else {
          LongColumnVector items = (LongColumnVector) lst.child;
          lst.offsets[r] = lst.childCount;
          lst.lengths[r] = n;
          items.ensureSize(lst.childCount + n, true);
          for (int k = 0; k < n; k++) {
            int at = lst.childCount + k;
            if ((at + i) % 5 == 0) nul(items, at); else items.vector[at] = at;
          }
          lst.childCount += n;
        }
        MapColumnVector m = (MapColumnVector) c[19];
        if (!runs(i)) nul(m, r);
        else {
          int e = i % 3;
          BytesColumnVector keys = (BytesColumnVector) m.keys;
          LongColumnVector values = (LongColumnVector) m.values;
          m.offsets[r] = m.childCount;
          m.lengths[r] = e;
          keys.ensureSize(m.childCount + e, true);
          values.ensureSize(m.childCount + e, true);
          for (int k = 0; k < e; k++) {
            int at = m.childCount + k;
            keys.setVal(at, ("k" + (at % 4)).getBytes(StandardCharsets.UTF_8));
            if (at % 3 == 0) nul(values, at); else values.vector[at] = at;
          }
          m.childCount += e;
        }
        StructColumnVector st = (StructColumnVector) c[20];
        if (i % 8 == 0) nul(st, r);
        else {
          if (i % 3 == 0) nul(st.fields[0], r); else ((LongColumnVector) st.fields[0]).vector[r] = i;
          ((BytesColumnVector) st.fields[1]).setVal(r, ("p" + i % 50).getBytes(StandardCharsets.UTF_8));
        }
        UnionColumnVector u = (UnionColumnVector) c[21];
        if (i % 9 == 4) nul(u, r);
        else {
          u.tags[r] = i % 3 == 0 ? 1 : 0;
          if (u.tags[r] == 0) ((LongColumnVector) u.fields[0]).vector[r] = i * 3;
          else ((BytesColumnVector) u.fields[1]).setVal(r, ("u" + i % 11).getBytes(StandardCharsets.UTF_8));
        }
        if (batch.size == batch.getMaxSize()) {
          w.addRowBatch(batch);
          batch.reset();
          for (ColumnVector v : batch.cols) reset(v);
        }
      }
      if (batch.size > 0) w.addRowBatch(batch);
    }
  }

  static void reset(ColumnVector v) {
    if (v instanceof ListColumnVector l) { l.childCount = 0; reset(l.child); }
    if (v instanceof MapColumnVector m) { m.childCount = 0; reset(m.keys); reset(m.values); }
    if (v instanceof StructColumnVector s) for (ColumnVector f : s.fields) reset(f);
    if (v instanceof UnionColumnVector u) for (ColumnVector f : u.fields) reset(f);
    v.reset();
  }

  public static void main(String[] args) throws Exception {
    Files.createDirectories(Paths.get(args[0]));
    for (CompressionKind codec : new CompressionKind[] {CompressionKind.NONE, CompressionKind.ZLIB, CompressionKind.SNAPPY,
        CompressionKind.LZ4, CompressionKind.ZSTD, CompressionKind.LZO}) {
      for (int buffer : new int[] {256 * 1024, 4096, 64}) {
        String path = args[0] + "/java_seek_" + codec.name().toLowerCase() + "_" + buffer + ".orc";
        try {
          write(path, codec, buffer);
          try (Reader reader = OrcFile.createReader(new Path(path), OrcFile.readerOptions(new Configuration()))) {
            System.out.println(path + ": " + reader.getNumberOfRows() + " rows, " + reader.getStripes().size() + " stripes");
          }
        } catch (Exception e) {
          System.out.println(path + ": FAILED " + e);
        }
      }
    }
  }
}
