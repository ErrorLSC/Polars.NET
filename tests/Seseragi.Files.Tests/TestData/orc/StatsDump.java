// ORC Java's reading of a file's raw statistics messages (OrcProto.ColumnStatistics: the footer's and each stripe's),
// as JSON lines: {"name":..,"file":[col..],"stripes":[[col..]..]} or {"name":..,"error":..}. Only the fields set.
// Run: java -cp "<pyspark jars>/*" StatsDump.java FILE...   (orc-core 2.3.0)
import java.util.*;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.orc.*;

public class StatsDump {
  static String q(String s) {
    StringBuilder b = new StringBuilder("\"");
    for (char c : s.toCharArray()) {
      if (c == '"' || c == '\\') b.append('\\').append(c);
      else if (c < 0x20) b.append(String.format("\\u%04x", (int) c));
      else b.append(c);
    }
    return b.append('"').toString();
  }


  static String col(OrcProto.ColumnStatistics c) {
    List<String> f = new ArrayList<>();
    if (c.hasNumberOfValues()) f.add("\"values\":" + Long.toUnsignedString(c.getNumberOfValues()));
    if (c.hasHasNull()) f.add("\"hasNull\":" + c.getHasNull());
    if (c.hasIntStatistics()) {
      var s = c.getIntStatistics();
      if (s.hasMinimum()) f.add("\"intMin\":" + s.getMinimum());
      if (s.hasMaximum()) f.add("\"intMax\":" + s.getMaximum());
    }
    if (c.hasDoubleStatistics()) {
      var s = c.getDoubleStatistics();
      if (s.hasMinimum()) f.add("\"doubleMinBits\":" + Double.doubleToRawLongBits(s.getMinimum()));
      if (s.hasMaximum()) f.add("\"doubleMaxBits\":" + Double.doubleToRawLongBits(s.getMaximum()));
    }
    if (c.hasStringStatistics()) {
      var s = c.getStringStatistics();
      if (s.hasMinimum()) f.add("\"stringMin\":" + hexOf(s.getMinimumBytes().toByteArray()));
      if (s.hasMaximum()) f.add("\"stringMax\":" + hexOf(s.getMaximumBytes().toByteArray()));
      if (s.hasLowerBound()) f.add("\"stringLower\":" + hexOf(s.getLowerBoundBytes().toByteArray()));
      if (s.hasUpperBound()) f.add("\"stringUpper\":" + hexOf(s.getUpperBoundBytes().toByteArray()));
    }
    if (c.hasBucketStatistics()) {
      List<String> counts = new ArrayList<>();
      for (long n : c.getBucketStatistics().getCountList()) counts.add(Long.toUnsignedString(n));
      f.add("\"buckets\":[" + String.join(",", counts) + "]");
    }
    if (c.hasDecimalStatistics()) {
      var s = c.getDecimalStatistics();
      if (s.hasMinimum()) f.add("\"decimalMin\":" + q(s.getMinimum()));
      if (s.hasMaximum()) f.add("\"decimalMax\":" + q(s.getMaximum()));
    }
    if (c.hasDateStatistics()) {
      var s = c.getDateStatistics();
      if (s.hasMinimum()) f.add("\"dateMin\":" + s.getMinimum());
      if (s.hasMaximum()) f.add("\"dateMax\":" + s.getMaximum());
    }
    if (c.hasTimestampStatistics()) {
      var s = c.getTimestampStatistics();
      if (s.hasMinimum()) f.add("\"timestampMin\":" + s.getMinimum());
      if (s.hasMaximum()) f.add("\"timestampMax\":" + s.getMaximum());
      if (s.hasMinimumUtc()) f.add("\"timestampMinUtc\":" + s.getMinimumUtc());
      if (s.hasMaximumUtc()) f.add("\"timestampMaxUtc\":" + s.getMaximumUtc());
      if (s.hasMinimumNanos()) f.add("\"timestampMinNanos\":" + s.getMinimumNanos());
      if (s.hasMaximumNanos()) f.add("\"timestampMaxNanos\":" + s.getMaximumNanos());
    }
    return "{" + String.join(",", f) + "}";
  }

  static String hexOf(byte[] b) {
    StringBuilder s = new StringBuilder("\"");
    for (byte x : b) s.append(String.format("%02x", x & 0xff));
    return s.append('"').toString();
  }

  static String cols(List<OrcProto.ColumnStatistics> cs) {
    List<String> out = new ArrayList<>();
    for (var c : cs) out.add(col(c));
    return "[" + String.join(",", out) + "]";
  }

  public static void main(String[] args) throws Exception {
    Configuration conf = new Configuration();
    for (String a : args) {
      String name = a; // as given (the expected file names them relative to TestData/orc)
      try (Reader r = OrcFile.createReader(new Path(a), OrcFile.readerOptions(conf).filesystem(org.apache.hadoop.fs.FileSystem.getLocal(conf)))) {
        List<String> stripes = new ArrayList<>();
        for (OrcProto.StripeStatistics s : r.getOrcProtoStripeStatistics()) stripes.add(cols(s.getColStatsList()));
        System.out.println("{\"name\":" + q(name) + ",\"file\":" + cols(r.getOrcProtoFileStatistics()) + ",\"stripes\":[" + String.join(",", stripes) + "]}");
      } catch (Throwable e) {
        System.out.println("{\"name\":" + q(name) + ",\"error\":" + q(String.valueOf(e)) + "}");
      }
    }
  }
}
