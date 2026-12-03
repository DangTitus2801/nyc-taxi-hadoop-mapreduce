package vn.ptit.taxi.q6;

import java.io.IOException;
import java.net.URI;
import java.util.Set;

import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.MultipleInputs;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

import vn.ptit.taxi.common.JobUtil;

/**
 * Q6c — Thay đổi của từng khu vực giữa hai giai đoạn, bằng REDUCE-SIDE JOIN.
 *
 * Hai nguồn dữ liệu khác nhau được ghép theo mã khu vực:
 *   Nguồn S (StatsMapper): output Q6b, dòng ZONE -> zone : "S \t period \t trips \t revenue \t minutes \t miles \t total"
 *   Nguồn Z (ZoneMapper) : taxi_zone_lookup.csv   -> zone : "Z \t borough \t tên zone"
 * MultipleInputs gán mapper riêng cho từng nguồn; mỗi bản ghi được GẮN NHÃN (S/Z) để reducer biết nó từ đâu.
 * Reducer nhận mọi bản ghi của một zone, ghép thông tin tên/borough với số liệu của giai đoạn gốc và giai đoạn so sánh.
 *
 * Tham số: -Dtaxi.base=2025H1 -Dtaxi.compare=2026H1
 * Output : zone \t borough \t zoneName \t isCbd \t baseTrips \t cmpTrips \t tripChange%
 *          \t baseSpeedMph \t cmpSpeedMph \t baseAvgTotal \t cmpAvgTotal
 */
public class Q6cZoneChangeJoin extends Configured implements Tool {

    public static class StatsMapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Text key = new Text();
        private final Text val = new Text();

        @Override
        protected void map(LongWritable k, Text line, Context ctx) throws IOException, InterruptedException {
            // ZONE, period, zone, trips, Σrevenue, Σminutes, Σmiles, Σtotal, ΣcbdFee, Σfare
            String[] f = line.toString().split("\t");
            if (!"ZONE".equals(f[0])) {
                return;
            }
            key.set(f[2]);
            val.set("S\t" + f[1] + "\t" + f[3] + "\t" + f[4] + "\t" + f[5] + "\t" + f[6] + "\t" + f[7]);
            ctx.write(key, val);
        }
    }

    public static class ZoneMapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Text key = new Text();
        private final Text val = new Text();

        @Override
        protected void map(LongWritable k, Text line, Context ctx) throws IOException, InterruptedException {
            // "LocationID","Borough","Zone","service_zone"
            String s = line.toString().replace("\"", "");
            if (s.startsWith("LocationID")) {
                return;
            }
            String[] f = s.split(",", -1);
            key.set(f[0].trim());
            val.set("Z\t" + f[1].trim() + "\t" + f[2].trim());
            ctx.write(key, val);
        }
    }

    public static class JoinReducer extends Reducer<Text, Text, Text, Text> {
        private Set<Integer> cbd;
        private String base;
        private String compare;

        @Override
        protected void setup(Context ctx) throws IOException {
            cbd = JobUtil.zoneSetFromCache(ctx.getCacheFiles(), Q6bPeriodStats.CBD_SYMLINK, ctx.getConfiguration());
            base = ctx.getConfiguration().get("taxi.base", "2025H1");
            compare = ctx.getConfiguration().get("taxi.compare", "2026H1");
        }

        @Override
        protected void reduce(Text zone, Iterable<Text> values, Context ctx) throws IOException, InterruptedException {
            String borough = "?";
            String name = "?";
            double[] b = null; // trips, revenue, minutes, miles, total
            double[] c = null;
            for (Text v : values) {
                String[] f = v.toString().split("\t");
                if ("Z".equals(f[0])) {
                    borough = f[1];
                    name = f[2];
                } else if (base.equals(f[1])) {
                    b = parseStats(f);
                } else if (compare.equals(f[1])) {
                    c = parseStats(f);
                }
            }
            if (b == null && c == null) {
                return; // zone không có chuyến nào trong hai giai đoạn (ví dụ 264/265)
            }
            double bt = b == null ? 0 : b[0];
            double ct = c == null ? 0 : c[0];
            String change = bt > 0 ? String.valueOf(r2((ct - bt) / bt * 100)) : "NA";
            boolean isCbd = cbd.contains(Integer.parseInt(zone.toString()));
            ctx.write(zone, new Text(borough + "\t" + name + "\t" + (isCbd ? 1 : 0)
                    + "\t" + (long) bt + "\t" + (long) ct + "\t" + change
                    + "\t" + speed(b) + "\t" + speed(c) + "\t" + avgTotal(b) + "\t" + avgTotal(c)));
        }

        static double[] parseStats(String[] f) {
            return new double[] {Double.parseDouble(f[2]), Double.parseDouble(f[3]), Double.parseDouble(f[4]),
                Double.parseDouble(f[5]), Double.parseDouble(f[6])};
        }

        static String speed(double[] s) {
            return s == null || s[2] <= 0 ? "NA" : String.valueOf(r2(s[3] / (s[2] / 60.0)));
        }

        static String avgTotal(double[] s) {
            return s == null || s[0] <= 0 ? "NA" : String.valueOf(r2(s[4] / s[0]));
        }

        static double r2(double v) {
            return Math.round(v * 100) / 100.0;
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        JobUtil.requireArgs(args, 4,
                "q6c <output Q6b> <taxi_zone_lookup.csv> <output> <cbd_zones.txt>  [-Dtaxi.base=2025H1 -Dtaxi.compare=2026H1]");
        Job job = JobUtil.newJob(getConf(), "Q6c-ZoneChange-ReduceSideJoin", Q6cZoneChangeJoin.class);
        MultipleInputs.addInputPath(job, new Path(args[0]), TextInputFormat.class, StatsMapper.class);
        MultipleInputs.addInputPath(job, new Path(args[1]), TextInputFormat.class, ZoneMapper.class);
        job.setReducerClass(JoinReducer.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        job.setNumReduceTasks(1);
        job.addCacheFile(new URI(args[3] + "#" + Q6bPeriodStats.CBD_SYMLINK));
        JobUtil.setOutput(job, args[2]);
        return JobUtil.runAndWait(job);
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Q6cZoneChangeJoin(), args));
    }
}
