package vn.ptit.taxi.q2;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

import vn.ptit.taxi.common.JobUtil;

/**
 * Q2b — Mức độ TẬP TRUNG doanh thu giữa các khu vực (Pareto, đường Lorenz, hệ số Gini).
 *
 * Input : output của Q2a, chỉ lấy dòng band = ALL (mỗi zone một dòng).
 * Map   : gửi mọi zone về CÙNG một key -> một reducer duy nhất.
 * Reduce: sắp xếp giảm dần theo doanh thu, tính tỷ trọng, tỷ trọng tích lũy, Gini.
 *
 * Vì sao chỉ 1 reducer: dữ liệu vào chỉ ~263 dòng (đã được Q2a thu gọn từ hàng chục triệu chuyến);
 * Gini và xếp hạng cần nhìn thấy TẤT CẢ zone cùng lúc. Đây là mẫu "tổng hợp toàn cục" sau một job thu gọn.
 *
 * Output: ZONE \t rank \t zone \t trips \t revenue \t share% \t cumShare% \t revenuePerMin
 *         SUMMARY \t zones \t gini \t top10pctZonesShare% \t zonesFor80pctRevenue
 */
public class Q2bRevenueConcentration extends Configured implements Tool {

    public static class AllZonesMapper extends Mapper<LongWritable, Text, NullWritable, Text> {
        @Override
        protected void map(LongWritable k, Text line, Context ctx) throws IOException, InterruptedException {
            String[] f = line.toString().split("\t");
            if ("ALL".equals(f[1])) {
                // zone, trips, Σrevenue, Σminutes
                ctx.write(NullWritable.get(), new Text(f[0] + "\t" + f[2] + "\t" + f[3] + "\t" + f[4]));
            }
        }
    }

    public static class ConcentrationReducer extends Reducer<NullWritable, Text, Text, Text> {

        static final class Zone {
            final String id;
            final long trips;
            final double revenue;
            final double minutes;

            Zone(String id, long trips, double revenue, double minutes) {
                this.id = id;
                this.trips = trips;
                this.revenue = revenue;
                this.minutes = minutes;
            }
        }

        @Override
        protected void reduce(NullWritable k, Iterable<Text> values, Context ctx) throws IOException, InterruptedException {
            List<Zone> zones = new ArrayList<>();
            double total = 0;
            for (Text v : values) {
                String[] f = v.toString().split("\t");
                Zone z = new Zone(f[0], Long.parseLong(f[1]), Double.parseDouble(f[2]), Double.parseDouble(f[3]));
                zones.add(z);
                total += z.revenue;
            }
            // Giảm dần theo doanh thu
            Collections.sort(zones, (a, b) -> Double.compare(b.revenue, a.revenue));

            int n = zones.size();
            double cum = 0;
            int zonesFor80 = -1;
            double top10Share = 0;
            int top10Count = Math.max(1, (int) Math.round(n * 0.10));
            for (int i = 0; i < n; i++) {
                Zone z = zones.get(i);
                cum += z.revenue;
                double share = z.revenue / total * 100;
                double cumShare = cum / total * 100;
                if (zonesFor80 < 0 && cumShare >= 80) {
                    zonesFor80 = i + 1;
                }
                if (i < top10Count) {
                    top10Share = cumShare;
                }
                ctx.write(new Text("ZONE"), new Text((i + 1) + "\t" + z.id + "\t" + z.trips + "\t"
                        + r2(z.revenue) + "\t" + r4(share) + "\t" + r4(cumShare) + "\t" + r4(z.revenue / z.minutes)));
            }

            // Gini với x sắp TĂNG dần: G = Σ (2i - n - 1) x_i / (n Σ x),  i = 1..n
            double num = 0;
            for (int i = 0; i < n; i++) {
                double x = zones.get(n - 1 - i).revenue; // duyệt ngược = tăng dần
                num += (2.0 * (i + 1) - n - 1) * x;
            }
            double gini = num / (n * total);
            ctx.write(new Text("SUMMARY"), new Text(n + "\t" + r4(gini) + "\t" + r2(top10Share) + "\t" + zonesFor80));
        }

        static double r2(double v) {
            return Math.round(v * 100) / 100.0;
        }

        static double r4(double v) {
            return Math.round(v * 10000) / 10000.0;
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        JobUtil.requireArgs(args, 2, "q2b <output Q2a> <output>");
        Job job = JobUtil.newJob(getConf(), "Q2b-RevenueConcentration", Q2bRevenueConcentration.class);
        job.setMapperClass(AllZonesMapper.class);
        job.setReducerClass(ConcentrationReducer.class);
        job.setMapOutputKeyClass(NullWritable.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        job.setNumReduceTasks(1);
        JobUtil.setInput(job, args[0]);
        JobUtil.setOutput(job, args[1]);
        return JobUtil.runAndWait(job);
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Q2bRevenueConcentration(), args));
    }
}
