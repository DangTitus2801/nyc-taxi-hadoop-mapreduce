package vn.ptit.taxi.q6;

import java.io.IOException;
import java.net.URI;
import java.util.Set;

import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

import vn.ptit.taxi.common.CleanTrip;
import vn.ptit.taxi.common.JobUtil;
import vn.ptit.taxi.common.MetricsWritable;
import vn.ptit.taxi.common.SumMetricsReducer;

/**
 * Q6b — Thống kê theo GIAI ĐOẠN cho nhóm chuyến liên quan CBD và ngoài CBD, theo tháng và theo từng zone.
 *
 * Một chuyến "liên quan CBD" nếu đón HOẶC trả trong danh sách CBD (do Q6a suy ra, gửi qua Distributed Cache).
 * Dùng danh sách zone thay vì cột phí để định nghĩa giống nhau cho cả 2024 (chưa có phí) và 2025–2026.
 *
 * Map phát 3 loại key (tổng hợp đa chiều):
 *   GROUP \t period \t CBD|NON_CBD      -> so sánh difference-in-differences giữa các nửa năm
 *   MONTH \t yearMonth \t CBD|NON_CBD   -> chuỗi thời gian theo tháng (thấy rõ bước nhảy 01/2025)
 *   ZONE  \t period \t puZone           -> đầu vào cho Q6c (so sánh từng zone giữa hai giai đoạn)
 * value = [doanh thu, phút, dặm, tổng khách trả, phí CBD, tiền cước]
 *
 * Output: type \t a \t b \t trips \t Σrevenue \t Σminutes \t Σmiles \t Σtotal \t ΣcbdFee \t Σfare
 *   Tốc độ trung bình nhóm = Σmiles / (Σminutes/60)  (tốc độ trung bình theo không gian).
 */
public class Q6bPeriodStats extends Configured implements Tool {

    static final String CBD_SYMLINK = "cbd_zones.txt";

    public static class PeriodMapper extends Mapper<LongWritable, Text, Text, MetricsWritable> {
        private final CleanTrip t = new CleanTrip();
        private final Text key = new Text();
        private final MetricsWritable val = new MetricsWritable(6);
        private Set<Integer> cbd;

        @Override
        protected void setup(Context ctx) throws IOException {
            cbd = JobUtil.zoneSetFromCache(ctx.getCacheFiles(), CBD_SYMLINK, ctx.getConfiguration());
        }

        @Override
        protected void map(LongWritable k, Text line, Context ctx) throws IOException, InterruptedException {
            if (!t.parse(line.toString())) {
                return;
            }
            String group = cbd.contains(t.puZone) || cbd.contains(t.doZone) ? "CBD" : "NON_CBD";
            val.setSingle(t.revenue, t.durationMin, t.distance, t.total, Math.max(t.cbdFee, 0), t.fare);
            key.set("GROUP\t" + t.period + "\t" + group);
            ctx.write(key, val);
            key.set("MONTH\t" + t.yearMonth + "\t" + group);
            ctx.write(key, val);
            key.set("ZONE\t" + t.period + "\t" + t.puZone);
            ctx.write(key, val);
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        JobUtil.requireArgs(args, 3, "q6b <input clean> <output> <cbd_zones.txt trên HDFS>");
        Job job = JobUtil.newJob(getConf(), "Q6b-PeriodStats", Q6bPeriodStats.class);
        job.setMapperClass(PeriodMapper.class);
        if (JobUtil.combinerEnabled(job.getConfiguration())) {
            job.setCombinerClass(SumMetricsReducer.class);
        }
        job.setReducerClass(SumMetricsReducer.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(MetricsWritable.class);
        job.addCacheFile(new URI(args[2] + "#" + CBD_SYMLINK));
        JobUtil.setInput(job, args[0]);
        JobUtil.setOutput(job, args[1]);
        return JobUtil.runAndWait(job);
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Q6bPeriodStats(), args));
    }
}
