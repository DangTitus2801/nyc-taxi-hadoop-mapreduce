package vn.ptit.taxi.q2;

import java.io.IOException;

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
 * Q2a — Hiệu quả kinh tế theo khu vực đón khách × khung giờ.
 *
 * Câu hỏi Q2: đón khách ở đâu, lúc nào thì kiếm được nhiều tiền nhất TRÊN MỖI PHÚT chở khách?
 *
 * Map   : mỗi chuyến phát 2 key: (zone, khung giờ) và (zone, ALL)
 *         value = [doanh thu, phút, dặm, doanh thu², tip, tổng khách trả]
 * Combine/Reduce: cộng dồn.
 *
 * Output: puZone \t band \t trips \t Σrevenue \t Σminutes \t Σmiles \t Σrevenue² \t Σtip \t Σtotal
 *   Python tính: doanh thu/chuyến, doanh thu/phút = Σrevenue/Σminutes, doanh thu/dặm, độ lệch chuẩn.
 */
public class Q2aZoneEconomics extends Configured implements Tool {

    public static class ZoneMapper extends Mapper<LongWritable, Text, Text, MetricsWritable> {
        private final CleanTrip t = new CleanTrip();
        private final Text key = new Text();
        private final MetricsWritable val = new MetricsWritable(6);

        @Override
        protected void map(LongWritable k, Text line, Context ctx) throws IOException, InterruptedException {
            if (!t.parse(line.toString())) {
                return;
            }
            val.setSingle(t.revenue, t.durationMin, t.distance, t.revenue * t.revenue, t.tip, t.total);
            key.set(t.puZone + "\t" + t.band);
            ctx.write(key, val);
            key.set(t.puZone + "\tALL");
            ctx.write(key, val);
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        JobUtil.requireArgs(args, 2, "q2a <input clean> <output>");
        Job job = JobUtil.newJob(getConf(), "Q2a-ZoneEconomics", Q2aZoneEconomics.class);
        job.setMapperClass(ZoneMapper.class);
        if (JobUtil.combinerEnabled(job.getConfiguration())) {
            job.setCombinerClass(SumMetricsReducer.class);
        }
        job.setReducerClass(SumMetricsReducer.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(MetricsWritable.class);
        JobUtil.setInput(job, args[0]);
        JobUtil.setOutput(job, args[1]);
        return JobUtil.runAndWait(job);
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Q2aZoneEconomics(), args));
    }
}
