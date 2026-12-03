package vn.ptit.taxi.q1;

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
 * Q1a — Số chuyến theo từng (ngày, giờ). Là bước đầu của chuỗi 3 job Q1.
 *
 * Câu hỏi Q1: nhu cầu taxi có những "chế độ" thời gian nào, ổn định đến đâu, ngày nào bất thường?
 *
 * Map   : (date, hour) -> [1 chuyến, doanh thu, thời gian, quãng đường]
 * Combine/Reduce: cộng dồn (SumMetricsReducer)
 * Output: date \t hour \t trips \t Σrevenue \t ΣdurationMin \t Σdistance
 */
public class Q1aHourlyDemand extends Configured implements Tool {

    public static class HourMapper extends Mapper<LongWritable, Text, Text, MetricsWritable> {
        private final CleanTrip t = new CleanTrip();
        private final Text key = new Text();
        private final MetricsWritable val = new MetricsWritable(3);

        @Override
        protected void map(LongWritable k, Text line, Context ctx) throws IOException, InterruptedException {
            if (!t.parse(line.toString())) {
                return;
            }
            key.set(t.date + "\t" + t.hour);
            ctx.write(key, val.setSingle(t.revenue, t.durationMin, t.distance));
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        JobUtil.requireArgs(args, 2, "q1a <input clean> <output>");
        Job job = JobUtil.newJob(getConf(), "Q1a-HourlyDemand", Q1aHourlyDemand.class);
        job.setMapperClass(HourMapper.class);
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
        System.exit(ToolRunner.run(new Q1aHourlyDemand(), args));
    }
}
