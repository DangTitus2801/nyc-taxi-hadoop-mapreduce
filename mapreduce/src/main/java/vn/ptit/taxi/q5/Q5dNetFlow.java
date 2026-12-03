package vn.ptit.taxi.q5;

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
 * Q5d — LUỒNG RÒNG của từng khu vực theo khung giờ: khu nào "phát" khách, khu nào "hút" khách.
 *
 * Map   : mỗi chuyến phát 2 bản ghi: (zone đón, ...) -> [1 lượt đón, 0] và (zone trả, ...) -> [0, 1 lượt trả].
 * Combine/Reduce: cộng dồn.
 *
 * Output: dayType \t band \t zone \t events \t pickups \t dropoffs
 *   Python tính net = dropoffs - pickups. Buổi sáng ngày thường: khu dân cư net < 0 (phát), khu văn phòng net > 0 (hút).
 */
public class Q5dNetFlow extends Configured implements Tool {

    public static class FlowMapper extends Mapper<LongWritable, Text, Text, MetricsWritable> {
        private final CleanTrip t = new CleanTrip();
        private final Text key = new Text();
        private final MetricsWritable pickup = new MetricsWritable(2).setSingle(1, 0);
        private final MetricsWritable dropoff = new MetricsWritable(2).setSingle(0, 1);

        @Override
        protected void map(LongWritable k, Text line, Context ctx) throws IOException, InterruptedException {
            if (!t.parse(line.toString())) {
                return;
            }
            String prefix = t.dayType + "\t" + t.band + "\t";
            key.set(prefix + t.puZone);
            ctx.write(key, pickup);
            key.set(prefix + t.doZone);
            ctx.write(key, dropoff);
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        JobUtil.requireArgs(args, 2, "q5d <input clean> <output>");
        Job job = JobUtil.newJob(getConf(), "Q5d-NetFlow", Q5dNetFlow.class);
        job.setMapperClass(FlowMapper.class);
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
        System.exit(ToolRunner.run(new Q5dNetFlow(), args));
    }
}
