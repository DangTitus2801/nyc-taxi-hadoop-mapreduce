package vn.ptit.taxi.q5;

import java.io.IOException;

import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.reduce.LongSumReducer;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

import vn.ptit.taxi.common.CleanTrip;
import vn.ptit.taxi.common.JobUtil;

/**
 * Q5a — Ma trận đi–đến (Origin–Destination) giữa các khu vực, theo khung giờ.
 *
 * Câu hỏi Q5: những cặp OD nào chiếm ưu thế, luồng có cân bằng hai chiều không?
 *
 * Map   : (puZone, doZone, band) -> 1 và (puZone, doZone, ALL) -> 1
 * Combine/Reduce: LongSumReducer. Combiner rất hiệu quả ở đây vì số cặp OD lặp lại nhiều trong mỗi split
 *                 (thí nghiệm E3 đo số byte shuffle khi bật/tắt combiner trên job này).
 *
 * Output: puZone \t doZone \t band \t trips
 */
public class Q5aOdMatrix extends Configured implements Tool {

    public static class OdMapper extends Mapper<LongWritable, Text, Text, LongWritable> {
        private static final LongWritable ONE = new LongWritable(1);
        private final CleanTrip t = new CleanTrip();
        private final Text key = new Text();

        @Override
        protected void map(LongWritable k, Text line, Context ctx) throws IOException, InterruptedException {
            if (!t.parse(line.toString())) {
                return;
            }
            String od = t.puZone + "\t" + t.doZone + "\t";
            key.set(od + t.band);
            ctx.write(key, ONE);
            key.set(od + "ALL");
            ctx.write(key, ONE);
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        JobUtil.requireArgs(args, 2, "q5a <input clean> <output>");
        Job job = JobUtil.newJob(getConf(), "Q5a-OdMatrix", Q5aOdMatrix.class);
        job.setMapperClass(OdMapper.class);
        if (JobUtil.combinerEnabled(job.getConfiguration())) {
            job.setCombinerClass(LongSumReducer.class);
        }
        job.setReducerClass(LongSumReducer.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(LongWritable.class);
        JobUtil.setInput(job, args[0]);
        JobUtil.setOutput(job, args[1]);
        return JobUtil.runAndWait(job);
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Q5aOdMatrix(), args));
    }
}
