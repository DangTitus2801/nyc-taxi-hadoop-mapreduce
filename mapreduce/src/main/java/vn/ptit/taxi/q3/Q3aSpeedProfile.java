package vn.ptit.taxi.q3;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

import vn.ptit.taxi.common.CleanTrip;
import vn.ptit.taxi.common.HistogramSumCombiner;
import vn.ptit.taxi.common.HistogramWritable;
import vn.ptit.taxi.common.JobUtil;
import vn.ptit.taxi.common.PercentileReducer;

/**
 * Q3a — Phân phối TỐC ĐỘ theo (loại ngày, borough đón khách, giờ).
 *
 * Câu hỏi Q3: giao thông chậm nhất khi nào, ở đâu, chậm hơn lúc thông thoáng bao nhiêu?
 *
 * Map   : IN-MAPPER COMBINING — giữ HashMap<key, long[81]> đếm số chuyến theo bin tốc độ 1 mph (0..80),
 *         chỉ phát ra ở cleanup(). Số cặp key-value phát ra giảm từ hàng triệu xuống vài trăm mỗi mapper.
 *         Mỗi chuyến tính cho borough của nó và cho "ALL".
 * Reduce: cộng histogram, tính p10/p25/p50/p75/p90 (PercentileReducer).
 *
 * Output: dayType \t borough \t hour \t n \t meanApprox \t p10 \t p25 \t p50 \t p75 \t p90  (mph)
 *   Python tính chỉ số tắc nghẽn = p50 lúc 3–5h sáng / p50 ở giờ h.
 */
public class Q3aSpeedProfile extends Configured implements Tool {

    static final int BINS = 81;       // 0..80 mph, mỗi bin 1 mph
    static final double WIDTH = 1.0;

    public static class SpeedMapper extends Mapper<LongWritable, Text, Text, HistogramWritable> {
        private final CleanTrip t = new CleanTrip();
        private final Map<String, long[]> hist = new HashMap<>();

        @Override
        protected void map(LongWritable k, Text line, Context ctx) {
            if (!t.parse(line.toString())) {
                return;
            }
            int bin = Math.min((int) (t.speedMph / WIDTH), BINS - 1);
            count(t.dayType + "\t" + t.puBorough + "\t" + t.hour, bin);
            count(t.dayType + "\tALL\t" + t.hour, bin);
        }

        private void count(String key, int bin) {
            long[] h = hist.get(key);
            if (h == null) {
                h = new long[BINS];
                hist.put(key, h);
            }
            h[bin]++;
        }

        @Override
        protected void cleanup(Context ctx) throws IOException, InterruptedException {
            Text key = new Text();
            for (Map.Entry<String, long[]> e : hist.entrySet()) {
                key.set(e.getKey());
                ctx.write(key, HistogramWritable.of(e.getValue()));
            }
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        JobUtil.requireArgs(args, 2, "q3a <input clean> <output>");
        Job job = JobUtil.newJob(getConf(), "Q3a-SpeedProfile", Q3aSpeedProfile.class);
        job.getConfiguration().setDouble(PercentileReducer.WIDTH, WIDTH);
        job.setMapperClass(SpeedMapper.class);
        if (JobUtil.combinerEnabled(job.getConfiguration())) {
            job.setCombinerClass(HistogramSumCombiner.class);
        }
        job.setReducerClass(PercentileReducer.class);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(HistogramWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        JobUtil.setInput(job, args[0]);
        JobUtil.setOutput(job, args[1]);
        return JobUtil.runAndWait(job);
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Q3aSpeedProfile(), args));
    }
}
