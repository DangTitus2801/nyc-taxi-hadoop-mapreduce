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

import vn.ptit.taxi.common.Categories;
import vn.ptit.taxi.common.CleanTrip;
import vn.ptit.taxi.common.HistogramSumCombiner;
import vn.ptit.taxi.common.HistogramWritable;
import vn.ptit.taxi.common.JobUtil;
import vn.ptit.taxi.common.PercentileReducer;

/**
 * Q3b — ĐỘ TIN CẬY thời gian di chuyển giữa các borough.
 *
 * Với cùng cặp borough đi–đến và cùng nhóm quãng đường, nếu thời gian p90 gấp nhiều lần p50 thì
 * hành khách phải dự trù nhiều thời gian đệm (thời gian khó đoán). Chỉ số: p90 / p50.
 *
 * Map   : in-mapper combining histogram thời gian chuyến (bin 1 phút, 0..180) theo
 *         (loại ngày, khung giờ, borough đón, borough trả, nhóm quãng đường).
 * Reduce: PercentileReducer.
 *
 * Output: dayType \t band \t puBorough \t doBorough \t distBucket \t n \t mean \t p10 \t p25 \t p50 \t p75 \t p90 (phút)
 */
public class Q3bTravelTimeReliability extends Configured implements Tool {

    static final int BINS = 181;      // 0..180 phút
    static final double WIDTH = 1.0;

    public static class DurationMapper extends Mapper<LongWritable, Text, Text, HistogramWritable> {
        private final CleanTrip t = new CleanTrip();
        private final Map<String, long[]> hist = new HashMap<>();

        @Override
        protected void map(LongWritable k, Text line, Context ctx) {
            if (!t.parse(line.toString())) {
                return;
            }
            String key = t.dayType + "\t" + t.band + "\t" + t.puBorough + "\t" + t.doBorough + "\t"
                    + Categories.distanceBucket(t.distance);
            long[] h = hist.get(key);
            if (h == null) {
                h = new long[BINS];
                hist.put(key, h);
            }
            h[Math.min((int) (t.durationMin / WIDTH), BINS - 1)]++;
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
        JobUtil.requireArgs(args, 2, "q3b <input clean> <output>");
        Job job = JobUtil.newJob(getConf(), "Q3b-TravelTimeReliability", Q3bTravelTimeReliability.class);
        job.getConfiguration().setDouble(PercentileReducer.WIDTH, WIDTH);
        job.setMapperClass(DurationMapper.class);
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
        System.exit(ToolRunner.run(new Q3bTravelTimeReliability(), args));
    }
}
