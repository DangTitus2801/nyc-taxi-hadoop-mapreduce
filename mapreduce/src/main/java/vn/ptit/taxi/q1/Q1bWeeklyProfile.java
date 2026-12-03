package vn.ptit.taxi.q1;

import java.io.IOException;
import java.time.LocalDate;

import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

import vn.ptit.taxi.common.JobUtil;

/**
 * Q1b — Hồ sơ nhu cầu theo (thứ trong tuần, giờ) và độ ổn định giữa các tuần.
 *
 * Input : output của Q1a (date \t hour \t trips ...)
 * Map   : (dow, hour) -> số chuyến của một giờ cụ thể
 * Reduce: trung bình, độ lệch chuẩn, hệ số biến thiên CV = std/mean, min, max qua các tuần.
 *
 * Không dùng combiner: min/max/std cần toàn bộ giá trị (có thể viết combiner riêng cho Σx, Σx², nhưng
 * mỗi key chỉ có ~78 giá trị nên không đáng). Đây là ví dụ minh họa khi nào combiner KHÔNG cần thiết.
 *
 * Output: dow \t hour \t nDays \t mean \t std \t cv \t min \t max
 *   Giờ không có chuyến nào sẽ không xuất hiện trong Q1a; với taxi NYC trường hợp này gần như không xảy ra.
 */
public class Q1bWeeklyProfile extends Configured implements Tool {

    public static class ProfileMapper extends Mapper<LongWritable, Text, Text, LongWritable> {
        private final Text key = new Text();
        private final LongWritable val = new LongWritable();

        @Override
        protected void map(LongWritable k, Text line, Context ctx) throws IOException, InterruptedException {
            String[] f = line.toString().split("\t");
            int dow = LocalDate.parse(f[0]).getDayOfWeek().getValue();
            key.set(dow + "\t" + f[1]);
            val.set(Long.parseLong(f[2]));
            ctx.write(key, val);
        }
    }

    public static class ProfileReducer extends Reducer<Text, LongWritable, Text, Text> {
        private final Text out = new Text();

        @Override
        protected void reduce(Text key, Iterable<LongWritable> values, Context ctx)
                throws IOException, InterruptedException {
            long n = 0;
            double sum = 0;
            double sumSq = 0;
            long min = Long.MAX_VALUE;
            long max = Long.MIN_VALUE;
            for (LongWritable v : values) {
                long x = v.get();
                n++;
                sum += x;
                sumSq += (double) x * x;
                min = Math.min(min, x);
                max = Math.max(max, x);
            }
            double mean = sum / n;
            double var = n > 1 ? (sumSq - n * mean * mean) / (n - 1) : 0;
            double std = Math.sqrt(Math.max(var, 0));
            out.set(n + "\t" + r2(mean) + "\t" + r2(std) + "\t" + r4(std / mean) + "\t" + min + "\t" + max);
            ctx.write(key, out);
        }
    }

    static double r2(double v) {
        return Math.round(v * 100) / 100.0;
    }

    static double r4(double v) {
        return Math.round(v * 10000) / 10000.0;
    }

    @Override
    public int run(String[] args) throws Exception {
        JobUtil.requireArgs(args, 2, "q1b <output Q1a> <output>");
        Job job = JobUtil.newJob(getConf(), "Q1b-WeeklyProfile", Q1bWeeklyProfile.class);
        job.setMapperClass(ProfileMapper.class);
        job.setReducerClass(ProfileReducer.class);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(LongWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        job.setNumReduceTasks(1); // 7 × 24 = 168 key, một file kết quả cho dễ đọc
        JobUtil.setInput(job, args[0]);
        JobUtil.setOutput(job, args[1]);
        return JobUtil.runAndWait(job);
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Q1bWeeklyProfile(), args));
    }
}
