package vn.ptit.taxi.q1;

import java.io.IOException;
import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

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
 * Q1c — Phát hiện NGÀY BẤT THƯỜNG.
 *
 * Ý tưởng: so số chuyến của một ngày với "mức nền" là TRUNG VỊ của cùng thứ trong tuần ở các tuần lân cận
 * (±4 tuần, không tính chính ngày đó). Dùng thứ trong tuần để loại ảnh hưởng chu kỳ tuần, dùng cửa sổ lân cận
 * để loại ảnh hưởng mùa vụ, dùng trung vị để mức nền không bị chính các ngày bất thường kéo lệch.
 *
 * Input : output của Q1a (date \t hour \t trips ...)
 * Map   : IN-MAPPER COMBINING — cộng số chuyến theo ngày trong HashMap (một ngày có 24 dòng giờ),
 *         cleanup() phát (dow, "date \t số chuyến một phần").
 * Reduce: với mỗi thứ trong tuần, gộp các phần theo ngày, sắp theo ngày, tính mức nền và độ lệch.
 *
 * Output: date \t dow \t trips \t baseline \t deviationPct
 *   deviationPct = (trips - baseline) / baseline × 100. Python lọc |deviation| lớn và đối chiếu lịch lễ.
 */
public class Q1cDailyAnomaly extends Configured implements Tool {

    static final int WINDOW_WEEKS = 4;

    public static class DailyMapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Map<String, Long> perDate = new HashMap<>();

        @Override
        protected void map(LongWritable k, Text line, Context ctx) {
            String[] f = line.toString().split("\t");
            perDate.merge(f[0], Long.parseLong(f[2]), Long::sum);
        }

        @Override
        protected void cleanup(Context ctx) throws IOException, InterruptedException {
            Text key = new Text();
            Text val = new Text();
            for (Map.Entry<String, Long> e : perDate.entrySet()) {
                int dow = LocalDate.parse(e.getKey()).getDayOfWeek().getValue();
                key.set(String.valueOf(dow));
                val.set(e.getKey() + "\t" + e.getValue());
                ctx.write(key, val);
            }
        }
    }

    public static class AnomalyReducer extends Reducer<Text, Text, Text, Text> {
        private final Text outKey = new Text();
        private final Text outVal = new Text();

        @Override
        protected void reduce(Text dow, Iterable<Text> values, Context ctx) throws IOException, InterruptedException {
            // Gộp các phần của cùng một ngày (một ngày có thể nằm ở nhiều mapper)
            TreeMap<LocalDate, Long> daily = new TreeMap<>();
            for (Text v : values) {
                String[] f = v.toString().split("\t");
                daily.merge(LocalDate.parse(f[0]), Long.parseLong(f[1]), Long::sum);
            }
            List<LocalDate> dates = new ArrayList<>(daily.keySet());
            for (LocalDate d : dates) {
                List<Long> neighbours = new ArrayList<>();
                for (LocalDate o : dates) {
                    long weeks = Math.abs(ChronoUnit.DAYS.between(d, o)) / 7;
                    if (!o.equals(d) && weeks <= WINDOW_WEEKS) {
                        neighbours.add(daily.get(o));
                    }
                }
                if (neighbours.isEmpty()) {
                    continue;
                }
                double baseline = median(neighbours);
                long trips = daily.get(d);
                double dev = (trips - baseline) / baseline * 100.0;
                outKey.set(d.toString());
                outVal.set(dow + "\t" + trips + "\t" + Math.round(baseline) + "\t" + Math.round(dev * 100) / 100.0);
                ctx.write(outKey, outVal);
            }
        }

        static double median(List<Long> xs) {
            long[] a = new long[xs.size()];
            for (int i = 0; i < a.length; i++) {
                a[i] = xs.get(i);
            }
            Arrays.sort(a);
            int m = a.length / 2;
            return a.length % 2 == 1 ? a[m] : (a[m - 1] + a[m]) / 2.0;
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        JobUtil.requireArgs(args, 2, "q1c <output Q1a> <output>");
        Job job = JobUtil.newJob(getConf(), "Q1c-DailyAnomaly", Q1cDailyAnomaly.class);
        job.setMapperClass(DailyMapper.class);
        job.setReducerClass(AnomalyReducer.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        job.setNumReduceTasks(1);
        JobUtil.setInput(job, args[0]);
        JobUtil.setOutput(job, args[1]);
        return JobUtil.runAndWait(job);
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Q1cDailyAnomaly(), args));
    }
}
