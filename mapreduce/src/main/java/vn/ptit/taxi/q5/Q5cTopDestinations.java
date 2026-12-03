package vn.ptit.taxi.q5;

import java.io.IOException;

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
 * Q5c — Top-N điểm đến của MỖI khu vực đón, dùng SECONDARY SORT (xem {@link OriginCountKey}).
 *
 * Khung MapReduce tự sắp các điểm đến theo số chuyến giảm dần trong giai đoạn shuffle/sort,
 * reducer chỉ việc đọc N giá trị đầu tiên của mỗi nhóm rồi dừng.
 *
 * Tham số: -Dtaxi.topn=5, -Dtaxi.band=ALL
 * Input : output của Q5a.
 * Output: puZone \t rank \t doZone \t trips \t shareOfOrigin%
 *   shareOfOrigin cần tổng chuyến của origin: tính trong cùng lần duyệt nên reducer vẫn duyệt hết nhóm,
 *   nhưng chỉ GIỮ N bản ghi đầu (bộ nhớ O(N)).
 */
public class Q5cTopDestinations extends Configured implements Tool {

    public static class DestMapper extends Mapper<LongWritable, Text, OriginCountKey, Text> {
        private final OriginCountKey key = new OriginCountKey();
        private final Text val = new Text();
        private String band;

        @Override
        protected void setup(Context ctx) {
            band = ctx.getConfiguration().get("taxi.band", "ALL");
        }

        @Override
        protected void map(LongWritable k, Text line, Context ctx) throws IOException, InterruptedException {
            String[] f = line.toString().split("\t"); // pu, do, band, trips
            if (!band.equals(f[2])) {
                return;
            }
            long trips = Long.parseLong(f[3]);
            key.set(Integer.parseInt(f[0]), trips);
            val.set(f[1] + "\t" + trips);
            ctx.write(key, val);
        }
    }

    public static class DestReducer extends Reducer<OriginCountKey, Text, Text, Text> {
        @Override
        protected void reduce(OriginCountKey key, Iterable<Text> values, Context ctx)
                throws IOException, InterruptedException {
            int n = ctx.getConfiguration().getInt("taxi.topn", 5);
            String[] top = new String[n];
            long[] topTrips = new long[n];
            int kept = 0;
            long originTotal = 0;
            // Các giá trị đến theo thứ tự trips giảm dần nhờ secondary sort
            for (Text v : values) {
                String[] f = v.toString().split("\t");
                long trips = Long.parseLong(f[1]);
                originTotal += trips;
                if (kept < n) {
                    top[kept] = f[0];
                    topTrips[kept] = trips;
                    kept++;
                }
            }
            Text origin = new Text(String.valueOf(key.getOrigin()));
            for (int i = 0; i < kept; i++) {
                double share = Math.round(topTrips[i] * 10000.0 / originTotal) / 100.0;
                ctx.write(origin, new Text((i + 1) + "\t" + top[i] + "\t" + topTrips[i] + "\t" + share));
            }
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        JobUtil.requireArgs(args, 2, "q5c <output Q5a> <output>");
        Job job = JobUtil.newJob(getConf(), "Q5c-TopDestinations-SecondarySort", Q5cTopDestinations.class);
        job.setMapperClass(DestMapper.class);
        job.setReducerClass(DestReducer.class);
        job.setMapOutputKeyClass(OriginCountKey.class);
        job.setMapOutputValueClass(Text.class);
        job.setPartitionerClass(OriginCountKey.OriginPartitioner.class);
        job.setGroupingComparatorClass(OriginCountKey.OriginGroupingComparator.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        JobUtil.setInput(job, args[0]);
        JobUtil.setOutput(job, args[1]);
        return JobUtil.runAndWait(job);
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Q5cTopDestinations(), args));
    }
}
