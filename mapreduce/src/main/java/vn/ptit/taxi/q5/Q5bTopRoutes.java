package vn.ptit.taxi.q5;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.PriorityQueue;

import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

import vn.ptit.taxi.common.JobUtil;

/**
 * Q5b — TOP-N tuyến (cặp OD) đông nhất. Mẫu thiết kế Top-N kinh điển của MapReduce:
 *
 * Map   : mỗi mapper giữ một min-heap kích thước N (chỉ N tuyến lớn nhất nó thấy), phát ra ở cleanup().
 *         Mỗi mapper chỉ gửi N bản ghi qua mạng thay vì toàn bộ.
 * Reduce: MỘT reducer gộp (số mapper × N) ứng viên, giữ lại N lớn nhất.
 *
 * Tham số: -Dtaxi.topn=50 (mặc định 50), -Dtaxi.band=ALL (khung giờ cần xét), -Dtaxi.skipSameZone=false
 * Input : output của Q5a.
 * Output: rank \t puZone \t doZone \t trips
 */
public class Q5bTopRoutes extends Configured implements Tool {

    static final class Route implements Comparable<Route> {
        final long trips;
        final String pu;
        final String dz;

        Route(long trips, String pu, String dz) {
            this.trips = trips;
            this.pu = pu;
            this.dz = dz;
        }

        @Override
        public int compareTo(Route o) {
            int c = Long.compare(trips, o.trips);
            if (c != 0) {
                return c;
            }
            c = pu.compareTo(o.pu);
            return c != 0 ? c : dz.compareTo(o.dz);
        }
    }

    /** Thêm vào heap, bỏ phần tử nhỏ nhất khi vượt quá N. */
    static void offer(PriorityQueue<Route> heap, Route r, int n) {
        heap.add(r);
        if (heap.size() > n) {
            heap.poll();
        }
    }

    public static class TopNMapper extends Mapper<LongWritable, Text, NullWritable, Text> {
        private final PriorityQueue<Route> heap = new PriorityQueue<>();
        private int n;
        private String band;
        private boolean skipSame;

        @Override
        protected void setup(Context ctx) {
            n = ctx.getConfiguration().getInt("taxi.topn", 50);
            band = ctx.getConfiguration().get("taxi.band", "ALL");
            skipSame = ctx.getConfiguration().getBoolean("taxi.skipSameZone", false);
        }

        @Override
        protected void map(LongWritable k, Text line, Context ctx) {
            String[] f = line.toString().split("\t"); // pu, do, band, trips
            if (!band.equals(f[2]) || (skipSame && f[0].equals(f[1]))) {
                return;
            }
            offer(heap, new Route(Long.parseLong(f[3]), f[0], f[1]), n);
        }

        @Override
        protected void cleanup(Context ctx) throws IOException, InterruptedException {
            for (Route r : heap) {
                ctx.write(NullWritable.get(), new Text(r.trips + "\t" + r.pu + "\t" + r.dz));
            }
        }
    }

    public static class TopNReducer extends Reducer<NullWritable, Text, Text, Text> {
        @Override
        protected void reduce(NullWritable k, Iterable<Text> values, Context ctx) throws IOException, InterruptedException {
            int n = ctx.getConfiguration().getInt("taxi.topn", 50);
            PriorityQueue<Route> heap = new PriorityQueue<>();
            for (Text v : values) {
                String[] f = v.toString().split("\t");
                offer(heap, new Route(Long.parseLong(f[0]), f[1], f[2]), n);
            }
            List<Route> sorted = new ArrayList<>(heap);
            Collections.sort(sorted, Collections.reverseOrder());
            int rank = 1;
            for (Route r : sorted) {
                ctx.write(new Text(String.valueOf(rank++)), new Text(r.pu + "\t" + r.dz + "\t" + r.trips));
            }
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        JobUtil.requireArgs(args, 2, "q5b <output Q5a> <output>");
        Job job = JobUtil.newJob(getConf(), "Q5b-TopRoutes", Q5bTopRoutes.class);
        job.setMapperClass(TopNMapper.class);
        job.setReducerClass(TopNReducer.class);
        job.setMapOutputKeyClass(NullWritable.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        job.setNumReduceTasks(1);
        JobUtil.setInput(job, args[0]);
        JobUtil.setOutput(job, args[1]);
        return JobUtil.runAndWait(job);
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Q5bTopRoutes(), args));
    }
}
