package vn.ptit.taxi.q6;

import java.io.IOException;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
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
 * Q6a — SUY RA danh sách khu vực thuộc vùng thu phí tắc nghẽn (CBD) TỪ DỮ LIỆU.
 *
 * Vì sao: dữ liệu 2024 không có cột cbd_congestion_fee, nên để so sánh trước/sau khi áp phí cần một định nghĩa
 * CBD cố định theo mã khu vực. Phí áp dụng cho chuyến bắt đầu, kết thúc hoặc đi qua CBD, nên một zone NẰM TRONG
 * CBD thì gần như 100% chuyến đón hoặc trả ở đó đều bị thu phí. Zone bên ngoài chỉ bị thu khi chuyến đi xuyên qua.
 *
 * Map   : với chuyến có dữ liệu phí (từ 05/01/2025), phát (DO, zone) và (PU, zone) -> [có bị thu phí 0/1]
 * Reduce: cộng dồn.
 * Sau job: driver đọc kết quả, chọn zone có tỷ lệ bị thu phí ≥ ngưỡng ở CẢ chiều đón lẫn trả,
 *          ghi danh sách vào file (mặc định /taxi/ref/cbd_zones.txt) để Q6b, Q6c dùng.
 *
 * Tham số: -Dtaxi.cbd.threshold=0.8
 * Output: role \t zone \t trips \t charged
 */
public class Q6aCbdZones extends Configured implements Tool {

    public static class FeeMapper extends Mapper<LongWritable, Text, Text, MetricsWritable> {
        private final CleanTrip t = new CleanTrip();
        private final Text key = new Text();
        private final MetricsWritable val = new MetricsWritable(1);

        @Override
        protected void map(LongWritable k, Text line, Context ctx) throws IOException, InterruptedException {
            // Phí bắt đầu thu từ 05/01/2025; bỏ các ngày trước đó và dữ liệu không có cột phí
            if (!t.parse(line.toString()) || t.cbdFee < 0 || t.date.compareTo("2025-01-05") < 0) {
                return;
            }
            val.setSingle(t.cbdFee > 0 ? 1 : 0);
            key.set("DO\t" + t.doZone);
            ctx.write(key, val);
            key.set("PU\t" + t.puZone);
            ctx.write(key, val);
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        JobUtil.requireArgs(args, 3, "q6a <input clean> <output> <file danh sách CBD cần ghi>");
        Job job = JobUtil.newJob(getConf(), "Q6a-CbdZones", Q6aCbdZones.class);
        job.setMapperClass(FeeMapper.class);
        job.setCombinerClass(SumMetricsReducer.class);
        job.setReducerClass(SumMetricsReducer.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(MetricsWritable.class);
        job.setNumReduceTasks(1);
        JobUtil.setInput(job, args[0]);
        JobUtil.setOutput(job, args[1]);
        if (JobUtil.runAndWait(job) != 0) {
            return 1;
        }
        writeCbdList(job.getConfiguration(), args[1], args[2]);
        return 0;
    }

    /** Chọn zone có tỷ lệ thu phí ≥ ngưỡng ở cả hai chiều và ghi ra file, mỗi dòng một mã. */
    static void writeCbdList(Configuration conf, String jobOutput, String listFile) throws IOException {
        double threshold = conf.getDouble("taxi.cbd.threshold", 0.8);
        Map<String, double[]> share = new HashMap<>(); // zone -> [tỷ lệ DO, tỷ lệ PU]
        List<String> lines = JobUtil.readOutputLines(conf, jobOutput);
        for (String line : lines) {
            String[] f = line.split("\t"); // role, zone, trips, charged
            double ratio = Double.parseDouble(f[3]) / Double.parseDouble(f[2]);
            double[] s = share.computeIfAbsent(f[1], z -> new double[2]);
            s["DO".equals(f[0]) ? 0 : 1] = ratio;
        }
        TreeSet<Integer> cbd = new TreeSet<>();
        for (Map.Entry<String, double[]> e : share.entrySet()) {
            if (e.getValue()[0] >= threshold && e.getValue()[1] >= threshold) {
                cbd.add(Integer.parseInt(e.getKey()));
            }
        }
        Path out = new Path(listFile);
        FileSystem fs = out.getFileSystem(conf);
        try (Writer w = new OutputStreamWriter(fs.create(out, true), StandardCharsets.UTF_8)) {
            w.write("# Khu vực CBD suy ra từ dữ liệu (ngưỡng " + threshold + "), " + cbd.size() + " zone\n");
            for (int z : cbd) {
                w.write(z + "\n");
            }
        }
        System.out.println("Đã ghi " + cbd.size() + " zone CBD vào " + listFile + ": " + cbd);
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Q6aCbdZones(), args));
    }
}
