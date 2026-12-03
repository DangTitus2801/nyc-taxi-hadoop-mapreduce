package vn.ptit.taxi.etl;

import java.io.IOException;
import java.net.URI;
import java.util.HashMap;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.input.FileSplit;
import org.apache.hadoop.mapreduce.lib.output.LazyOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.MultipleOutputs;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

import vn.ptit.taxi.common.CleanTrip;
import vn.ptit.taxi.common.JobUtil;
import vn.ptit.taxi.common.RawTrip;
import vn.ptit.taxi.common.ZoneLookup;

/**
 * JOB 0 — Làm sạch dữ liệu và đánh giá chất lượng (Veracity).
 *
 * Câu hỏi: bao nhiêu % bản ghi không hợp lệ, lỗi tập trung ở hãng/tháng nào?
 *
 * Thiết kế:
 *  - MAP-ONLY (0 reducer): mỗi dòng được xử lý độc lập nên không cần shuffle.
 *  - MAP-SIDE JOIN: bảng khu vực (265 dòng) gửi tới mọi mapper qua Distributed Cache, gắn tên borough vào từng chuyến.
 *  - COUNTERS: đếm số bản ghi bị loại theo từng quy tắc, hiển thị ngay khi job chạy xong.
 *  - MULTIPLE OUTPUTS: bản ghi sạch ghi theo tháng (/taxi/clean/2025-01/...) để các job sau chọn khoảng thời gian bằng glob.
 *  - IN-MAPPER COMBINING: thống kê chất lượng (tháng × hãng × kết quả) gom trong HashMap, ghi một lần ở cleanup()
 *    vào /taxi/clean/_quality/ (thư mục bắt đầu bằng "_" nên các job sau tự bỏ qua).
 *
 * Input : /taxi/raw/YYYY-MM/yellow_YYYY-MM.csv
 * Output: /taxi/clean/YYYY-MM/part-m-*  (định dạng xem CleanTrip)
 *         /taxi/clean/_quality/part-m-* (yearMonth \t vendor \t status \t count)
 *
 * Chạy: hadoop jar taxi-analytics.jar etl /taxi/raw /taxi/clean /taxi/ref/taxi_zone_lookup.csv
 */
public class EtlJob extends Configured implements Tool {

    /** Counters hiển thị trong log job và trên giao diện JobHistory. */
    public enum Quality {
        INPUT_RECORDS, VALID_RECORDS,
        PARSE_ERROR, OUT_OF_MONTH, BAD_ZONE, BAD_AMOUNT, BAD_DURATION, BAD_DISTANCE, BAD_SPEED
    }

    static final String ZONES_SYMLINK = "zones.csv";
    private static final Pattern YEAR_MONTH = Pattern.compile("(\\d{4})-(\\d{2})");

    public static class EtlMapper extends Mapper<LongWritable, Text, NullWritable, Text> {

        private final RawTrip raw = new RawTrip();
        private final Text out = new Text();
        private final Map<String, Long> quality = new HashMap<>();
        private MultipleOutputs<NullWritable, Text> mos;
        private ZoneLookup zones;
        private int year;
        private int month;
        private String yearMonth;

        @Override
        protected void setup(Context ctx) throws IOException {
            mos = new MultipleOutputs<>(ctx);
            zones = ZoneLookup.fromCache(ctx.getCacheFiles(), ZONES_SYMLINK, ctx.getConfiguration());
            // Tháng kỳ vọng lấy từ tên file: yellow_2025-01.csv
            String file = ((FileSplit) ctx.getInputSplit()).getPath().getName();
            Matcher m = YEAR_MONTH.matcher(file);
            if (!m.find()) {
                throw new IOException("Tên file không chứa YYYY-MM: " + file);
            }
            year = Integer.parseInt(m.group(1));
            month = Integer.parseInt(m.group(2));
            yearMonth = m.group(0);
        }

        @Override
        protected void map(LongWritable offset, Text line, Context ctx) throws IOException, InterruptedException {
            ctx.getCounter(Quality.INPUT_RECORDS).increment(1);
            RawTrip.Reject reject = raw.parse(line.toString());
            if (reject == null) {
                reject = raw.validate(year, month);
            }
            String vendor = reject == RawTrip.Reject.PARSE_ERROR ? "?" : String.valueOf(raw.vendorId);
            String status = reject == null ? "VALID" : reject.name();
            quality.merge(yearMonth + "\t" + vendor + "\t" + status, 1L, Long::sum);

            if (reject != null) {
                ctx.getCounter(Quality.valueOf(reject.name())).increment(1);
                return;
            }
            ctx.getCounter(Quality.VALID_RECORDS).increment(1);
            out.set(CleanTrip.format(raw, zones));
            // Ghi vào thư mục con theo tháng của chuyến đi
            mos.write(NullWritable.get(), out, yearMonth + "/part");
        }

        @Override
        protected void cleanup(Context ctx) throws IOException, InterruptedException {
            for (Map.Entry<String, Long> e : quality.entrySet()) {
                out.set(e.getKey() + "\t" + e.getValue());
                mos.write(NullWritable.get(), out, "_quality/part");
            }
            mos.close();
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        JobUtil.requireArgs(args, 3, "etl <input raw> <output clean> <taxi_zone_lookup.csv trên HDFS>");
        Job job = JobUtil.newJob(getConf(), "Job0-ETL-DataQuality", EtlJob.class);
        job.setMapperClass(EtlMapper.class);
        job.setNumReduceTasks(0);
        job.setOutputKeyClass(NullWritable.class);
        job.setOutputValueClass(Text.class);
        // Input là thư mục /taxi/raw có các thư mục con theo tháng
        JobUtil.setInput(job, args[0].endsWith("/*") || args[0].contains(",") ? args[0] : args[0] + "/*");
        JobUtil.setOutput(job, args[1]);
        // Không tạo file part-m-* rỗng ở thư mục gốc vì mọi bản ghi đều đi qua MultipleOutputs
        LazyOutputFormat.setOutputFormatClass(job, TextOutputFormat.class);
        job.addCacheFile(new URI(args[2] + "#" + ZONES_SYMLINK));
        return JobUtil.runAndWait(job);
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new EtlJob(), args));
    }
}
