package vn.ptit.taxi.common;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/**
 * Các thao tác lặp lại ở mọi driver: tạo Job, gán input/output, bật/tắt combiner, đọc kết quả nhỏ.
 *
 * Tham số -D dùng chung (truyền qua ToolRunner, ví dụ: hadoop jar taxi-analytics.jar q2a -Dtaxi.combiner=false ...):
 *   taxi.combiner=true|false  bật/tắt combiner (thí nghiệm E3)
 *   mapreduce.job.reduces=N   số reducer (thí nghiệm E4)
 */
public final class JobUtil {

    public static final String COMBINER_FLAG = "taxi.combiner";

    private JobUtil() {
    }

    public static Job newJob(Configuration conf, String name, Class<?> jarClass) throws IOException {
        Job job = Job.getInstance(conf, name);
        job.setJarByClass(jarClass);
        return job;
    }

    /** Input có thể là nhiều đường dẫn cách nhau bởi dấu phẩy và chứa ký tự đại diện, ví dụ /taxi/clean/2025-*. */
    public static void setInput(Job job, String inputs) throws IOException {
        FileInputFormat.setInputPaths(job, inputs);
    }

    /** Gán thư mục output, xóa nếu đã tồn tại để chạy lại job không bị lỗi. */
    public static void setOutput(Job job, String output) throws IOException {
        Path out = new Path(output);
        FileSystem fs = out.getFileSystem(job.getConfiguration());
        if (fs.exists(out)) {
            fs.delete(out, true);
        }
        FileOutputFormat.setOutputPath(job, out);
    }

    public static boolean combinerEnabled(Configuration conf) {
        return conf.getBoolean(COMBINER_FLAG, true);
    }

    public static int runAndWait(Job job) throws Exception {
        return job.waitForCompletion(true) ? 0 : 1;
    }

    public static void requireArgs(String[] args, int n, String usage) {
        if (args.length < n) {
            System.err.println("Cách dùng: " + usage);
            System.exit(2);
        }
    }

    /** Đọc toàn bộ các dòng trong các file part-* của một thư mục output (chỉ dùng cho kết quả nhỏ). */
    public static List<String> readOutputLines(Configuration conf, String dir) throws IOException {
        Path p = new Path(dir);
        FileSystem fs = p.getFileSystem(conf);
        List<String> lines = new ArrayList<>();
        for (FileStatus st : fs.listStatus(p)) {
            if (!st.getPath().getName().startsWith("part-")) {
                continue;
            }
            try (BufferedReader r = new BufferedReader(
                    new InputStreamReader(fs.open(st.getPath()), StandardCharsets.UTF_8))) {
                String line;
                while ((line = r.readLine()) != null) {
                    lines.add(line);
                }
            }
        }
        return lines;
    }

    /** Đọc tập mã khu vực (mỗi dòng một số) từ file local hoặc HDFS. */
    public static Set<Integer> readZoneSet(Configuration conf, Path path) throws IOException {
        FileSystem fs = path.getFileSystem(conf);
        return readZoneSet(fs.open(path));
    }

    /** Đọc tập mã khu vực từ luồng: mỗi dòng một số, bỏ dòng trống và dòng bắt đầu bằng #. */
    public static Set<Integer> readZoneSet(InputStream in) throws IOException {
        Set<Integer> zones = new HashSet<>();
        try (BufferedReader r = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
            String line;
            while ((line = r.readLine()) != null) {
                line = line.trim();
                if (!line.isEmpty() && !line.startsWith("#")) {
                    zones.add(Integer.parseInt(line));
                }
            }
        }
        return zones;
    }

    /**
     * Nạp tập mã khu vực đã gửi qua Distributed Cache: ưu tiên symlink trong thư mục làm việc của task,
     * nếu không có (ví dụ chạy local mode) thì đọc thẳng từ đường dẫn gốc.
     */
    public static Set<Integer> zoneSetFromCache(URI[] cacheFiles, String symlink, Configuration conf)
            throws IOException {
        File local = new File(symlink);
        if (local.exists()) {
            return readZoneSet(new FileInputStream(local));
        }
        if (cacheFiles != null) {
            for (URI u : cacheFiles) {
                if (symlink.equals(u.getFragment())) {
                    return readZoneSet(conf, new Path(u.getPath()));
                }
            }
        }
        throw new IOException("Không tìm thấy '" + symlink + "' trong Distributed Cache");
    }
}
