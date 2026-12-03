package vn.ptit.taxi.common;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

/**
 * Bảng tra khu vực taxi (taxi_zone_lookup.csv): LocationID -> Borough, Zone.
 *
 * File được phân phối tới mọi node qua Distributed Cache (job.addCacheFile) rồi nạp vào bộ nhớ
 * trong setup() của Mapper. Đây là kỹ thuật MAP-SIDE JOIN: bảng nhỏ (265 dòng) được ghép trực tiếp
 * với từng bản ghi chuyến đi ở phía map, không cần shuffle.
 */
public final class ZoneLookup {

    /** Ba sân bay: EWR (Newark), JFK, LaGuardia. */
    public static final int EWR = 1;
    public static final int JFK = 132;
    public static final int LGA = 138;

    private final Map<Integer, String> borough = new HashMap<>();
    private final Map<Integer, String> name = new HashMap<>();

    public String borough(int zoneId) {
        String b = borough.get(zoneId);
        return b == null ? "Unknown" : b;
    }

    public String name(int zoneId) {
        String n = name.get(zoneId);
        return n == null ? "Unknown" : n;
    }

    public int size() {
        return borough.size();
    }

    public static boolean isAirport(int zoneId) {
        return zoneId == EWR || zoneId == JFK || zoneId == LGA;
    }

    /** Đọc từ luồng CSV có header: "LocationID","Borough","Zone","service_zone". */
    public static ZoneLookup read(InputStream in) throws IOException {
        ZoneLookup z = new ZoneLookup();
        try (BufferedReader r = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
            String line = r.readLine(); // bỏ header
            while ((line = r.readLine()) != null) {
                String[] f = parseCsvLine(line);
                if (f.length < 3 || f[0].isEmpty()) {
                    continue;
                }
                int id = Integer.parseInt(f[0]);
                z.borough.put(id, f[1]);
                z.name.put(id, f[2]);
            }
        }
        return z;
    }

    /**
     * Nạp file đã được gửi qua Distributed Cache. Trên YARN file có sẵn trong thư mục làm việc của task
     * dưới tên symlink (phần sau dấu # của URI); nếu không thấy thì đọc thẳng từ HDFS.
     */
    public static ZoneLookup fromCache(URI[] cacheFiles, String symlink, Configuration conf) throws IOException {
        File local = new File(symlink);
        if (local.exists()) {
            try (InputStream in = new FileInputStream(local)) {
                return read(in);
            }
        }
        if (cacheFiles != null) {
            for (URI uri : cacheFiles) {
                if (symlink.equals(uri.getFragment())) {
                    Path p = new Path(uri.getPath());
                    FileSystem fs = p.getFileSystem(conf);
                    try (InputStream in = fs.open(p)) {
                        return read(in);
                    }
                }
            }
        }
        throw new IOException("Không tìm thấy file cache '" + symlink + "'");
    }

    /** Tách một dòng CSV có thể chứa giá trị trong ngoặc kép. */
    static String[] parseCsvLine(String line) {
        java.util.List<String> out = new java.util.ArrayList<>();
        StringBuilder cur = new StringBuilder();
        boolean quoted = false;
        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);
            if (c == '"') {
                quoted = !quoted;
            } else if (c == ',' && !quoted) {
                out.add(cur.toString().trim());
                cur.setLength(0);
            } else {
                cur.append(c);
            }
        }
        out.add(cur.toString().trim());
        return out.toArray(new String[0]);
    }
}
