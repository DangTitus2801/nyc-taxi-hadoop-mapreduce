package vn.ptit.taxi.common;

import java.time.LocalDateTime;
import java.time.ZoneOffset;

/**
 * Một dòng CSV thô (21 cột, do analysis/convert_to_csv.py sinh ra) và các quy tắc làm sạch.
 *
 * Dùng trong Job 0 (EtlJob). Các job phân tích phía sau chỉ đọc dữ liệu đã sạch qua {@link CleanTrip}.
 */
public final class RawTrip {

    /** Lý do loại bản ghi. Thứ tự kiểm tra đúng theo thứ tự khai báo; bản ghi bị gán lỗi đầu tiên gặp. */
    public enum Reject {
        PARSE_ERROR,   // R7: thiếu cột hoặc không đọc được số/ngày giờ
        OUT_OF_MONTH,  // R1: thời điểm đón không thuộc tháng của file
        BAD_ZONE,      // R6: mã khu vực ngoài 1..263 (264/265 = Unknown/Outside NYC)
        BAD_AMOUNT,    // R5: fare < 0 hoặc total <= 0
        BAD_DURATION,  // R2: dưới 1 phút hoặc trên 3 giờ
        BAD_DISTANCE,  // R3: <= 0 hoặc > 100 dặm
        BAD_SPEED      // R4: < 0.5 mph hoặc > 80 mph
    }

    public static final int NUM_COLUMNS = 21;

    // ---- Giới hạn của các quy tắc làm sạch ----
    public static final double MIN_DURATION_MIN = 1.0;
    public static final double MAX_DURATION_MIN = 180.0;
    public static final double MAX_DISTANCE_MI = 100.0;
    public static final double MIN_SPEED_MPH = 0.5;
    public static final double MAX_SPEED_MPH = 80.0;
    public static final int MIN_ZONE = 1;
    public static final int MAX_ZONE = 263;

    // ---- Các trường đã đọc ----
    public int vendorId;
    public LocalDateTime pickup;
    public LocalDateTime dropoff;
    public int passengers;       // -1 nếu không có
    public double distance;
    public int ratecode;         // -1 nếu không có
    public int puZone;
    public int doZone;
    public int paymentType;      // -1 nếu không có
    public double fare;
    public double extra;
    public double tip;
    public double tolls;
    public double total;
    public double cbdFee;        // -1 nếu file không có cột này (dữ liệu 2024)
    public String requestSource; // "NONE" nếu rỗng

    // ---- Trường tính ra ----
    public double durationMin;
    public double speedMph;

    /**
     * Đọc một dòng CSV. Trả về null nếu đọc thành công, ngược lại trả về PARSE_ERROR.
     * Không dùng String.split để tránh tạo regex cho mỗi dòng (chạy hàng chục triệu lần).
     */
    public Reject parse(String line) {
        String[] f = splitComma(line);
        if (f == null) {
            return Reject.PARSE_ERROR;
        }
        try {
            vendorId = parseIntOr(f[0], -1);
            pickup = parseDateTime(f[1]);
            dropoff = parseDateTime(f[2]);
            passengers = parseIntOr(f[3], -1);
            distance = Double.parseDouble(f[4]);
            ratecode = parseIntOr(f[5], -1);
            puZone = Integer.parseInt(f[7]);
            doZone = Integer.parseInt(f[8]);
            paymentType = parseIntOr(f[9], -1);
            fare = Double.parseDouble(f[10]);
            extra = parseDoubleOr(f[11], 0);
            tip = parseDoubleOr(f[13], 0);
            tolls = parseDoubleOr(f[14], 0);
            total = Double.parseDouble(f[16]);
            cbdFee = parseDoubleOr(f[19], -1);
            requestSource = f[20].isEmpty() ? "NONE" : f[20];
        } catch (RuntimeException e) {
            return Reject.PARSE_ERROR;
        }
        long seconds = dropoff.toEpochSecond(ZoneOffset.UTC) - pickup.toEpochSecond(ZoneOffset.UTC);
        durationMin = seconds / 60.0;
        speedMph = durationMin > 0 ? distance / (durationMin / 60.0) : 0;
        return null;
    }

    /**
     * Kiểm tra các quy tắc R1..R6 sau khi parse thành công.
     *
     * @param expectedYear  năm của file (lấy từ tên file yellow_YYYY-MM.csv)
     * @param expectedMonth tháng của file
     * @return null nếu hợp lệ, ngược lại là lý do loại
     */
    public Reject validate(int expectedYear, int expectedMonth) {
        if (pickup.getYear() != expectedYear || pickup.getMonthValue() != expectedMonth) {
            return Reject.OUT_OF_MONTH;
        }
        if (puZone < MIN_ZONE || puZone > MAX_ZONE || doZone < MIN_ZONE || doZone > MAX_ZONE) {
            return Reject.BAD_ZONE;
        }
        if (fare < 0 || total <= 0) {
            return Reject.BAD_AMOUNT;
        }
        if (durationMin < MIN_DURATION_MIN || durationMin > MAX_DURATION_MIN) {
            return Reject.BAD_DURATION;
        }
        if (distance <= 0 || distance > MAX_DISTANCE_MI) {
            return Reject.BAD_DISTANCE;
        }
        if (speedMph < MIN_SPEED_MPH || speedMph > MAX_SPEED_MPH) {
            return Reject.BAD_SPEED;
        }
        return null;
    }

    // ------------------------------------------------------------------ tiện ích đọc

    /** Tách theo dấu phẩy. Trả về null nếu số cột khác 21. CSV của chúng ta không có dấu phẩy trong giá trị. */
    static String[] splitComma(String line) {
        String[] out = new String[NUM_COLUMNS];
        int col = 0;
        int start = 0;
        for (int i = 0; i < line.length(); i++) {
            if (line.charAt(i) == ',') {
                if (col >= NUM_COLUMNS - 1) {
                    return null;
                }
                out[col++] = line.substring(start, i);
                start = i + 1;
            }
        }
        out[col++] = line.substring(start);
        return col == NUM_COLUMNS ? out : null;
    }

    /** Đọc "YYYY-MM-DD HH:MM:SS" bằng cách cắt chuỗi (nhanh hơn DateTimeFormatter nhiều lần). */
    static LocalDateTime parseDateTime(String s) {
        if (s.length() < 19) {
            throw new IllegalArgumentException("Sai định dạng thời gian: " + s);
        }
        return LocalDateTime.of(
                Integer.parseInt(s.substring(0, 4)),
                Integer.parseInt(s.substring(5, 7)),
                Integer.parseInt(s.substring(8, 10)),
                Integer.parseInt(s.substring(11, 13)),
                Integer.parseInt(s.substring(14, 16)),
                Integer.parseInt(s.substring(17, 19)));
    }

    static int parseIntOr(String s, int dflt) {
        if (s.isEmpty()) {
            return dflt;
        }
        // Một số năm lưu số nguyên dạng "1.0"
        int dot = s.indexOf('.');
        return Integer.parseInt(dot >= 0 ? s.substring(0, dot) : s);
    }

    static double parseDoubleOr(String s, double dflt) {
        return s.isEmpty() ? dflt : Double.parseDouble(s);
    }
}
