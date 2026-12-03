package vn.ptit.taxi.common;

/**
 * Bản ghi chuyến đi ĐÃ LÀM SẠCH, do Job 0 ghi ra HDFS (/taxi/clean/YYYY-MM/), mỗi dòng 26 trường
 * cách nhau bằng TAB. Mọi job phân tích Q1..Q6 đọc định dạng này.
 *
 * <pre>
 *  0 yearMonth   2025-03          13 distance     dặm
 *  1 date        2025-03-14       14 durationMin  phút
 *  2 dow         1..7 (T2..CN)    15 speedMph     dặm/giờ
 *  3 hour        0..23            16 paymentType  0..6, -1 = thiếu
 *  4 band        AM_PEAK...       17 ratecode     -1 = thiếu
 *  5 dayType     WEEKDAY/WEEKEND  18 fare         tiền cước theo đồng hồ
 *  6 period      2025H1...        19 tip
 *  7 vendor                       20 tolls
 *  8 puZone      1..263           21 total        tổng khách trả
 *  9 doZone      1..263           22 revenue      fare + extra + tip (phần tài xế/hãng nhận)
 * 10 puBorough                    23 airport      0..3 (xem Categories.airportFlag)
 * 11 doBorough                    24 cbdFee       -1 = dữ liệu không có cột này (2024)
 * 12 passengers  -1 = thiếu       25 source       request_source, NONE nếu rỗng
 * </pre>
 */
public final class CleanTrip {

    public static final int NUM_FIELDS = 26;

    public String yearMonth;
    public String date;
    public int dow;
    public int hour;
    public String band;
    public String dayType;
    public String period;
    public int vendor;
    public int puZone;
    public int doZone;
    public String puBorough;
    public String doBorough;
    public int passengers;
    public double distance;
    public double durationMin;
    public double speedMph;
    public int paymentType;
    public int ratecode;
    public double fare;
    public double tip;
    public double tolls;
    public double total;
    public double revenue;
    public int airport;
    public double cbdFee;
    public String source;

    /** Tạo dòng TSV từ một bản ghi thô đã hợp lệ. */
    public static String format(RawTrip r, ZoneLookup zones) {
        int year = r.pickup.getYear();
        int month = r.pickup.getMonthValue();
        int dow = r.pickup.getDayOfWeek().getValue();
        int hour = r.pickup.getHour();
        StringBuilder sb = new StringBuilder(200);
        sb.append(year).append('-').append(pad2(month)).append('\t')
          .append(r.pickup.toLocalDate()).append('\t')
          .append(dow).append('\t')
          .append(hour).append('\t')
          .append(Categories.timeBand(hour)).append('\t')
          .append(Categories.dayType(dow)).append('\t')
          .append(Categories.period(year, month)).append('\t')
          .append(r.vendorId).append('\t')
          .append(r.puZone).append('\t')
          .append(r.doZone).append('\t')
          .append(zones.borough(r.puZone)).append('\t')
          .append(zones.borough(r.doZone)).append('\t')
          .append(r.passengers).append('\t')
          .append(round2(r.distance)).append('\t')
          .append(round2(r.durationMin)).append('\t')
          .append(round2(r.speedMph)).append('\t')
          .append(r.paymentType).append('\t')
          .append(r.ratecode).append('\t')
          .append(round2(r.fare)).append('\t')
          .append(round2(r.tip)).append('\t')
          .append(round2(r.tolls)).append('\t')
          .append(round2(r.total)).append('\t')
          .append(round2(r.fare + r.extra + r.tip)).append('\t')
          .append(Categories.airportFlag(r.puZone, r.doZone)).append('\t')
          .append(round2(r.cbdFee)).append('\t')
          .append(r.requestSource);
        return sb.toString();
    }

    /** Đọc một dòng TSV sạch. Trả về false nếu dòng hỏng (không xảy ra với output của Job 0). */
    public boolean parse(String line) {
        String[] f = splitTab(line);
        if (f == null) {
            return false;
        }
        try {
            yearMonth = f[0];
            date = f[1];
            dow = Integer.parseInt(f[2]);
            hour = Integer.parseInt(f[3]);
            band = f[4];
            dayType = f[5];
            period = f[6];
            vendor = Integer.parseInt(f[7]);
            puZone = Integer.parseInt(f[8]);
            doZone = Integer.parseInt(f[9]);
            puBorough = f[10];
            doBorough = f[11];
            passengers = Integer.parseInt(f[12]);
            distance = Double.parseDouble(f[13]);
            durationMin = Double.parseDouble(f[14]);
            speedMph = Double.parseDouble(f[15]);
            paymentType = Integer.parseInt(f[16]);
            ratecode = Integer.parseInt(f[17]);
            fare = Double.parseDouble(f[18]);
            tip = Double.parseDouble(f[19]);
            tolls = Double.parseDouble(f[20]);
            total = Double.parseDouble(f[21]);
            revenue = Double.parseDouble(f[22]);
            airport = Integer.parseInt(f[23]);
            cbdFee = Double.parseDouble(f[24]);
            source = f[25];
            return true;
        } catch (NumberFormatException e) {
            return false;
        }
    }

    /** Thanh toán bằng thẻ: chỉ nhóm này có ghi nhận tip (tip tiền mặt không được ghi lại). */
    public boolean isCardPayment() {
        return paymentType == 1;
    }

    /** Tip tính theo % tiền cước; -1 nếu không tính được. */
    public double tipPctOfFare() {
        return fare > 0 ? tip / fare * 100.0 : -1;
    }

    /** Tip tính theo % số tiền trước tip (total - tip, gồm cả phụ phí); -1 nếu không tính được. */
    public double tipPctOfPreTipTotal() {
        double base = total - tip;
        return base > 0 ? tip / base * 100.0 : -1;
    }

    // ------------------------------------------------------------------ tiện ích

    static String[] splitTab(String line) {
        String[] out = new String[NUM_FIELDS];
        int col = 0;
        int start = 0;
        for (int i = 0; i < line.length(); i++) {
            if (line.charAt(i) == '\t') {
                if (col >= NUM_FIELDS - 1) {
                    return null;
                }
                out[col++] = line.substring(start, i);
                start = i + 1;
            }
        }
        out[col++] = line.substring(start);
        return col == NUM_FIELDS ? out : null;
    }

    static String pad2(int v) {
        return v < 10 ? "0" + v : String.valueOf(v);
    }

    /** Làm tròn 2 chữ số thập phân để file nhỏ gọn. */
    static double round2(double v) {
        return Math.round(v * 100.0) / 100.0;
    }
}
