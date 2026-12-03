package vn.ptit.taxi.common;

/**
 * Các cách phân nhóm dùng chung giữa nhiều bài toán (khung giờ, nhóm quãng đường, nhóm giá...).
 * Đặt ở một chỗ để mọi job dùng cùng một định nghĩa.
 */
public final class Categories {

    private Categories() {
    }

    /**
     * Khung giờ trong ngày:
     * NIGHT 0–4h | EARLY 5–6h | AM_PEAK 7–9h | MIDDAY 10–15h | PM_PEAK 16–19h | EVENING 20–23h.
     */
    public static String timeBand(int hour) {
        if (hour <= 4) {
            return "NIGHT";
        } else if (hour <= 6) {
            return "EARLY";
        } else if (hour <= 9) {
            return "AM_PEAK";
        } else if (hour <= 15) {
            return "MIDDAY";
        } else if (hour <= 19) {
            return "PM_PEAK";
        }
        return "EVENING";
    }

    /** dow theo ISO: 1 = Thứ Hai ... 7 = Chủ Nhật. */
    public static String dayType(int dow) {
        return dow >= 6 ? "WEEKEND" : "WEEKDAY";
    }

    /** Kỳ phân tích nửa năm: 2025H1, 2025H2... */
    public static String period(int year, int month) {
        return year + (month <= 6 ? "H1" : "H2");
    }

    /** Nhóm quãng đường (dặm). */
    public static String distanceBucket(double miles) {
        if (miles < 1) {
            return "0-1";
        } else if (miles < 2) {
            return "1-2";
        } else if (miles < 5) {
            return "2-5";
        } else if (miles < 10) {
            return "5-10";
        } else if (miles < 20) {
            return "10-20";
        }
        return "20+";
    }

    /** Nhóm tiền cước (USD). */
    public static String fareBucket(double fare) {
        if (fare < 10) {
            return "<10";
        } else if (fare < 20) {
            return "10-20";
        } else if (fare < 40) {
            return "20-40";
        } else if (fare < 70) {
            return "40-70";
        }
        return "70+";
    }

    /** Nhóm số khách: 1, 2, 3, 4+, UNKNOWN (thiếu hoặc 0). */
    public static String passengerBucket(int passengers) {
        if (passengers <= 0) {
            return "UNKNOWN";
        }
        return passengers >= 4 ? "4+" : String.valueOf(passengers);
    }

    /** 0 = không liên quan sân bay, 1 = đón ở sân bay, 2 = trả ở sân bay, 3 = cả hai. */
    public static int airportFlag(int puZone, int doZone) {
        return (ZoneLookup.isAirport(puZone) ? 1 : 0) + (ZoneLookup.isAirport(doZone) ? 2 : 0);
    }

    public static String airportLabel(int flag) {
        switch (flag) {
            case 1:
                return "FROM_AIRPORT";
            case 2:
                return "TO_AIRPORT";
            case 3:
                return "AIRPORT_AIRPORT";
            default:
                return "NON_AIRPORT";
        }
    }

    /** Mã phương thức thanh toán theo data dictionary của TLC. */
    public static String paymentLabel(int code) {
        switch (code) {
            case 0:
                return "0_FLEX_FARE";
            case 1:
                return "1_CREDIT_CARD";
            case 2:
                return "2_CASH";
            case 3:
                return "3_NO_CHARGE";
            case 4:
                return "4_DISPUTE";
            case 5:
                return "5_UNKNOWN";
            case 6:
                return "6_VOIDED";
            default:
                return "MISSING";
        }
    }
}
