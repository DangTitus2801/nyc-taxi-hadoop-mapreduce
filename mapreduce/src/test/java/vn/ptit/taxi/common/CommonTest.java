package vn.ptit.taxi.common;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;

/** Kiểm thử các lớp dùng chung: đọc CSV thô, quy tắc làm sạch, định dạng sạch, histogram. */
class CommonTest {

    // Dòng thật lấy từ yellow_2026-06.csv
    static final String RAW_OK =
            "1,2026-06-01 00:04:22,2026-06-01 00:20:19,1,2.9,1,N,140,238,1,16.3,3.5,0.5,6.4,0.0,1.0,27.7,2.5,0.0,0.0,";
    // Dòng 2024: không có cbd_congestion_fee và request_source
    static final String RAW_2024 =
            "2,2024-01-01 00:57:55,2024-01-01 01:17:43,1,1.72,1,N,186,79,2,17.7,1.0,0.5,0.0,0.0,1.0,22.7,2.5,0.0,,";

    static ZoneLookup zones() throws Exception {
        String csv = "\"LocationID\",\"Borough\",\"Zone\",\"service_zone\"\n"
                + "79,\"Manhattan\",\"East Village\",\"Yellow Zone\"\n"
                + "140,\"Manhattan\",\"Lenox Hill East\",\"Yellow Zone\"\n"
                + "186,\"Manhattan\",\"Penn Station/Madison Sq West\",\"Yellow Zone\"\n"
                + "238,\"Manhattan\",\"Upper West Side North\",\"Yellow Zone\"\n";
        return ZoneLookup.read(new ByteArrayInputStream(csv.getBytes(StandardCharsets.UTF_8)));
    }

    @Test
    void parsesAndValidatesRawTrip() {
        RawTrip r = new RawTrip();
        assertNull(r.parse(RAW_OK));
        assertNull(r.validate(2026, 6));
        assertEquals(140, r.puZone);
        assertEquals(238, r.doZone);
        assertEquals(15.95, r.durationMin, 1e-9);
        assertEquals(0.0, r.cbdFee, 1e-9);
        assertEquals("NONE", r.requestSource);
    }

    @Test
    void missingColumnsIn2024AreDefaults() {
        RawTrip r = new RawTrip();
        assertNull(r.parse(RAW_2024));
        assertEquals(-1, r.cbdFee, 1e-9);
        assertNull(r.validate(2024, 1));
    }

    @Test
    void rejectsByRule() {
        RawTrip r = new RawTrip();
        r.parse(RAW_OK);
        assertEquals(RawTrip.Reject.OUT_OF_MONTH, r.validate(2026, 5));
        assertEquals(RawTrip.Reject.PARSE_ERROR, r.parse("1,2,3"));
        assertEquals(RawTrip.Reject.PARSE_ERROR, r.parse(RAW_OK.replace("2.9", "abc")));

        r.parse(RAW_OK.replace(",140,238,", ",264,238,"));
        assertEquals(RawTrip.Reject.BAD_ZONE, r.validate(2026, 6));

        r.parse(RAW_OK.replace("00:20:19", "00:04:50")); // 28 giây
        assertEquals(RawTrip.Reject.BAD_DURATION, r.validate(2026, 6));

        r.parse(RAW_OK.replace(",2.9,", ",0.0,"));
        assertEquals(RawTrip.Reject.BAD_DISTANCE, r.validate(2026, 6));

        r.parse(RAW_OK.replace(",2.9,", ",50.0,")); // 50 dặm trong 16 phút = 188 mph
        assertEquals(RawTrip.Reject.BAD_SPEED, r.validate(2026, 6));

        r.parse(RAW_OK.replace(",27.7,", ",0.0,"));
        assertEquals(RawTrip.Reject.BAD_AMOUNT, r.validate(2026, 6));
    }

    @Test
    void cleanTripRoundTrip() throws Exception {
        RawTrip r = new RawTrip();
        r.parse(RAW_OK);
        String line = CleanTrip.format(r, zones());
        CleanTrip c = new CleanTrip();
        assertTrue(c.parse(line), line);
        assertEquals("2026-06", c.yearMonth);
        assertEquals("2026-06-01", c.date);
        assertEquals(1, c.dow);              // 01/06/2026 là Thứ Hai
        assertEquals(0, c.hour);
        assertEquals("NIGHT", c.band);
        assertEquals("WEEKDAY", c.dayType);
        assertEquals("2026H1", c.period);
        assertEquals("Manhattan", c.puBorough);
        assertEquals(26.2, c.revenue, 1e-9); // 16.3 + 3.5 + 6.4
        assertEquals(6.4 / 16.3 * 100, c.tipPctOfFare(), 1e-9);
        assertEquals(0, c.airport);
        assertEquals(CleanTrip.NUM_FIELDS, line.split("\t", -1).length);
    }

    @Test
    void histogramPercentiles() {
        HistogramWritable h = new HistogramWritable(10);
        long[] bins = h.getBins();
        // 100 giá trị đều nhau trong [0, 10): mỗi bin 10 giá trị
        for (int i = 0; i < 10; i++) {
            bins[i] = 10;
        }
        assertEquals(5.0, h.percentile(0.5, 1.0), 1e-9);
        assertEquals(9.0, h.percentile(0.9, 1.0), 1e-9);
        assertEquals(5.0, h.approxMean(1.0), 1e-9);

        HistogramWritable other = HistogramWritable.of(new long[10]);
        other.getBins()[0] = 100;
        h.add(other);
        assertEquals(200, h.total());
        assertTrue(h.percentile(0.5, 1.0) < 1.0); // một nửa giá trị giờ nằm ở bin 0
    }

    @Test
    void metricsAddition() {
        MetricsWritable a = new MetricsWritable(2).setSingle(3, 4);
        MetricsWritable b = new MetricsWritable(2).setSingle(1, 1);
        a.add(b);
        assertEquals(2, a.getCount());
        assertEquals(4, a.getSum(0), 1e-9);
        assertEquals("2\t4.0\t5.0", a.toString());
    }

    @Test
    void categories() {
        assertEquals("AM_PEAK", Categories.timeBand(8));
        assertEquals("PM_PEAK", Categories.timeBand(17));
        assertEquals("WEEKEND", Categories.dayType(7));
        assertEquals("2025H2", Categories.period(2025, 7));
        assertEquals(3, Categories.airportFlag(132, 138));
        assertEquals("2-5", Categories.distanceBucket(2.0));
    }
}
