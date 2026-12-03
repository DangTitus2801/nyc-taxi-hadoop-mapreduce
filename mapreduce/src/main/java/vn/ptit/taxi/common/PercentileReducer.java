package vn.ptit.taxi.common;

import java.io.IOException;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/**
 * Cộng các histogram cùng key rồi suy ra phân vị.
 * Độ rộng bin đọc từ cấu hình "taxi.hist.width" (driver đặt).
 *
 * Output: key \t n \t approxMean \t p10 \t p25 \t p50 \t p75 \t p90
 */
public class PercentileReducer extends Reducer<Text, HistogramWritable, Text, Text> {

    public static final String WIDTH = "taxi.hist.width";

    private final HistogramWritable total = new HistogramWritable();
    private final Text out = new Text();
    private double width;

    @Override
    protected void setup(Context ctx) {
        width = ctx.getConfiguration().getDouble(WIDTH, 1.0);
    }

    @Override
    protected void reduce(Text key, Iterable<HistogramWritable> values, Context ctx)
            throws IOException, InterruptedException {
        boolean first = true;
        for (HistogramWritable h : values) {
            if (first) {
                total.clear(h.getBins().length);
                first = false;
            }
            total.add(h);
        }
        out.set(total.total() + "\t" + r2(total.approxMean(width))
                + "\t" + r2(total.percentile(0.10, width))
                + "\t" + r2(total.percentile(0.25, width))
                + "\t" + r2(total.percentile(0.50, width))
                + "\t" + r2(total.percentile(0.75, width))
                + "\t" + r2(total.percentile(0.90, width)));
        ctx.write(key, out);
    }

    static double r2(double v) {
        return Math.round(v * 100) / 100.0;
    }
}
