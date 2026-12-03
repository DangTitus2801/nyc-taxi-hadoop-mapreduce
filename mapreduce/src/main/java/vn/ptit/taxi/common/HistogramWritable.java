package vn.ptit.taxi.common;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

import org.apache.hadoop.io.Writable;
import org.apache.hadoop.io.WritableUtils;

/**
 * Histogram với các bin rộng bằng nhau, dùng để tính PHÂN VỊ (trung vị, p10, p90...) trong MapReduce.
 *
 * Vấn đề: trung vị không cộng dồn được như trung bình (trung vị của các trung vị ≠ trung vị chung),
 * nên không thể tính từng phần ở mapper rồi gộp lại. Giải pháp: mỗi mapper đếm số giá trị rơi vào
 * từng bin; histogram CỘNG được với nhau, reducer cộng các histogram rồi suy ra phân vị bằng nội suy
 * tuyến tính trong bin. Sai số tối đa bằng độ rộng một bin.
 */
public class HistogramWritable implements Writable {

    private long[] bins = new long[0];

    public HistogramWritable() {
    }

    public HistogramWritable(int numBins) {
        bins = new long[numBins];
    }

    public static HistogramWritable of(long[] bins) {
        HistogramWritable h = new HistogramWritable();
        h.bins = bins;
        return h;
    }

    public void clear(int numBins) {
        if (bins.length != numBins) {
            bins = new long[numBins];
        } else {
            java.util.Arrays.fill(bins, 0);
        }
    }

    public void add(HistogramWritable other) {
        if (bins.length != other.bins.length) {
            throw new IllegalStateException("Số bin không khớp");
        }
        for (int i = 0; i < bins.length; i++) {
            bins[i] += other.bins[i];
        }
    }

    public long[] getBins() {
        return bins;
    }

    public long total() {
        long t = 0;
        for (long b : bins) {
            t += b;
        }
        return t;
    }

    /**
     * Phân vị p (0..1). Bin i bao phủ [i*width, (i+1)*width); nội suy tuyến tính trong bin chứa phân vị.
     */
    public double percentile(double p, double width) {
        long n = total();
        if (n == 0) {
            return Double.NaN;
        }
        double target = p * n;
        long cum = 0;
        for (int i = 0; i < bins.length; i++) {
            if (bins[i] > 0 && cum + bins[i] >= target) {
                double frac = (target - cum) / bins[i];
                return (i + frac) * width;
            }
            cum += bins[i];
        }
        return bins.length * width;
    }

    /** Trung bình xấp xỉ, lấy tâm mỗi bin làm đại diện. */
    public double approxMean(double width) {
        long n = total();
        if (n == 0) {
            return Double.NaN;
        }
        double s = 0;
        for (int i = 0; i < bins.length; i++) {
            s += bins[i] * (i + 0.5) * width;
        }
        return s / n;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        // Phần lớn bin bằng 0 hoặc nhỏ: VLong (độ dài biến thiên) giúp giảm byte shuffle
        WritableUtils.writeVInt(out, bins.length);
        for (long b : bins) {
            WritableUtils.writeVLong(out, b);
        }
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        int n = WritableUtils.readVInt(in);
        if (bins.length != n) {
            bins = new long[n];
        }
        for (int i = 0; i < n; i++) {
            bins[i] = WritableUtils.readVLong(in);
        }
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < bins.length; i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append(bins[i]);
        }
        return sb.toString();
    }
}
