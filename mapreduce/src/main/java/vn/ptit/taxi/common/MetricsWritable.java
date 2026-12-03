package vn.ptit.taxi.common;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

import org.apache.hadoop.io.Writable;

/**
 * Giá trị trung gian dạng "thống kê đủ" (sufficient statistics): một bộ đếm và một mảng tổng.
 *
 * Ví dụ: count = số chuyến, sums = [Σdoanh thu, Σthời gian, Σquãng đường, Σdoanh thu²].
 * Vì phép cộng có tính giao hoán và kết hợp, cùng một reducer ({@link SumMetricsReducer}) dùng được
 * làm COMBINER, giảm mạnh lượng dữ liệu shuffle. Từ count, Σx, Σx² tính được trung bình, phương sai,
 * khoảng tin cậy mà không cần đọc lại dữ liệu gốc.
 *
 * Khi ghi ra file text: "count \t sum0 \t sum1 ...".
 */
public class MetricsWritable implements Writable {

    private long count;
    private double[] sums = new double[0];

    public MetricsWritable() {
    }

    public MetricsWritable(int size) {
        sums = new double[size];
    }

    /** Đặt giá trị cho một bản ghi đơn lẻ (count = 1). */
    public MetricsWritable setSingle(double... values) {
        return set(1, values);
    }

    public MetricsWritable set(long count, double... values) {
        this.count = count;
        if (sums.length != values.length) {
            sums = new double[values.length];
        }
        System.arraycopy(values, 0, sums, 0, values.length);
        return this;
    }

    public void clear(int size) {
        count = 0;
        if (sums.length != size) {
            sums = new double[size];
        } else {
            java.util.Arrays.fill(sums, 0);
        }
    }

    public void add(MetricsWritable other) {
        if (sums.length != other.sums.length) {
            if (count == 0) {
                sums = new double[other.sums.length];
            } else {
                throw new IllegalStateException("Kích thước mảng tổng không khớp");
            }
        }
        count += other.count;
        for (int i = 0; i < sums.length; i++) {
            sums[i] += other.sums[i];
        }
    }

    public long getCount() {
        return count;
    }

    public double getSum(int i) {
        return sums[i];
    }

    public int size() {
        return sums.length;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeLong(count);
        out.writeInt(sums.length);
        for (double s : sums) {
            out.writeDouble(s);
        }
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        count = in.readLong();
        int n = in.readInt();
        if (sums.length != n) {
            sums = new double[n];
        }
        for (int i = 0; i < n; i++) {
            sums[i] = in.readDouble();
        }
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder().append(count);
        for (double s : sums) {
            sb.append('\t').append(Math.round(s * 10000.0) / 10000.0);
        }
        return sb.toString();
    }
}
