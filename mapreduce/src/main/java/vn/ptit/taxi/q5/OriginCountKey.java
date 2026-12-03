package vn.ptit.taxi.q5;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

import org.apache.hadoop.io.WritableComparable;
import org.apache.hadoop.io.WritableComparator;
import org.apache.hadoop.mapreduce.Partitioner;

/**
 * Khóa ghép (khu vực đón, số chuyến) cho SECONDARY SORT ở Q5c.
 *
 * Mục tiêu: reducer nhận các điểm đến của một khu vực đón ĐÃ ĐƯỢC SẮP GIẢM DẦN theo số chuyến,
 * để chỉ cần lấy N giá trị đầu, không phải nạp hết vào bộ nhớ rồi tự sắp.
 *
 * Ba thành phần phối hợp:
 *  1. compareTo (sort comparator): sắp theo origin tăng dần, rồi count GIẢM dần.
 *  2. {@link OriginPartitioner}: chia reducer chỉ theo origin, để mọi bản ghi cùng origin về cùng reducer.
 *  3. {@link OriginGroupingComparator}: gom nhóm chỉ theo origin, để một lần gọi reduce() nhận mọi điểm đến của origin đó.
 */
public class OriginCountKey implements WritableComparable<OriginCountKey> {

    private int origin;
    private long count;

    public OriginCountKey() {
    }

    public void set(int origin, long count) {
        this.origin = origin;
        this.count = count;
    }

    public int getOrigin() {
        return origin;
    }

    public long getCount() {
        return count;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeInt(origin);
        out.writeLong(count);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        origin = in.readInt();
        count = in.readLong();
    }

    @Override
    public int compareTo(OriginCountKey o) {
        int c = Integer.compare(origin, o.origin);
        return c != 0 ? c : Long.compare(o.count, count); // count giảm dần
    }

    @Override
    public int hashCode() {
        return origin * 31 + Long.hashCode(count);
    }

    @Override
    public boolean equals(Object obj) {
        if (!(obj instanceof OriginCountKey)) {
            return false;
        }
        OriginCountKey o = (OriginCountKey) obj;
        return origin == o.origin && count == o.count;
    }

    @Override
    public String toString() {
        return origin + "\t" + count;
    }

    /** Chia reducer chỉ theo origin. */
    public static class OriginPartitioner<V> extends Partitioner<OriginCountKey, V> {
        @Override
        public int getPartition(OriginCountKey key, V value, int numPartitions) {
            return (key.origin & Integer.MAX_VALUE) % numPartitions;
        }
    }

    /** Gom nhóm chỉ theo origin (bỏ qua count). */
    public static class OriginGroupingComparator extends WritableComparator {
        public OriginGroupingComparator() {
            super(OriginCountKey.class, true);
        }

        @Override
        @SuppressWarnings("rawtypes")
        public int compare(WritableComparable a, WritableComparable b) {
            return Integer.compare(((OriginCountKey) a).origin, ((OriginCountKey) b).origin);
        }
    }
}
