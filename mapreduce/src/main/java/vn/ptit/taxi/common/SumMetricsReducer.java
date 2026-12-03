package vn.ptit.taxi.common;

import java.io.IOException;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/**
 * Cộng dồn các {@link MetricsWritable} cùng key.
 * Dùng được cho cả Combiner (chạy cục bộ sau map) lẫn Reducer, vì phép cộng có tính kết hợp.
 */
public class SumMetricsReducer extends Reducer<Text, MetricsWritable, Text, MetricsWritable> {

    private final MetricsWritable total = new MetricsWritable();

    @Override
    protected void reduce(Text key, Iterable<MetricsWritable> values, Context ctx)
            throws IOException, InterruptedException {
        boolean first = true;
        for (MetricsWritable v : values) {
            if (first) {
                total.clear(v.size());
                first = false;
            }
            total.add(v);
        }
        ctx.write(key, total);
    }
}
