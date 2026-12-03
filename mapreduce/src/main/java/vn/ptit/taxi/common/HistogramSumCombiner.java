package vn.ptit.taxi.common;

import java.io.IOException;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/** Combiner cộng các histogram cùng key (Q3). Reducer thật sẽ cộng tiếp rồi tính phân vị. */
public class HistogramSumCombiner extends Reducer<Text, HistogramWritable, Text, HistogramWritable> {

    private final HistogramWritable total = new HistogramWritable();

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
        ctx.write(key, total);
    }
}
