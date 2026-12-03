package vn.ptit.taxi.q4;

import java.io.IOException;

import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.reduce.LongSumReducer;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

import vn.ptit.taxi.common.CleanTrip;
import vn.ptit.taxi.common.JobUtil;

/**
 * Q4a — Phân phối tỷ lệ tip (%) để kiểm tra HIỆU ỨNG NEO vào các mức gợi ý trên màn hình thanh toán.
 *
 * Chỉ dùng chuyến thanh toán bằng thẻ: tip tiền mặt không được ghi nhận trong dữ liệu TLC.
 * Không biết màn hình tính % trên cơ sở nào, nên tính trên HAI cơ sở rồi so xem cơ sở nào cho đỉnh nhọn hơn:
 *   FARE   : tip / tiền cước
 *   PRETIP : tip / (tổng tiền - tip), tức là gồm cả phụ phí
 *
 * Map   : (cơ sở, bin 0.1%) -> 1. Tip > 100% gộp vào bin 1000.
 * Combine/Reduce: LongSumReducer có sẵn của Hadoop.
 *
 * Output: base \t bin \t count   (tỷ lệ % = bin / 10)
 */
public class Q4aTipDistribution extends Configured implements Tool {

    static final int MAX_BIN = 1000;

    public static class TipMapper extends Mapper<LongWritable, Text, Text, LongWritable> {
        private static final LongWritable ONE = new LongWritable(1);
        private final CleanTrip t = new CleanTrip();
        private final Text key = new Text();

        @Override
        protected void map(LongWritable k, Text line, Context ctx) throws IOException, InterruptedException {
            if (!t.parse(line.toString()) || !t.isCardPayment() || t.tip < 0) {
                return;
            }
            emit("FARE", t.tipPctOfFare(), ctx);
            emit("PRETIP", t.tipPctOfPreTipTotal(), ctx);
        }

        private void emit(String base, double pct, Context ctx) throws IOException, InterruptedException {
            if (pct < 0) {
                return;
            }
            int bin = (int) Math.min(Math.round(pct * 10), MAX_BIN);
            key.set(base + "\t" + bin);
            ctx.write(key, ONE);
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        JobUtil.requireArgs(args, 2, "q4a <input clean> <output>");
        Job job = JobUtil.newJob(getConf(), "Q4a-TipDistribution", Q4aTipDistribution.class);
        job.setMapperClass(TipMapper.class);
        if (JobUtil.combinerEnabled(job.getConfiguration())) {
            job.setCombinerClass(LongSumReducer.class);
        }
        job.setReducerClass(LongSumReducer.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(LongWritable.class);
        JobUtil.setInput(job, args[0]);
        JobUtil.setOutput(job, args[1]);
        return JobUtil.runAndWait(job);
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Q4aTipDistribution(), args));
    }
}
