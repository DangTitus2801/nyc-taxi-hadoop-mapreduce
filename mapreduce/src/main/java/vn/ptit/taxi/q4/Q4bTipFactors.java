package vn.ptit.taxi.q4;

import java.io.IOException;

import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

import vn.ptit.taxi.common.Categories;
import vn.ptit.taxi.common.CleanTrip;
import vn.ptit.taxi.common.JobUtil;
import vn.ptit.taxi.common.MetricsWritable;
import vn.ptit.taxi.common.SumMetricsReducer;

/**
 * Q4b — Các YẾU TỐ ảnh hưởng tới tip, bằng TỔNG HỢP ĐA CHIỀU trong một lần đọc dữ liệu.
 *
 * Map: mỗi chuyến phát nhiều key dạng (yếu tố, giá trị), ví dụ ("hour","17"), ("distance","2-5"),
 *      ("pu_borough","Queens")... Một job cho ra kết quả của MỌI yếu tố thay vì chạy một job cho từng yếu tố.
 *
 *  - Yếu tố "payment" tính trên MỌI chuyến: cho thấy tip tiền mặt ≈ 0 là do không được ghi nhận (sai lệch đo lường).
 *  - Các yếu tố còn lại chỉ tính trên chuyến trả bằng thẻ có fare > 0.
 *  - Tip% bị chặn trên ở 100% khi tính trung bình để vài giá trị cực lớn không làm lệch kết quả (winsorize).
 *
 * value = [tip%, (tip%)², không tip (0/1), tiền tip, tiền cước]
 * Output: factor \t value \t trips \t ΣtipPct \t ΣtipPct² \t ΣzeroTip \t Σtip \t Σfare
 *   Python tính trung bình, khoảng tin cậy 95%, tỷ lệ không tip.
 */
public class Q4bTipFactors extends Configured implements Tool {

    public static class FactorMapper extends Mapper<LongWritable, Text, Text, MetricsWritable> {
        private final CleanTrip t = new CleanTrip();
        private final Text key = new Text();
        private final MetricsWritable val = new MetricsWritable(5);

        @Override
        protected void map(LongWritable k, Text line, Context ctx) throws IOException, InterruptedException {
            if (!t.parse(line.toString())) {
                return;
            }
            double pct = t.tipPctOfFare();
            double capped = pct < 0 ? 0 : Math.min(pct, 100.0);
            val.setSingle(capped, capped * capped, t.tip <= 0 ? 1 : 0, t.tip, t.fare);

            // Mọi phương thức thanh toán
            emit(ctx, "payment", Categories.paymentLabel(t.paymentType));
            emit(ctx, "source_all", t.source);

            if (!t.isCardPayment() || t.fare <= 0) {
                return;
            }
            // Chỉ chuyến trả bằng thẻ
            emit(ctx, "hour", String.valueOf(t.hour));
            emit(ctx, "day_type", t.dayType);
            emit(ctx, "band", t.band);
            emit(ctx, "distance", Categories.distanceBucket(t.distance));
            emit(ctx, "fare", Categories.fareBucket(t.fare));
            emit(ctx, "pu_borough", t.puBorough);
            emit(ctx, "do_borough", t.doBorough);
            emit(ctx, "airport", Categories.airportLabel(t.airport));
            emit(ctx, "passengers", Categories.passengerBucket(t.passengers));
            emit(ctx, "vendor", String.valueOf(t.vendor));
            emit(ctx, "period", t.period);
            emit(ctx, "source", t.source);
            emit(ctx, "ALL", "ALL");
        }

        private void emit(Context ctx, String factor, String value) throws IOException, InterruptedException {
            key.set(factor + "\t" + value);
            ctx.write(key, val);
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        JobUtil.requireArgs(args, 2, "q4b <input clean> <output>");
        Job job = JobUtil.newJob(getConf(), "Q4b-TipFactors", Q4bTipFactors.class);
        job.setMapperClass(FactorMapper.class);
        if (JobUtil.combinerEnabled(job.getConfiguration())) {
            job.setCombinerClass(SumMetricsReducer.class);
        }
        job.setReducerClass(SumMetricsReducer.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(MetricsWritable.class);
        JobUtil.setInput(job, args[0]);
        JobUtil.setOutput(job, args[1]);
        return JobUtil.runAndWait(job);
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Q4bTipFactors(), args));
    }
}
