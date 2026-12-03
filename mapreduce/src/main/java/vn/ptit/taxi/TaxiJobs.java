package vn.ptit.taxi;

import org.apache.hadoop.util.ProgramDriver;

import vn.ptit.taxi.etl.EtlJob;
import vn.ptit.taxi.q1.Q1aHourlyDemand;
import vn.ptit.taxi.q1.Q1bWeeklyProfile;
import vn.ptit.taxi.q1.Q1cDailyAnomaly;
import vn.ptit.taxi.q2.Q2aZoneEconomics;
import vn.ptit.taxi.q2.Q2bRevenueConcentration;
import vn.ptit.taxi.q3.Q3aSpeedProfile;
import vn.ptit.taxi.q3.Q3bTravelTimeReliability;
import vn.ptit.taxi.q4.Q4aTipDistribution;
import vn.ptit.taxi.q4.Q4bTipFactors;
import vn.ptit.taxi.q5.Q5aOdMatrix;
import vn.ptit.taxi.q5.Q5bTopRoutes;
import vn.ptit.taxi.q5.Q5cTopDestinations;
import vn.ptit.taxi.q5.Q5dNetFlow;
import vn.ptit.taxi.q6.Q6aCbdZones;
import vn.ptit.taxi.q6.Q6bPeriodStats;
import vn.ptit.taxi.q6.Q6cZoneChangeJoin;

/**
 * Điểm vào duy nhất của jar: hadoop jar taxi-analytics.jar <tên-job> [-Dkey=value ...] <tham số>
 * Chạy không tham số để xem danh sách job.
 */
public final class TaxiJobs {

    private TaxiJobs() {
    }

    public static void main(String[] args) throws Throwable {
        ProgramDriver pd = new ProgramDriver();
        pd.addClass("etl", EtlJob.class, "Job 0: làm sạch dữ liệu, gắn borough, thống kê chất lượng");
        pd.addClass("q1a", Q1aHourlyDemand.class, "Q1a: số chuyến theo (ngày, giờ)");
        pd.addClass("q1b", Q1bWeeklyProfile.class, "Q1b: hồ sơ nhu cầu (thứ, giờ) và độ ổn định");
        pd.addClass("q1c", Q1cDailyAnomaly.class, "Q1c: phát hiện ngày bất thường");
        pd.addClass("q2a", Q2aZoneEconomics.class, "Q2a: hiệu quả kinh tế theo zone × khung giờ");
        pd.addClass("q2b", Q2bRevenueConcentration.class, "Q2b: mức tập trung doanh thu (Lorenz, Gini)");
        pd.addClass("q3a", Q3aSpeedProfile.class, "Q3a: phân vị tốc độ theo borough × giờ");
        pd.addClass("q3b", Q3bTravelTimeReliability.class, "Q3b: độ tin cậy thời gian di chuyển");
        pd.addClass("q4a", Q4aTipDistribution.class, "Q4a: phân phối tỷ lệ tip");
        pd.addClass("q4b", Q4bTipFactors.class, "Q4b: các yếu tố ảnh hưởng tip");
        pd.addClass("q5a", Q5aOdMatrix.class, "Q5a: ma trận đi–đến");
        pd.addClass("q5b", Q5bTopRoutes.class, "Q5b: top-N tuyến đông nhất");
        pd.addClass("q5c", Q5cTopDestinations.class, "Q5c: top-N điểm đến mỗi zone (secondary sort)");
        pd.addClass("q5d", Q5dNetFlow.class, "Q5d: luồng ròng theo zone × khung giờ");
        pd.addClass("q6a", Q6aCbdZones.class, "Q6a: suy ra danh sách zone CBD từ dữ liệu");
        pd.addClass("q6b", Q6bPeriodStats.class, "Q6b: thống kê CBD/ngoài CBD theo giai đoạn");
        pd.addClass("q6c", Q6cZoneChangeJoin.class, "Q6c: thay đổi từng zone giữa hai giai đoạn (reduce-side join)");
        System.exit(pd.run(args));
    }
}
