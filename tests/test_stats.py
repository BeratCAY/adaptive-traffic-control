import math
import unittest
from pathlib import Path

import analyze_stats


class StatsTests(unittest.TestCase):
    def test_t_critical_95_known_values(self):
        self.assertAlmostEqual(analyze_stats.t_critical_95(2), 4.302653, places=5)
        self.assertAlmostEqual(analyze_stats.t_critical_95(10), 2.228139, places=5)
        self.assertGreater(analyze_stats.t_critical_95(60), 1.95)
        self.assertLess(analyze_stats.t_critical_95(60), 2.05)

    def test_paired_ttest_known_difference(self):
        fixed = [10.0, 12.0, 14.0, 16.0]
        adaptive = [8.0, 9.0, 12.0, 13.0]
        res = analyze_stats.paired_ttest(fixed, adaptive)
        self.assertEqual(res["n"], 4)
        self.assertEqual(res["df"], 3)
        self.assertAlmostEqual(res["mean_diff"], -2.5, places=6)
        self.assertLess(res["ci95_low"], res["mean_diff"])
        self.assertGreater(res["ci95_high"], res["mean_diff"])
        self.assertLess(res["p_value"], 0.01)

    def test_paired_ttest_zero_variance(self):
        res = analyze_stats.paired_ttest([5.0, 5.0, 5.0], [5.0, 5.0, 5.0])
        self.assertEqual(res["mean_diff"], 0.0)
        self.assertEqual(res["p_value"], 1.0)
        res_shift = analyze_stats.paired_ttest([5.0, 5.0, 5.0], [3.0, 3.0, 3.0])
        self.assertEqual(res_shift["mean_diff"], -2.0)
        self.assertTrue(math.isinf(res_shift["t_stat"]))
        self.assertEqual(res_shift["p_value"], 0.0)

    def test_analyze_current_archive(self):
        csv_path = Path("report_results/current/run_details.csv")
        if not csv_path.exists():
            self.skipTest("Arşiv CSV bulunamadı")
        results = analyze_stats.analyze_csv(csv_path)
        self.assertEqual(len(results), 3 * len(analyze_stats.METRICS))
        s2_travel = next(
            r for r in results if r["scenario"] == "S2" and r["column"] == "avg_travel_time_sec"
        )
        self.assertEqual(s2_travel["n"], 3)
        self.assertAlmostEqual(s2_travel["mean_fixed"], 311.15, places=2)
        self.assertAlmostEqual(s2_travel["mean_adaptive"], 191.08, places=2)
        self.assertAlmostEqual(s2_travel["improvement_pct"], 38.6, places=1)
        md = analyze_stats.render_markdown(results, csv_path)
        self.assertIn("İstatistiksel Anlamlılık", md)
        self.assertIn("S2", md)


if __name__ == "__main__":
    unittest.main()
