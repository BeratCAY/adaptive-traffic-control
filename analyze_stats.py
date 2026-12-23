"""Sabit ve adaptif koşular için eşleştirilmiş istatistiksel analiz (t-testi, %95 GA).

Sadece Python standart kütüphanesini kullanır. Mevcut deney veya doğrulama
betiklerini değiştirmez.

Kullanım:
    python analyze_stats.py
    python analyze_stats.py report_results/current/run_details.csv --output report_results/statistical_analysis.md
"""
from __future__ import annotations

import argparse
import csv
import math
import statistics
from pathlib import Path

DEFAULT_INPUT = Path("report_results/current/run_details.csv")

# (csv_column, display_label, lower_is_better)
METRICS = (
    ("avg_travel_time_sec", "Seyahat (sn)", True),
    ("ch_avg_queue", "Kuyruk (araç)", True),
    ("ch_avg_wait", "Bekleme (sn)", True),
    ("throughput_total", "Throughput", False),
    ("ch_avg_speed", "Hız (m/s)", False),
    ("stop_count_total", "Duruş Sayısı", True),
    ("ch_avg_occ", "Doluluk", True),
)

# İki yönlü alpha=0.05 (%95 güven aralığı) için Student-t kritik değerleri (df = 1..30).
T_CRIT_95 = {
    1: 12.706205, 2: 4.302653, 3: 3.182446, 4: 2.776445, 5: 2.570582,
    6: 2.446912, 7: 2.364624, 8: 2.306004, 9: 2.262157, 10: 2.228139,
    11: 2.200985, 12: 2.178813, 13: 2.160369, 14: 2.144787, 15: 2.131450,
    16: 2.119905, 17: 2.109816, 18: 2.100922, 19: 2.093024, 20: 2.085963,
    21: 2.079614, 22: 2.073873, 23: 2.068658, 24: 2.063899, 25: 2.059539,
    26: 2.055529, 27: 2.051831, 28: 2.048407, 29: 2.045230, 30: 2.042272,
}


def t_critical_95(df: int) -> float:
    """%95 iki yönlü güven aralığı için Student-t kritik değerini döndürür."""
    if df < 1:
        raise ValueError("Serbestlik derecesi en az 1 olmalıdır.")
    if df in T_CRIT_95:
        return T_CRIT_95[df]
    # Büyük df için normal yaklaşım (z_0.975) + birinci derece düzeltme
    return 1.959964 + 2.372 / df


def _betacf(a: float, b: float, x: float) -> float:
    """Regularized incomplete beta function için Lentz sürekli kesir yaklaşımı."""
    max_iter = 200
    eps = 3.0e-12
    fpmin = 1.0e-30

    qab = a + b
    qap = a + 1.0
    qam = a - 1.0
    c = 1.0
    d = 1.0 - qab * x / qap
    if abs(d) < fpmin:
        d = fpmin
    d = 1.0 / d
    h = d

    for m in range(1, max_iter + 1):
        m2 = 2 * m
        aa = m * (b - m) * x / ((qam + m2) * (a + m2))
        d = 1.0 + aa * d
        if abs(d) < fpmin:
            d = fpmin
        c = 1.0 + aa / c
        if abs(c) < fpmin:
            c = fpmin
        d = 1.0 / d
        h *= d * c

        aa = -(a + m) * (qab + m) * x / ((a + m2) * (qap + m2))
        d = 1.0 + aa * d
        if abs(d) < fpmin:
            d = fpmin
        c = 1.0 + aa / c
        if abs(c) < fpmin:
            c = fpmin
        d = 1.0 / d
        delta = d * c
        h *= delta
        if abs(delta - 1.0) < eps:
            break
    return h


def regularized_incomplete_beta(a: float, b: float, x: float) -> float:
    """I_x(a, b) değerini döndürür (0 <= x <= 1)."""
    if x <= 0.0:
        return 0.0
    if x >= 1.0:
        return 1.0
    bt = math.exp(
        math.lgamma(a + b)
        - math.lgamma(a)
        - math.lgamma(b)
        + a * math.log(x)
        + b * math.log(1.0 - x)
    )
    if x < (a + 1.0) / (a + b + 2.0):
        return bt * _betacf(a, b, x) / a
    return 1.0 - bt * _betacf(b, a, 1.0 - x) / b


def paired_ttest(fixed_vals: list[float], adaptive_vals: list[float]) -> dict:
    """Eşleştirilmiş (adaptive - fixed) farklar için iki yönlü Student t-testi."""
    if len(fixed_vals) != len(adaptive_vals) or len(fixed_vals) < 2:
        raise ValueError("Eşleştirilmiş t-testi için en az 2 eşleşmiş gözlem gerekir.")

    n = len(fixed_vals)
    diffs = [a - f for f, a in zip(fixed_vals, adaptive_vals)]
    mean_fixed = statistics.mean(fixed_vals)
    mean_adaptive = statistics.mean(adaptive_vals)
    mean_diff = statistics.mean(diffs)
    sd_diff = statistics.stdev(diffs)
    df = n - 1
    t_crit = t_critical_95(df)

    if sd_diff == 0.0:
        se = 0.0
        t_stat = 0.0 if mean_diff == 0.0 else math.copysign(math.inf, mean_diff)
        p_value = 1.0 if mean_diff == 0.0 else 0.0
        cohen_dz = 0.0 if mean_diff == 0.0 else math.copysign(math.inf, mean_diff)
    else:
        se = sd_diff / math.sqrt(n)
        t_stat = mean_diff / se
        x = df / (df + t_stat * t_stat)
        p_value = regularized_incomplete_beta(df / 2.0, 0.5, x)
        cohen_dz = mean_diff / sd_diff

    half_width = t_crit * se
    return {
        "n": n,
        "df": df,
        "mean_fixed": mean_fixed,
        "mean_adaptive": mean_adaptive,
        "mean_diff": mean_diff,
        "sd_diff": sd_diff,
        "ci95_low": mean_diff - half_width,
        "ci95_high": mean_diff + half_width,
        "t_stat": t_stat,
        "p_value": p_value,
        "cohen_dz": cohen_dz,
    }


def resolve_csv_path(target: Path) -> Path:
    if target.is_dir():
        return target / "run_details.csv"
    return target


def load_paired_rows(csv_path: Path) -> dict[str, dict[int, dict[str, dict[str, str]]]]:
    """CSV satırlarını scenario -> seed -> control_mode -> row şeklinde gruplar."""
    grouped: dict[str, dict[int, dict[str, dict[str, str]]]] = {}
    with csv_path.open(encoding="utf-8", newline="") as f:
        for row in csv.DictReader(f):
            scenario = row["scenario"].strip()
            mode = row["control_mode"].strip().lower()
            if mode not in ("fixed", "adaptive"):
                continue
            seed = int(row["seed"])
            grouped.setdefault(scenario, {}).setdefault(seed, {})[mode] = row
    return grouped


def analyze_csv(csv_path: Path) -> list[dict]:
    grouped = load_paired_rows(csv_path)
    results = []
    for scenario in sorted(grouped):
        seeds = sorted(
            s for s, modes in grouped[scenario].items()
            if "fixed" in modes and "adaptive" in modes
        )
        if len(seeds) < 2:
            continue
        for col, label, lower_is_better in METRICS:
            fixed_vals = [float(grouped[scenario][s]["fixed"][col]) for s in seeds]
            adaptive_vals = [float(grouped[scenario][s]["adaptive"][col]) for s in seeds]
            stat = paired_ttest(fixed_vals, adaptive_vals)
            base = stat["mean_fixed"]
            if base != 0:
                raw_pct = ((stat["mean_adaptive"] - base) / base) * 100.0
                improvement_pct = -raw_pct if lower_is_better else raw_pct
            else:
                improvement_pct = 0.0
            stat.update(
                scenario=scenario,
                column=col,
                metric=label,
                lower_is_better=lower_is_better,
                improvement_pct=improvement_pct,
            )
            results.append(stat)
    return results


def format_p(p: float) -> str:
    if p < 0.001:
        return "<0.001"
    return f"{p:.4f}"


def render_markdown(results: list[dict], source: Path) -> str:
    lines = [
        "# İstatistiksel Anlamlılık ve %95 Güven Aralığı Analizi",
        "",
        f"Kaynak veri: `{source.as_posix()}`",
        "",
        "Eşleştirilmiş fark tanımı: `Δ = adaptif − sabit`. `p < 0,05` ise iki kontrol modu arasındaki fark %95 güven düzeyinde istatistiksel olarak anlamlıdır.",
        "",
        "| Senaryo | Metrik | n | Sabit Ort. | Adaptif Ort. | Ort. Fark (Δ) | %95 GA [Alt, Üst] | t | p-değeri | Cohen d_z | İyileşme (%) |",
        "| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |",
    ]
    for r in results:
        sig = " *" if r["p_value"] < 0.05 else ""
        t_str = f"{r['t_stat']:.2f}" if math.isfinite(r["t_stat"]) else "∞"
        dz_str = f"{r['cohen_dz']:.2f}" if math.isfinite(r["cohen_dz"]) else "∞"
        lines.append(
            f"| {r['scenario']} | {r['metric']} | {r['n']} | "
            f"{r['mean_fixed']:.2f} | {r['mean_adaptive']:.2f} | "
            f"{r['mean_diff']:+.2f} | [{r['ci95_low']:+.2f}, {r['ci95_high']:+.2f}] | "
            f"{t_str} | {format_p(r['p_value'])}{sig} | {dz_str} | {r['improvement_pct']:+.1f}% |"
        )
    lines.extend([
        "",
        "> **Not:** `*` işareti `p < 0,05` anlamlılık düzeyini gösterir. Küçük örneklem boyutlarında (`n = 3`) Student-t güven aralıkları geniştir ve yorumlanırken etki büyüklüğü (`Cohen d_z`) ile birlikte değerlendirilmelidir.",
        "",
    ])
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "path",
        nargs="?",
        default=str(DEFAULT_INPUT),
        help="run_details.csv yolu veya deney klasörü (varsayılan: report_results/current/run_details.csv)",
    )
    parser.add_argument(
        "--output",
        help="Sonucu Markdown dosyasına yaz (örn: report_results/statistical_analysis.md)",
    )
    args = parser.parse_args()

    csv_path = resolve_csv_path(Path(args.path))
    if not csv_path.exists():
        raise FileNotFoundError(f"Bulunamadı: {csv_path}")

    results = analyze_csv(csv_path)
    md = render_markdown(results, csv_path)
    print(md)
    if args.output:
        out_path = Path(args.output)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(md, encoding="utf-8")
        print(f"[OK] Markdown raporu yazildi: {out_path}")


if __name__ == "__main__":
    main()
