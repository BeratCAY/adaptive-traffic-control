"""Mevcut raporu koruyarak sabit, yalnız plan ve adaptif kontrolü karşılaştır."""
import argparse
import csv
import datetime as dt
import statistics
import time
from pathlib import Path

from run_experiments import load_experiment_config, prepare, run_case

BASE_SEEDS = [42, 101, 2026]
EXTRA_SEEDS = [7, 13, 21, 99, 123, 256, 314, 512, 777, 1000, 1337, 2025, 4096]
REPORT_DIR = Path("report_results")
OUT_DIR = Path("report_results_overnight")
RAW_CSV = OUT_DIR / "overnight_raw.csv"
SUMMARY_MD = OUT_DIR / "overnight_summary.md"
SUMMARY_CSV = OUT_DIR / "overnight_summary.csv"
ERR_LOG = OUT_DIR / "overnight_errors.log"
EXPECTED_BASE_RUNS = 18
POLL_INTERVAL_SEC = 30
EST_RUN_MINUTES = 4.5
MODES = ("fixed", "plan_only", "adaptive")


def log_msg(msg: str) -> None:
    ts = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{ts}] {msg}", flush=True)


def log_error(msg: str) -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    ts = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    with open(ERR_LOG, "a", encoding="utf-8") as f:
        f.write(f"[{ts}] {msg}\n")
    log_msg(f"HATA: {msg}")


def parse_until_time(until_str: str, buffer_min: int) -> dt.datetime:
    now = dt.datetime.now()
    hh, mm = map(int, until_str.split(":"))
    target = now.replace(hour=hh, minute=mm, second=0, microsecond=0)
    if target <= now:
        target += dt.timedelta(days=1)
    return target - dt.timedelta(minutes=buffer_min)


def count_base_runs() -> int:
    details = REPORT_DIR / "run_details.csv"
    if not details.exists():
        return 0
    try:
        with open(details, "r", encoding="utf-8") as f:
            rows = list(csv.reader(f))
        return max(0, len(rows) - 1)
    except Exception:
        return 0


def wait_for_base_experiments(deadline) -> None:
    summary_csv = REPORT_DIR / "experiment_summary.csv"
    while True:
        n = count_base_runs()
        if n >= EXPECTED_BASE_RUNS and summary_csv.exists():
            log_msg(f"Temel {n} koşu ve experiment_summary.csv hazır.")
            break
        if dt.datetime.now() >= deadline:
            raise TimeoutError("Temel koşular tamamlanmadan süre doldu.")
        log_msg(f"Mevcut koşular bekleniyor ({n}/{EXPECTED_BASE_RUNS})...")
        time.sleep(POLL_INTERVAL_SEC)


def completed_rows():
    if not RAW_CSV.exists():
        return {}
    with RAW_CSV.open(encoding="utf-8", newline="") as f:
        return {(int(r["seed"]), r["mode"], r["rep"]): r for r in csv.DictReader(f)
                if r["status"] == "ok" and r["note"].startswith("run_id=") and r["avg_delay_s"]}


def record(seed, mode, scenario, elapsed, metrics, events, run_id):
    # Eski CSV'deki rep 1/2/3 sırasıyla S1/S2/S3'tür. Başarısız eski girdiler dışarıda kalır.
    fields = ["timestamp", "seed", "mode", "rep", "db_name", "duration_s",
              "avg_delay_s", "e2e_anomalies_gt15s", "status", "note"]
    row = [dt.datetime.now().isoformat(timespec="seconds"), seed, mode, scenario[1:], "traffic_db",
           round(elapsed, 2), metrics["avg_wait"], sum(e["e2e_latency_ms"] > 15000 for e in events),
           "ok", f"run_id={run_id}"]
    with RAW_CSV.open("a", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        if not f.tell():
            w.writerow(fields)
        w.writerow(row)


def generate_summary():
    rows = completed_rows()
    lines = ["# Ek deneyler", "", "Her satırda bir senaryo ve kontrol modu için tohum ortalaması yer alır.",
             "", "| Senaryo | Mod | Tohum sayısı | Ortalama bekleme (sn) | Std. sapma (sn) |",
             "|---|---|---:|---:|---:|"]
    with SUMMARY_CSV.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["scenario", "mode", "n", "mean_wait_s", "std_wait_s"])
        for sc in ("S1", "S2", "S3"):
            for mode in MODES:
                values = [float(r["avg_delay_s"]) for (_, m, rep), r in rows.items()
                          if m == mode and rep == sc[1:]]
                if not values:
                    continue
                data = [sc, mode, len(values), round(statistics.mean(values), 3),
                        round(statistics.stdev(values), 3) if len(values) > 1 else "-"]
                lines.append("| " + " | ".join(map(str, data)) + " |")
                writer.writerow(data)
    SUMMARY_MD.write_text("\n".join(lines) + "\n", encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--until", default="10:00", help="Yeni koşu başlatma sınırı (SS:DD)")
    parser.add_argument("--buffer-min", type=int, default=12)
    parser.add_argument("--skip-wait", action="store_true")
    parser.add_argument("--dry-run", action="store_true", help="Dosya yazmadan olası koşuları listele")
    args = parser.parse_args()
    cfg = load_experiment_config()
    deadline = parse_until_time(args.until, args.buffer_min)
    if not args.skip_wait and not args.dry_run:
        wait_for_base_experiments(deadline)
    done = completed_rows()
    prepared = False
    for seed in BASE_SEEDS + EXTRA_SEEDS:
        modes = ("plan_only",) if seed in BASE_SEEDS else MODES
        pending = [(sc, mode) for sc in cfg["experiment"]["scenarios"] for mode in modes
                   if (seed, mode, sc[1:]) not in done]
        if args.dry_run:
            for sc, mode in pending:
                print(sc, mode, seed)
            continue
        if dt.datetime.now() + dt.timedelta(minutes=len(pending) * EST_RUN_MINUTES) > deadline:
            break
        for sc, mode in pending:
            if dt.datetime.now() >= deadline:
                return
            if not prepared:
                OUT_DIR.mkdir(parents=True, exist_ok=True)
                prepare()
                prepared = True
            for attempt in (1, 2):
                start = time.monotonic()
                try:
                    summary, metrics, events = run_case(cfg, sc, mode, seed)
                except Exception as exc:
                    log_error(f"{sc} {mode} seed={seed} deneme={attempt}: {exc}")
                    if attempt == 2:
                        raise
                    continue
                record(seed, mode, sc, time.monotonic()-start, metrics, events, summary["run_id"])
                generate_summary()
                break


if __name__ == "__main__":
    main()
