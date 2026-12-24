"""Grafana SQL sorgularını ClickHouse üzerinde salt okunur olarak çalıştır."""
import argparse
import itertools
import json
import os
import urllib.error
import urllib.request
from pathlib import Path

DASHBOARDS = Path(__file__).resolve().parent / "grafana/provisioning/dashboards"


def render(sql, scenario, seed):
    sql = sql.replace("$" + "{scenario}", scenario).replace("$" + "{seed}", str(seed))
    for name in ("window_end", "event_time"):
        sql = sql.replace(f"$__timeFilter({name})", f"{name} BETWEEN now()-INTERVAL 7 DAY AND now()")
    if "$" in sql:
        raise ValueError("Çözümlenmemiş Grafana değişkeni")
    return sql


def query(sql):
    url = os.getenv("CLICKHOUSE_URL", "http://127.0.0.1:8123").rstrip("/")
    with urllib.request.urlopen(url + "/?readonly=1&default_format=JSON",
                                data=sql.encode("utf-8"), timeout=20) as response:
        return json.load(response)["data"]


def check(require_pairs=False):
    total = 0
    for filename in ("traffic_dashboard.json", "comparison_dashboard.json"):
        board = json.loads((DASHBOARDS / filename).read_text(encoding="utf-8"))
        paired = board["uid"] == "adaptive-traffic-compare"
        cases = [("S2", 42)]
        if paired:
            options = {entry["name"]: [x["value"] for x in entry["options"]]
                       for entry in board["templating"]["list"]}
            cases = itertools.product(options["scenario"], options["seed"])
        for scenario, seed in cases:
            for panel in board["panels"]:
                for target in panel["targets"]:
                    label = f"{filename} / {panel['id']} / {scenario} / {seed}"
                    try:
                        rows = query(render(target["rawSql"], scenario, seed))
                    except urllib.error.HTTPError as exc:
                        raise RuntimeError(f"{label} — {exc.read().decode('utf-8', 'replace')[:600]}") from exc
                    if paired and require_pairs:
                        if panel["id"] in (1, 6):
                            if {r["Mod"] for r in rows} != {"fixed", "adaptive"}:
                                raise ValueError(f"{label} — iki mod da gerekli")
                        elif {r["Kavsak"] for r in rows} != {"K1", "K2", "K3"}:
                            raise ValueError(f"{label} — kavşak eksik")
                        if panel["id"] == 1 and any(int(r["Pencere"]) != 180 or int(r["Kayit"]) != 10800
                                                    for r in rows):
                            raise ValueError(f"{label} — son koşu eksik veya devam ediyor")
                    total += 1
    print(f"{total} Grafana sorgusu başarıyla çalıştı.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--require-pairs", action="store_true",
                        help="Varsayılan 18 koşunun iki modunu ve pencere sayılarını da doğrula.")
    check(parser.parse_args().require_pairs)
