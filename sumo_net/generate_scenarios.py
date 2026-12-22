import argparse
import json
import os
import random
import yaml
import sumolib
from pathlib import Path


def load_config(config_path="config/config.yaml"):
    with open(config_path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def build_valid_routes(net, entry_edges, exit_edges):
    valid_pairs = []
    for src_id in entry_edges:
        src_edge = net.getEdge(src_id)
        for dst_id in exit_edges:
            if src_id == dst_id:
                continue
            dst_edge = net.getEdge(dst_id)
            path, _ = net.getShortestPath(src_edge, dst_edge)
            if path and len(path) >= 2:
                valid_pairs.append([e.getID() for e in path])
    if not valid_pairs:
        raise RuntimeError("Ag uzerinde gecerli giris-cikis rotasi bulunamadi.")
    return valid_pairs


def generate_scenario_files(scenario_name, seed, out_dir=None):
    cfg = load_config(os.getenv("CONFIG_PATH", "config/config.yaml"))
    sim = cfg["simulation"]
    out_dir = out_dir or sim["generated_dir"]
    sc_cfg = cfg["scenarios"][scenario_name]
    duration = cfg["simulation"]["duration_sec"]
    net_file = cfg["map"]["net_file"]
    meta_file = cfg["map"]["metadata_file"]

    with open(meta_file, "r", encoding="utf-8") as f:
        metadata = json.load(f)

    net = sumolib.net.readNet(net_file)
    valid_routes = build_valid_routes(net, metadata["entry_edges"], metadata["exit_edges"])

    # Arter ve yan yol ayrımı için rotadaki kenar sayısını kullan.
    valid_routes.sort(key=len, reverse=True)
    arterial_routes = valid_routes[: max(1, len(valid_routes) // 2)]
    side_routes = valid_routes[max(1, len(valid_routes) // 2):] or arterial_routes

    rng = random.Random(seed)
    vehicles = []
    veh_idx = 0

    for t in range(0, duration):
        rate_per_hour = sc_cfg["base_vehicles_per_hour"]
        in_surge = sc_cfg["surge_start_sec"] <= t <= sc_cfg["surge_end_sec"]
        if in_surge:
            rate_per_hour *= sc_cfg["surge_multiplier"]

        prob_per_sec = rate_per_hour / 3600.0
        if rng.random() < prob_per_sec:
            # S2'de ana arter agirlikli, S3'te yan yol katilimi yuksek
            if in_surge and sc_cfg.get("side_route_bias", 0) and rng.random() < sc_cfg["side_route_bias"]:
                route_edges = rng.choice(side_routes)
            elif rng.random() < sim["arterial_route_probability"]:
                route_edges = rng.choice(arterial_routes)
            else:
                route_edges = rng.choice(side_routes)

            vehicles.append((t, f"veh_{scenario_name}_{veh_idx}", route_edges))
            veh_idx += 1

    os.makedirs(out_dir, exist_ok=True)
    rou_path = os.path.join(out_dir, f"{scenario_name}_seed{seed}.rou.xml")
    with open(rou_path, "w", encoding="utf-8") as f:
        f.write('<?xml version="1.0" encoding="UTF-8"?>\n')
        f.write('<routes>\n')
        f.write('  <vType id="car" accel="2.6" decel="4.5" sigma="0.5" length="4.5" minGap="2.5" maxSpeed="13.89"/>\n')
        for depart, vid, edges in vehicles:
            edge_str = " ".join(edges)
            f.write(f'  <vehicle id="{vid}" type="car" depart="{depart:.1f}" departLane="best" departSpeed="max">\n')
            f.write(f'    <route edges="{edge_str}"/>\n')
            f.write('  </vehicle>\n')
        f.write('</routes>\n')

    # S3 Bozulma Senaryosu: K2 kavsaginin en cok seritli giris yolunda 1 seridi kapat
    add_files_line = ""
    if sc_cfg.get("disruption_enabled", False):
        target = sc_cfg["disruption_intersection"]
        incoming = metadata["intersections"][target]["incoming_edges"]
        target_edge = max(incoming, key=lambda eid: net.getEdge(eid).getLaneNumber())
        add_path = os.path.join(out_dir, f"{scenario_name}_seed{seed}.add.xml")
        with open(add_path, "w", encoding="utf-8") as f:
            f.write('<?xml version="1.0" encoding="UTF-8"?>\n')
            f.write('<additional>\n')
            f.write(f'  <rerouter id="disruption_{target}" edges="{target_edge}">\n')
            f.write(f'    <interval begin="{sc_cfg["disruption_start_sec"]}" end="{sc_cfg["disruption_end_sec"]}">\n')
            f.write(f'      <closingLaneReroute id="{target_edge}_0"/>\n')
            f.write('    </interval>\n')
            f.write('  </rerouter>\n')
            f.write('</additional>\n')
        add_files_line = f'    <additional-files value="{os.path.basename(add_path)}"/>\n'

    # SUMO Konfigurasyon Dosyasi (.sumocfg)
    cfg_path = os.path.join(out_dir, f"{scenario_name}_seed{seed}.sumocfg")
    rel_net = Path(os.path.relpath(net_file, out_dir)).as_posix()
    with open(cfg_path, "w", encoding="utf-8") as f:
        f.write('<?xml version="1.0" encoding="UTF-8"?>\n')
        f.write('<configuration>\n')
        f.write('  <input>\n')
        f.write(f'    <net-file value="{rel_net}"/>\n')
        f.write(f'    <route-files value="{os.path.basename(rou_path)}"/>\n')
        if add_files_line:
            f.write(add_files_line)
        f.write('  </input>\n')
        f.write('  <time>\n')
        f.write('    <begin value="0"/>\n')
        f.write(f'    <end value="{duration}"/>\n')
        f.write(f'    <step-length value="{cfg["simulation"]["step_length_sec"]}"/>\n')
        f.write('  </time>\n')
        f.write('  <processing>\n')
        f.write(f'    <time-to-teleport value="{sim["teleport_after_sec"]}"/>\n')
        f.write('  </processing>\n')
        f.write('</configuration>\n')

    print(f"[OK] {scenario_name} (seed={seed}) hazirlandi -> Toplam arac: {len(vehicles)} | Dosya: {cfg_path}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--scenario", default="S1", choices=load_config()["scenarios"])
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    generate_scenario_files(args.scenario, args.seed)
