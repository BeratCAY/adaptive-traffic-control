import json
import os
import subprocess
import urllib.request
import yaml
import sumolib


def load_config(config_path="config/config.yaml"):
    with open(config_path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def download_osm(bbox, output_osm="sumo_net/manhattan.osm"):
    min_lat, min_lon, max_lat, max_lon = bbox
    query = f"""
    [out:xml][timeout:60];
    (
      way["highway"]({min_lat},{min_lon},{max_lat},{max_lon});
      >;
    );
    out meta;
    """
    urls = [
        "https://overpass-api.de/api/interpreter",
        "https://overpass.kumi.systems/api/interpreter",
    ]
    for url in urls:
        try:
            print(f"[INFO] OSM verisi indiriliyor: {url}")
            req = urllib.request.Request(url, data=query.encode("utf-8"))
            with urllib.request.urlopen(req, timeout=60) as resp:
                data = resp.read()
            os.makedirs(os.path.dirname(output_osm), exist_ok=True)
            with open(output_osm, "wb") as f:
                f.write(data)
            print(f"[OK] OSM dosyasi kaydedildi: {output_osm}")
            return output_osm
        except Exception as exc:
            print(f"[WARN] Sunucu hatasi ({url}): {exc}")
    raise RuntimeError("Overpass API uzerinden OSM haritasi indirilemedi.")


def convert_to_sumo_net(osm_file, net_file):
    cmd = [
        "netconvert",
        "--osm-files", osm_file,
        "--output-file", net_file,
        "--keep-edges.by-vclass", "passenger",
        "--geometry.remove", "true",
        "--ramps.guess", "true",
        "--junctions.join", "true",
        "--tls.guess", "true",
        "--tls.join", "true",
        "--tls.default-type", "static",
        "--no-turnarounds", "true",
        "--no-warnings", "true",
    ]
    print("[INFO] netconvert calistiriliyor...")
    subprocess.run(cmd, check=True)
    print(f"[OK] SUMO yol agi olusturuldu: {net_file}")


def extract_network_metadata(net_file, metadata_file):
    net = sumolib.net.readNet(net_file)
    tls_list = net.getTrafficLights()

    # En fazla kontrollu baglantiya sahip 3 sinyalize kavsagi sec ve koordinata gore sirala
    ranked_tls = sorted(
        tls_list,
        key=lambda t: len(t.getConnections()),
        reverse=True,
    )[:3]

    # Guneyden kuzeye (K1 -> K2 -> K3) sirala
    ranked_tls.sort(key=lambda t: net.getNode(t.getID()).getCoord()[1])

    if len(ranked_tls) < 3:
        raise RuntimeError(f"En az 3 sinyalize kavsak bulunamadi (Bulunan: {len(ranked_tls)}).")

    intersections = {}
    for idx, tls in enumerate(ranked_tls, start=1):
        logical_id = f"K{idx}"
        tls_id = tls.getID()
        controlled_lanes = sorted(list({conn[0].getID() for conn in tls.getConnections()}))
        incoming_edges = sorted(list({net.getLane(l).getEdge().getID() for l in controlled_lanes}))
        outgoing_edges = sorted(list({conn[1].getEdge().getID() for conn in tls.getConnections()}))

        intersections[logical_id] = {
            "tls_id": tls_id,
            "incoming_edges": incoming_edges,
            "outgoing_edges": outgoing_edges,
            "controlled_lanes": controlled_lanes,
        }

    # Ag giris ve cikis kenarlarini (fringe edges) belirle
    entry_edges = [
        e.getID() for e in net.getEdges()
        if e.is_fringe(e.getOutgoing()) and len(e.getOutgoing()) > 0
    ]
    exit_edges = [
        e.getID() for e in net.getEdges()
        if e.is_fringe(e.getIncoming()) and len(e.getIncoming()) > 0
    ]

    metadata = {
        "intersections": intersections,
        "entry_edges": entry_edges,
        "exit_edges": exit_edges,
    }

    with open(metadata_file, "w", encoding="utf-8") as f:
        json.dump(metadata, f, indent=2)
    print(f"[OK] Kavsak eslestirme verisi kaydedildi: {metadata_file}")


if __name__ == "__main__":
    cfg = load_config()
    osm_path = "sumo_net/manhattan.osm"
    net_path = cfg["map"]["net_file"]
    meta_path = cfg["map"]["metadata_file"]

    download_osm(cfg["map"]["bbox"], osm_path)
    convert_to_sumo_net(osm_path, net_path)
    extract_network_metadata(net_path, meta_path)