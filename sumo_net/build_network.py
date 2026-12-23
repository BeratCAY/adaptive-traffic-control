import json
import os
import subprocess
import urllib.parse
import urllib.request
import yaml
import sumolib


def load_config(config_path=None):
    path = config_path or os.getenv("CONFIG_PATH", "config/config.yaml")
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def is_valid_osm_xml(raw_bytes):
    header = raw_bytes[:1000].lower()
    return b"<osm" in header and b"<html" not in header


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
    encoded_body = urllib.parse.urlencode({"data": query}).encode("utf-8")
    headers = {
        "User-Agent": "AdaptiveTrafficBigDataProject/1.0",
        "Accept": "application/xml, text/xml, */*",
    }

    endpoints = [
        (
            "https://overpass-api.de/api/interpreter",
            encoded_body,
            {**headers, "Content-Type": "application/x-www-form-urlencoded"},
        ),
        (
            f"https://api.openstreetmap.org/api/0.6/map?bbox={min_lon},{min_lat},{max_lon},{max_lat}",
            None,
            headers,
        ),
        (
            "https://maps.mail.ru/osm/tools/overpass/api/interpreter",
            encoded_body,
            {**headers, "Content-Type": "application/x-www-form-urlencoded"},
        ),
    ]

    for url, body, req_headers in endpoints:
        try:
            print(f"[INFO] OSM verisi indiriliyor: {url}")
            req = urllib.request.Request(url, data=body, headers=req_headers)
            with urllib.request.urlopen(req, timeout=60) as resp:
                data = resp.read()

            if not is_valid_osm_xml(data):
                print(f"[WARN] Gecersiz OSM XML yaniti alindi ({url}), sonraki sunucu deneniyor...")
                continue

            os.makedirs(os.path.dirname(output_osm), exist_ok=True)
            with open(output_osm, "wb") as f:
                f.write(data)
            print(f"[OK] Gecerli OSM dosyasi kaydedildi: {output_osm} ({len(data)} byte)")
            return output_osm
        except Exception as exc:
            print(f"[WARN] Sunucu hatasi ({url}): {exc}")

    raise RuntimeError("Hicbir OSM sunucusundan gecerli harita verisi indirilemedi.")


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


def get_tls_y_coord(net, tls):
    """Birlesik (joinedS_cluster) ve tekil kavsaklarin Y koordinatini guvenli sekilde dondurur."""
    nodes = tls.getNodes() if hasattr(tls, "getNodes") else []
    if nodes:
        return sum(n.getCoord()[1] for n in nodes) / len(nodes)
    if net.hasNode(tls.getID()):
        return net.getNode(tls.getID()).getCoord()[1]
    conns = tls.getConnections()
    if conns:
        return conns[0][0].getShape()[-1][1]
    return 0.0


def extract_network_metadata(net_file, metadata_file, ids=("K1", "K2", "K3")):
    net = sumolib.net.readNet(net_file)
    tls_list = net.getTrafficLights()

    ranked_tls = sorted(
        tls_list,
        key=lambda t: len(t.getConnections()),
        reverse=True,
    )[:len(ids)]

    ranked_tls.sort(key=lambda t: get_tls_y_coord(net, t))

    if len(ids) < 3 or len(ranked_tls) < len(ids):
        raise RuntimeError(f"En az 3 sinyalize kavsak bulunamadi (Bulunan: {len(ranked_tls)}).")

    intersections = {}
    for logical_id, tls in zip(ids, ranked_tls):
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

    normal_edges = [e for e in net.getEdges() if not e.isSpecial()]

    entry_edges = [
        e.getID() for e in normal_edges
        if len(e.getIncoming()) == 0 and len(e.getOutgoing()) > 0
    ]
    exit_edges = [
        e.getID() for e in normal_edges
        if len(e.getOutgoing()) == 0 and len(e.getIncoming()) > 0
    ]

    if not entry_edges:
        entry_edges = [e.getID() for e in normal_edges if len(e.getOutgoing()) > 0]
    if not exit_edges:
        exit_edges = [e.getID() for e in normal_edges if len(e.getIncoming()) > 0]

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
    osm_path = cfg["map"]["osm_file"]
    net_path = cfg["map"]["net_file"]
    meta_path = cfg["map"]["metadata_file"]

    if not os.path.exists(net_path):
        if not os.path.exists(osm_path):
            download_osm(cfg["map"]["bbox"], osm_path)
        convert_to_sumo_net(osm_path, net_path)
    if not os.path.exists(meta_path):
        extract_network_metadata(net_path, meta_path, cfg["simulation"]["intersections"])
