import os
import subprocess
import sys

if "SUMO_HOME" not in os.environ:
    sys.exit("SUMO_HOME ortam değişkeni bulunamadı!")

sys.path.append(os.path.join(os.environ["SUMO_HOME"], "tools"))
import sumolib

NET_FILE = os.path.join("sumo_env", "map.net.xml")
RANDOM_TRIPS = os.path.join(os.environ["SUMO_HOME"], "tools", "randomTrips.py")

if not os.path.exists(NET_FILE):
    sys.exit(f"Hata: {NET_FILE} bulunamadı! Önce netedit'ten haritayı kaydet.")

print("1/4 - S1 (Normal Trafik - Baz Senaryo) üretiliyor...")
subprocess.run([
    sys.executable, RANDOM_TRIPS,
    "-n", NET_FILE,
    "-r", os.path.join("sumo_env", "s1_normal.rou.xml"),
    "-e", "3600",
    "--period", "2.5",
    "--fringe-factor", "5",
    "--seed", "42",
    "--validate"
], check=True)

print("2/4 - S2 (Yüksek Yoğunluk - Zirve Saat) üretiliyor...")
subprocess.run([
    sys.executable, RANDOM_TRIPS,
    "-n", NET_FILE,
    "-r", os.path.join("sumo_env", "s2_high.rou.xml"),
    "-e", "3600",
    "--period", "1.0",
    "--fringe-factor", "8",
    "--seed", "42",
    "--validate"
], check=True)

print("3/4 - S3 (Bozulma / Şerit Kapanması Senaryosu) hazırlanıyor...")
net = sumolib.net.readNet(NET_FILE)
# Ana cadde üzerinde en az 2 şeritli en uzun orta segmenti bul
candidate_edges = [
    e for e in net.getEdges()
    if e.getLaneNumber() >= 2 and not e.isSpecial() and len(e.getIncoming()) > 0
]
candidate_edges.sort(key=lambda e: e.getLength(), reverse=True)

add_xml_path = os.path.join("sumo_env", "s3_disruption.add.xml")
if candidate_edges:
    target_edge = candidate_edges[0]
    edge_id = target_edge.getID()
    upstream_ids = [inc.getID() for inc in target_edge.getIncoming() if not inc.isSpecial()]
    watch_edges = " ".join(set(upstream_ids + [edge_id]))
    add_content = f"""<additional>
    <!-- 900. ve 2700. saniyeler arasında {edge_id} yolunun sağ şeridi kapatılır -->
    <rerouter id="s3_lane_closure" edges="{watch_edges}">
        <interval begin="900" end="2700">
            <closingLaneReroute id="{edge_id}_0"/>
        </interval>
    </rerouter>
</additional>
"""
    print(f"   -> Şerit kapatma uygulanan yol: {edge_id} (900s - 2700s arası)")
else:
    add_content = "<additional>\n</additional>\n"

with open(add_xml_path, "w", encoding="utf-8") as f:
    f.write(add_content)

print("4/4 - SUMO konfigürasyon (.sumocfg) dosyaları oluşturuluyor...")
configs = {
    "run_s1.sumocfg": ("s1_normal.rou.xml", ""),
    "run_s2.sumocfg": ("s2_high.rou.xml", ""),
    "run_s3.sumocfg": ("s1_normal.rou.xml", '<additional-files value="s3_disruption.add.xml"/>'),
}

for cfg_name, (rou_file, add_tag) in configs.items():
    cfg_content = f"""<configuration>
    <input>
        <net-file value="map.net.xml"/>
        <route-files value="{rou_file}"/>
        {add_tag}
    </input>
    <time>
        <begin value="0"/>
        <end value="3600"/>
    </time>
    <processing>
        <ignore-route-errors value="true"/>
    </processing>
</configuration>
"""
    with open(os.path.join("sumo_env", cfg_name), "w", encoding="utf-8") as f:
        f.write(cfg_content)

print("\nTAMAMLANDI! Tüm senaryolar sumo_env klasörüne kaydedildi.")