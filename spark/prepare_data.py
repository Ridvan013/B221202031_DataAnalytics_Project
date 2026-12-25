"""
prepare_data.py - AI4I 2020 verisini geçmiş (eğitim) ve akış (test) olarak ayırır.

Orijinal CSV (UCI no 601) okunur, sütun adları kısa ve küçük harfli hâle
getirilir, satırlar *stratified* (sınıf oranını koruyan) rastgele bölünür:

    data/history.csv  %70  -> modeli eğitmek ve ayarlamak için (offline)
    data/stream.csv   %30  -> Kafka'dan satır satır gönderilir (aynı zamanda test seti)

Stratified bölme sayesinde %3,4 arıza oranı iki parçada da aynı kalır.
Akış dosyası orijinal UDI sırasını korur; ölçümler dosyadaki sırayla
yeniden gönderilir.

Yalnızca Python'un standart kütüphanesi kullanılır, ek kurulum gerekmez.
"""
import csv
import os
import random
import sys

# Sabit başlangıç değeri: kod her çalıştığında aynı bölme çıkar
SEED = 42
# Akışa (teste) ayrılan oran: %30
STREAM_FRACTION = 0.30

# Orijinal sütun adı -> kodda kullanılan kısa ad
RENAME = {
    # Kimlik bilgileri ve ürün tipi
    "UDI": "udi",
    "Product ID": "product_id",
    "Type": "type",
    # Sensör ölçümleri
    "Air temperature [K]": "air_temp_k",
    "Process temperature [K]": "process_temp_k",
    "Rotational speed [rpm]": "rot_speed_rpm",
    "Torque [Nm]": "torque_nm",
    "Tool wear [min]": "tool_wear_min",
    # Hedef: arıza var mı (0 / 1)
    "Machine failure": "machine_failure",
    # Arıza türleri
    "TWF": "twf",
    "HDF": "hdf",
    "PWF": "pwf",
    "OSF": "osf",
    "RNF": "rnf",
}


def main(data_dir: str) -> None:
    # Girdi: ham veri. Çıktı: history.csv ve stream.csv
    src = os.path.join(data_dir, "ai4i2020.csv")
    hist_path = os.path.join(data_dir, "history.csv")
    stream_path = os.path.join(data_dir, "stream.csv")

    # Dosyalar zaten varsa yeniden bölme, aynı veriyle devam et
    if os.path.exists(hist_path) and os.path.exists(stream_path):
        print(f"[prepare] {hist_path} and {stream_path} already exist - skipping split")
        return

    with open(src, newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        rows = [{RENAME[k]: v for k, v in r.items()} for r in reader]

    # stratified split on the target
    rng = random.Random(SEED)
    by_class = {}
    for r in rows:
        by_class.setdefault(r["machine_failure"], []).append(r)

    stream_ids = set()
    for label, group in sorted(by_class.items()):
        n_stream = round(len(group) * STREAM_FRACTION)  # <<<<<< ADIM 2: VERİ BÖLME (%70 / %30)
        picked = rng.sample(group, n_stream)
        stream_ids.update(r["udi"] for r in picked)

    history = [r for r in rows if r["udi"] not in stream_ids]
    stream = [r for r in rows if r["udi"] in stream_ids]   # original order kept

    # İki parçayı ayrı CSV dosyalarına yaz
    header = list(RENAME.values())
    for path, part in ((hist_path, history), (stream_path, stream)):
        with open(path, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=header)
            # Önce başlık satırı, sonra veriler
            w.writeheader()
            w.writerows(part)

    # Bir parçadaki arıza oranını hesaplar (etiket ortalaması)
    def rate(part):
        return sum(int(r["machine_failure"]) for r in part) / len(part)

    # Kontrol: satır sayıları ve arıza oranları ekrana yazılır
    print(f"[prepare] total rows   : {len(rows)}")
    print(f"[prepare] history rows : {len(history)}  failure rate {rate(history):.4f}")
    print(f"[prepare] stream rows  : {len(stream)}  failure rate {rate(stream):.4f}")


# Tek başına çalıştırılırsa klasör komut satırından alınabilir
if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "/data")
