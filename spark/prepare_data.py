"""
prepare_data.py - split the AI4I 2020 dataset into a training history and a stream.

The original CSV (UCI id 601) is read, its column names are converted to
snake_case and the rows are split with a *stratified* random split:

    data/history.csv  70 %  -> used offline to train / tune the model
    data/stream.csv   30 %  -> sent row by row through Kafka (also the test set)

Stratification keeps the 3.4 % failure rate identical in both parts.
The stream file keeps the original UDI order, so it is replayed in the same
order in which the measurements were recorded.

Only the Python standard library is used, so the script runs anywhere.
"""
import csv
import os
import random
import sys

SEED = 42
STREAM_FRACTION = 0.30

RENAME = {
    "UDI": "udi",
    "Product ID": "product_id",
    "Type": "type",
    "Air temperature [K]": "air_temp_k",
    "Process temperature [K]": "process_temp_k",
    "Rotational speed [rpm]": "rot_speed_rpm",
    "Torque [Nm]": "torque_nm",
    "Tool wear [min]": "tool_wear_min",
    "Machine failure": "machine_failure",
    "TWF": "twf",
    "HDF": "hdf",
    "PWF": "pwf",
    "OSF": "osf",
    "RNF": "rnf",
}


def main(data_dir: str) -> None:
    src = os.path.join(data_dir, "ai4i2020.csv")
    hist_path = os.path.join(data_dir, "history.csv")
    stream_path = os.path.join(data_dir, "stream.csv")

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
        n_stream = round(len(group) * STREAM_FRACTION)
        picked = rng.sample(group, n_stream)
        stream_ids.update(r["udi"] for r in picked)

    history = [r for r in rows if r["udi"] not in stream_ids]
    stream = [r for r in rows if r["udi"] in stream_ids]   # original order kept

    header = list(RENAME.values())
    for path, part in ((hist_path, history), (stream_path, stream)):
        with open(path, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=header)
            w.writeheader()
            w.writerows(part)

    def rate(part):
        return sum(int(r["machine_failure"]) for r in part) / len(part)

    print(f"[prepare] total rows   : {len(rows)}")
    print(f"[prepare] history rows : {len(history)}  failure rate {rate(history):.4f}")
    print(f"[prepare] stream rows  : {len(stream)}  failure rate {rate(stream):.4f}")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "/data")
