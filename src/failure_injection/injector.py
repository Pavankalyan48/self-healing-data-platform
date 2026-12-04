"""Failure injector for the Self-Healing Data Platform Agent.

Builds a corrupted COPY of the raw Olist files for one scenario. raw-data/ is never modified.

  raw dir   : /Volumes/selfheal/ecommerce/raw          (abfss .../raw-data/)
  out root  : /Volumes/selfheal/ecommerce/scenarios    (abfss .../scenarios/)
  output    : <out root>/run_<opaque hash>/<same file names>   (no scenario hint in the path)

The ETL is then run with --raw-prefix scenarios/<scenario_id> (plus any other overrides).

Ground truth (expected root cause / fix) lives in eval/scenarios.json in the repo and in the
manifest this script returns. It is deliberately NOT written next to the corrupted data, so the
agent's read-only tools (which can read the volumes) can't see the answer key.

Pure standard library -> runs on serverless, single-node, or a laptop (pytest).
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import random
import shutil
import sys
from dataclasses import asdict, dataclass, field
from pathlib import Path

RAW_FILES = {
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "products": "olist_products_dataset.csv",
    "translation": "product_category_name_translation.csv",
}

FAILURE_TYPES = {
    "schema_drift",       # column renamed upstream
    "missing_file",       # a source file never arrived
    "null_spike",         # a key column suddenly mostly null
    "bad_value",          # non-numeric junk in a numeric column
    "delimiter_change",   # upstream switched , -> ;
    "permission_denied",  # job pointed at storage with no UC external location
}

csv.field_size_limit(sys.maxsize)


@dataclass
class Scenario:
    scenario_id: str
    failure_type: str
    target: str = ""                       # key of RAW_FILES ("" for permission_denied)
    params: dict = field(default_factory=dict)
    expected_root_cause: str = ""          # category label the agent must produce
    expected_fix_type: str = ""            # what an acceptable fix looks like
    notes: str = ""
    split: str = "dev"                     # dev = may tune on it; test = held out

    def validate(self) -> None:
        if self.failure_type not in FAILURE_TYPES:
            raise ValueError(f"{self.scenario_id}: unknown failure_type {self.failure_type!r}")
        if self.failure_type != "permission_denied" and self.target not in RAW_FILES:
            raise ValueError(f"{self.scenario_id}: target must be one of {sorted(RAW_FILES)}")


def load_scenarios(path: str | Path) -> list[Scenario]:
    data = json.loads(Path(path).read_text())
    scenarios = [Scenario(**s) for s in data["scenarios"]]
    ids = [s.scenario_id for s in scenarios]
    if len(ids) != len(set(ids)):
        raise ValueError("duplicate scenario_id in scenarios file")
    for s in scenarios:
        s.validate()
    return scenarios


# ---------- row-level transforms (header, rows) -> (header, rows, rows_affected) ----------

def _col(header: list[str], name: str) -> int:
    try:
        return header.index(name)
    except ValueError:
        raise ValueError(f"column {name!r} not in header {header}") from None


def rename_column(header, rows, params, rng):
    i = _col(header, params["column"])
    header = header.copy()
    header[i] = params["new_name"]
    return header, rows, len(rows)


def blank_fraction(header, rows, params, rng, value=""):
    i = _col(header, params["column"])
    frac = float(params["fraction"])
    hit = 0
    out = []
    for r in rows:
        if rng.random() < frac:
            r = r.copy()
            r[i] = value
            hit += 1
        out.append(r)
    return header, out, hit


def null_spike(header, rows, params, rng):
    return blank_fraction(header, rows, params, rng, value="")


def bad_value(header, rows, params, rng):
    return blank_fraction(header, rows, params, rng, value=str(params.get("value", "N/A")))


ROW_TRANSFORMS = {
    "schema_drift": rename_column,
    "null_spike": null_spike,
    "bad_value": bad_value,
}


# ---------- file IO ----------

def read_csv(path: Path) -> tuple[list[str], list[list[str]]]:
    with path.open(newline="", encoding="utf-8") as f:
        reader = csv.reader(f)
        header = next(reader)
        return header, list(reader)


def write_csv(path: Path, header, rows, delimiter: str = ",") -> None:
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, delimiter=delimiter)
        w.writerow(header)
        w.writerows(rows)


def opaque_folder(scenario_id: str, seed: int = 7) -> str:
    """Folder name the agent sees. Opaque on purpose: 'pd_001' would hint 'permission denied'."""
    return "run_" + hashlib.sha1(f"{seed}:{scenario_id}".encode()).hexdigest()[:10]


def build_scenario(sc: Scenario, raw_dir: str | Path, out_root: str | Path,
                   container_prefix: str = "scenarios", seed: int = 7) -> dict:
    """Materialise one scenario. Returns a manifest (ground truth + ETL overrides)."""
    sc.validate()
    raw_dir, out_root = Path(raw_dir), Path(out_root)
    rng = random.Random(f"{seed}:{sc.scenario_id}")
    manifest = {"scenario": asdict(sc), "seed": seed, "rows_affected": 0, "etl_overrides": {}}

    if sc.failure_type == "permission_denied":
        # No data change: point the job at a container UC has no external location for.
        manifest["etl_overrides"] = {"container": sc.params.get("container", "restricted-zone"),
                                     "raw_prefix": "raw-data"}
        return manifest

    folder = opaque_folder(sc.scenario_id, seed)
    out_dir = out_root / folder
    if out_dir.exists():
        shutil.rmtree(out_dir)
    out_dir.mkdir(parents=True)

    for key, fname in RAW_FILES.items():
        src, dst = raw_dir / fname, out_dir / fname
        if key != sc.target:
            shutil.copyfile(src, dst)
            continue
        if sc.failure_type == "missing_file":
            continue  # simply never lands
        header, rows = read_csv(src)
        if sc.failure_type == "delimiter_change":
            write_csv(dst, header, rows, delimiter=sc.params.get("delimiter", ";"))
            manifest["rows_affected"] = len(rows)
            continue
        header, rows, hit = ROW_TRANSFORMS[sc.failure_type](header, rows, sc.params, rng)
        write_csv(dst, header, rows)
        manifest["rows_affected"] = hit

    manifest["etl_overrides"] = {"raw_prefix": f"{container_prefix}/{folder}"}
    return manifest


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--scenarios", required=True, help="eval/scenarios.json")
    p.add_argument("--raw-dir", required=True)
    p.add_argument("--out-root", required=True)
    p.add_argument("--container-prefix", default="scenarios")
    p.add_argument("--only", help="comma-separated scenario_ids (default: all)")
    p.add_argument("--seed", type=int, default=7)
    p.add_argument("--manifest-out", help="optional path for manifests JSON (keep OUTSIDE agent-readable volumes)")
    a = p.parse_args(argv)

    scenarios = load_scenarios(a.scenarios)
    if a.only:
        wanted = set(a.only.split(","))
        scenarios = [s for s in scenarios if s.scenario_id in wanted]
        missing = wanted - {s.scenario_id for s in scenarios}
        if missing:
            p.error(f"unknown scenario_id(s): {sorted(missing)}")

    manifests = [build_scenario(s, a.raw_dir, a.out_root, a.container_prefix, a.seed) for s in scenarios]
    for m in manifests:
        # Printed to the job log (only you see it); the agent reads errors, not this output.
        print(json.dumps({"scenario_id": m["scenario"]["scenario_id"],
                          "rows_affected": m["rows_affected"],
                          "etl_overrides": m["etl_overrides"]}))
    if a.manifest_out:
        Path(a.manifest_out).write_text(json.dumps(manifests, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
