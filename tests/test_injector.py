import csv
import json
from pathlib import Path

import pytest

from failure_injection.injector import (RAW_FILES, Scenario, build_scenario, load_scenarios, main,
                                        opaque_folder, read_csv)

REPO = Path(__file__).resolve().parents[1]

HEADERS = {
    "orders": ["order_id", "customer_id", "order_status", "order_purchase_timestamp",
               "order_approved_at", "order_delivered_carrier_date",
               "order_delivered_customer_date", "order_estimated_delivery_date"],
    "order_items": ["order_id", "order_item_id", "product_id", "seller_id",
                    "shipping_limit_date", "price", "freight_value"],
    "products": ["product_id", "product_category_name", "product_name_lenght",
                 "product_description_lenght", "product_photos_qty", "product_weight_g",
                 "product_length_cm", "product_height_cm", "product_width_cm"],
    "translation": ["product_category_name", "product_category_name_english"],
}
N = 200


@pytest.fixture
def raw_dir(tmp_path):
    d = tmp_path / "raw"
    d.mkdir()
    for key, fname in RAW_FILES.items():
        with (d / fname).open("w", newline="") as f:
            w = csv.writer(f)
            w.writerow(HEADERS[key])
            for i in range(N):
                w.writerow([f"{key}_{i}"] + [f"{1.5 + i}" for _ in HEADERS[key][1:]])
    return d


def snapshot(d: Path) -> dict:
    return {p.name: p.read_bytes() for p in d.iterdir()}


def test_seed_scenarios_file_is_valid_and_covers_every_type():
    scs = load_scenarios(REPO / "eval" / "scenarios.json")
    assert {s.failure_type for s in scs} == {
        "schema_drift", "missing_file", "null_spike", "bad_value",
        "delimiter_change", "permission_denied"}
    assert all(s.expected_root_cause and s.expected_fix_type for s in scs)


@pytest.mark.parametrize("sc", load_scenarios(REPO / "eval" / "scenarios.json"),
                         ids=lambda s: s.scenario_id)
def test_every_seed_scenario_builds_and_never_touches_raw(sc, raw_dir, tmp_path):
    before = snapshot(raw_dir)
    m = build_scenario(sc, raw_dir, tmp_path / "scenarios")
    assert snapshot(raw_dir) == before, "raw-data must never be modified"
    assert m["etl_overrides"]


def test_schema_drift_renames_only_target_column(raw_dir, tmp_path):
    sc = Scenario("t1", "schema_drift", "order_items", {"column": "price", "new_name": "unit_price"})
    build_scenario(sc, raw_dir, tmp_path / "out")
    header, rows = read_csv(tmp_path / "out" / opaque_folder("t1") / RAW_FILES["order_items"])
    assert "unit_price" in header and "price" not in header
    assert len(rows) == N
    # other files are byte-identical copies
    assert (tmp_path / "out" / opaque_folder("t1") / RAW_FILES["orders"]).read_bytes() == \
           (raw_dir / RAW_FILES["orders"]).read_bytes()


def test_missing_file_is_absent_and_others_present(raw_dir, tmp_path):
    m = build_scenario(Scenario("t2", "missing_file", "products"), raw_dir, tmp_path / "out")
    files = {p.name for p in (tmp_path / "out" / opaque_folder("t2")).iterdir()}
    assert RAW_FILES["products"] not in files
    assert len(files) == 3
    assert m["etl_overrides"] == {"raw_prefix": f"scenarios/{opaque_folder('t2')}"}
    assert "t2" not in m["etl_overrides"]["raw_prefix"]


def test_null_spike_hits_roughly_requested_fraction_and_is_deterministic(raw_dir, tmp_path):
    sc = Scenario("t3", "null_spike", "orders", {"column": "order_id", "fraction": 0.35})
    m1 = build_scenario(sc, raw_dir, tmp_path / "a")
    m2 = build_scenario(sc, raw_dir, tmp_path / "b")
    assert m1["rows_affected"] == m2["rows_affected"]
    assert 0.2 * N < m1["rows_affected"] < 0.5 * N
    _, rows = read_csv(tmp_path / "a" / opaque_folder("t3") / RAW_FILES["orders"])
    assert sum(r[0] == "" for r in rows) == m1["rows_affected"]


def test_bad_value_writes_marker(raw_dir, tmp_path):
    sc = Scenario("t4", "bad_value", "order_items", {"column": "price", "fraction": 1.0, "value": "N/A"})
    build_scenario(sc, raw_dir, tmp_path / "out")
    header, rows = read_csv(tmp_path / "out" / opaque_folder("t4") / RAW_FILES["order_items"])
    i = header.index("price")
    assert all(r[i] == "N/A" for r in rows)


def test_delimiter_change_breaks_comma_parsing(raw_dir, tmp_path):
    build_scenario(Scenario("t5", "delimiter_change", "orders", {"delimiter": ";"}),
                   raw_dir, tmp_path / "out")
    header, _ = read_csv(tmp_path / "out" / opaque_folder("t5") / RAW_FILES["orders"])
    assert len(header) == 1 and ";" in header[0]


def test_permission_denied_changes_container_not_data(raw_dir, tmp_path):
    m = build_scenario(Scenario("t6", "permission_denied", "", {"container": "restricted-zone"}),
                       raw_dir, tmp_path / "out")
    assert m["etl_overrides"]["container"] == "restricted-zone"
    assert not (tmp_path / "out").exists()


def test_unknown_column_fails_loudly(raw_dir, tmp_path):
    sc = Scenario("t7", "schema_drift", "orders", {"column": "nope", "new_name": "x"})
    with pytest.raises(ValueError, match="nope"):
        build_scenario(sc, raw_dir, tmp_path / "out")


def test_invalid_failure_type_rejected():
    with pytest.raises(ValueError):
        Scenario("t8", "meteor_strike", "orders").validate()


def test_cli_only_filter_and_manifest_out(raw_dir, tmp_path):
    out = tmp_path / "manifests.json"
    rc = main(["--scenarios", str(REPO / "eval" / "scenarios.json"), "--raw-dir", str(raw_dir),
               "--out-root", str(tmp_path / "scen"), "--only", "sd_001,mf_001",
               "--manifest-out", str(out)])
    assert rc == 0
    ids = [m["scenario"]["scenario_id"] for m in json.loads(out.read_text())]
    assert ids == ["sd_001", "mf_001"]
    # ground truth is not written next to the corrupted data
    assert not any(p.suffix == ".json" for p in (tmp_path / "scen").rglob("*"))
