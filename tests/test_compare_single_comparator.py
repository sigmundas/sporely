"""Stage S1 of the executor redesign: one comparator (design §2 V6).

* the source check: no sync module outside ``compare`` decides field
  equality (no tolerance, no float8 text form, none of the removed helpers);
* the table: one rule per field of every kind, with the cases where the old
  comparators disagreed fixed to one answer;
* round-12 item 15: a difference the identical-copy check sees is a row the
  dialog shows (a colour-only conflict, captions that read alike as numbers).
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

from tests.test_d3_review_rule import _record
from tests.test_sync_key_child_identity import _push, _row, _set, two_desktops  # noqa: F401
from utils import cloud_sync
import utils.cloud_sync_impl.reconciliation.compare as compare
from utils.cloud_sync_impl.reconciliation.fields import OBSERVATION_FIELDS

ROOT = Path(__file__).resolve().parents[1]

# Account-level tables with their own contracts keep their own rules.
_OWN_CONTRACT = {"utils/cloud_sync_impl/reconciliation/calibrations.py"}

_REMOVED = {
    "_observation_field_values_match", "_measurement_field_values_match", "_image_value_equivalent",
    "_image_field_same", "_image_payloads_same", "_cloud_float8_equal", "_no_baseline_image_values_equivalent",
    "_review_image_values_match", "_same_child_value", "_CHILD_COMPARE_SKIPPED", "DIALOG_IMAGE_METADATA_FIELDS",
    "_coords_match", "_IMAGE_CLOUD_FLOAT8_FIELDS", "_MEASUREMENT_SYNC_FIELDS", "_MEASUREMENT_SYNC_MEDIA_FIELDS",
    "_MEASUREMENT_FLOAT_FIELDS", "_MEASUREMENT_FLOAT_REL_TOL", "_MEASUREMENT_FLOAT_ABS_TOL",
    "_OBSERVATION_FLOAT_REL_TOL", "_OBSERVATION_FLOAT_ABS_TOL", "_OBSERVATION_GPS_ABS_TOL", "_COORDINATE_ABS_TOL",
    "_normalize_observation_timestamp_value", "row_sets_same", "_same",
}


def _sync_sources():
    files = [ROOT / "utils" / "cloud_sync.py", *sorted((ROOT / "utils" / "cloud_sync_impl").rglob("*.py"))]
    return [f for f in files if str(f.relative_to(ROOT)) not in _OWN_CONTRACT | {"utils/cloud_sync_impl/reconciliation/compare.py"}]


def test_no_sync_module_outside_compare_decides_field_equality():
    offenders = []
    for path in _sync_sources():
        tree = ast.parse(path.read_text(), filename=str(path))
        rel = path.relative_to(ROOT)
        for node in ast.walk(tree):
            if isinstance(node, ast.Attribute) and node.attr == "isclose":
                offenders.append(f"{rel}:{node.lineno} math.isclose")
            if isinstance(node, ast.Constant) and isinstance(node.value, str) and ".15g" in node.value:
                offenders.append(f"{rel}:{node.lineno} float8 text form")
            if isinstance(node, ast.FormattedValue) and node.format_spec is not None \
                    and ".15g" in ast.unparse(node.format_spec):
                offenders.append(f"{rel}:{node.lineno} float8 text form")
    assert offenders == []


def test_the_removed_comparators_are_gone_everywhere():
    found = []
    for path in [*(ROOT / "utils").rglob("*.py"), *(ROOT / "ui").rglob("*.py"), *(ROOT / "database").rglob("*.py"),
                 *(ROOT / "tools").rglob("*.py"), *(ROOT / "scripts").rglob("*.py")]:
        if path.name == "compare.py":
            continue
        tree = ast.parse(path.read_text(), filename=str(path))
        for node in ast.walk(tree):
            names = []
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                names = [node.name]
            elif isinstance(node, (ast.Assign, ast.AnnAssign)):
                targets = node.targets if isinstance(node, ast.Assign) else [node.target]
                names = [t.id for t in targets if isinstance(t, ast.Name)]
            elif isinstance(node, ast.alias):
                names = [node.asname or node.name]
            elif isinstance(node, ast.Attribute):
                names = [node.attr]
            found += [f"{path.relative_to(ROOT)}:{name}" for name in names if name in _REMOVED]
    assert found == []


# ── The table: one rule per field ──────────────────────────────────────────


# An inventory independent of compare's own lists: a field leaving them fails.
_PHOTO_CONTENT = {
    "notes", "objective_name", "measure_color", "mount_medium", "stain", "sample_type", "sample_source",
    "contrast", "crop_mode", "micro_category", "captured_at", "sort_order", "image_type",
    "scale_microns_per_pixel", "resample_scale_factor", "gps_source", "ai_crop_x1", "ai_crop_y1", "ai_crop_x2",
    "ai_crop_y2", "ai_crop_source_w", "ai_crop_source_h", "ai_crop_is_custom", "calibration_uuid",
}
_MEASUREMENT_CONTENT = {
    "image_id", "length_um", "width_um", "measurement_type", "p1_x", "p1_y", "p2_x", "p2_y", "p3_x", "p3_y",
    "p4_x", "p4_y", "measured_at",
}
# One pair of different values per field.
_UNEQUAL = {
    "notes": ("a", "b"), "objective_name": ("40x", "100x"), "measure_color": ("#000000", "#ffffff"),
    "mount_medium": ("Water", "Melzer"), "stain": ("Congo", "None"), "sample_type": ("Fresh", "Dried"),
    "sample_source": ("Gills", "Spore_print"), "contrast": ("BF", "DIC"), "crop_mode": ("auto", "custom"),
    "micro_category": ("spores", "basidia"), "captured_at": ("2026-12-18T10:00:00+00:00", "2026-12-18T10:00:01+00:00"),
    "sort_order": (1, 2), "image_type": ("field", "microscope"), "scale_microns_per_pixel": (7 / 200, 7 / 100),
    "resample_scale_factor": (1.0, 0.5), "gps_source": (True, False), "ai_crop_x1": (0.1, 0.2),
    "ai_crop_y1": (0.1, 0.2), "ai_crop_x2": (0.8, 0.9), "ai_crop_y2": (0.8, 0.9), "ai_crop_source_w": (100, 200),
    "ai_crop_source_h": (100, 200), "ai_crop_is_custom": (True, False),
    "calibration_uuid": ("00000000-0000-4000-8000-000000000001", "00000000-0000-4000-8000-000000000002"),
    "image_id": ("1", "2"), "length_um": (10.0, 11.0), "width_um": (5.0, 6.0),
    "measurement_type": ("manual", "auto"), "p1_x": (1.0, 2.0), "p1_y": (1.0, 2.0), "p2_x": (1.0, 2.0),
    "p2_y": (1.0, 2.0), "p3_x": (1.0, 2.0), "p3_y": (1.0, 2.0), "p4_x": (1.0, 2.0), "p4_y": (1.0, 2.0),
    "measured_at": ("2026-12-18T10:00:00+00:00", "2026-12-18T11:00:00+00:00"),
}


def test_the_field_lists_are_the_inventory():
    assert set(compare.PHOTO_FIELDS) == _PHOTO_CONTENT
    assert set(compare.MEASUREMENT_FIELDS) == _MEASUREMENT_CONTENT


@pytest.mark.parametrize("kind,field", [(compare.PHOTO, f) for f in sorted(_PHOTO_CONTENT)]
                         + [(compare.MEASUREMENT, f) for f in sorted(_MEASUREMENT_CONTENT)])
def test_every_child_field_tells_different_values_apart(kind, field):
    left, right = _UNEQUAL[field]
    assert compare.same(kind, field, left, left)
    assert not compare.same(kind, field, left, right)


def test_the_gps_rule_is_the_registry_s():
    gps = {f.name for f in OBSERVATION_FIELDS if f.compare == "gps"}
    for name in gps:
        assert compare.same_observation(name, 1.0, 1.0 + 4e-7) and not compare.same_observation(name, 1.0, 1.0 + 2e-6)


def test_drift_is_exact():
    """Tolerance is not transitive: 10 ~ 10.000000008 ~ 10.000000016, yet
    10 differs from 10.000000016. Staleness never uses a tolerance."""
    assert compare.same_measurement("length_um", 10.0, 10.000000008)
    assert compare.same_measurement("length_um", 10.000000008, 10.000000016)
    assert not compare.same_measurement("length_um", 10.0, 10.000000016)
    assert not compare.unchanged({"length_um": 10.000000008}, {"length_um": 10.000000016})


def test_every_photo_and_measurement_field_has_a_rule_and_a_list():
    assert set(compare.PHOTO_REVIEW_FIELDS) == set(compare.PHOTO_FIELDS) - set(compare.PHOTO_PRESENTATION_FIELDS)
    for field in compare.PHOTO_FIELDS:
        assert compare.same_photo(field, None, None)
    for field in compare.MEASUREMENT_FIELDS + compare.MEASUREMENT_MEDIA_FIELDS:
        assert compare.same_measurement(field, None, None)
    assert "gallery_rotation" not in compare.MEASUREMENT_FIELDS
    assert set(compare.MEASUREMENT_PRESENTATION_FIELDS) == {"gallery_rotation"}


@pytest.mark.parametrize("field", [f.name for f in OBSERVATION_FIELDS if f.classify == "field"])
def test_every_classified_observation_field_compares_through_compare(field):
    assert compare.same(compare.OBSERVATION, field, None, None)
    assert compare.same(compare.OBSERVATION, field, "a", "a")


@pytest.mark.parametrize("kind,field,left,right,expected", [
    # Observation.
    (compare.OBSERVATION, "gps_latitude", 10 + 1e-7, 10 + 7e-7, True),       # six decimals
    (compare.OBSERVATION, "gps_latitude", 10, 10 + 5e-6, False),
    (compare.OBSERVATION, "ai_selected_at", "2026-12-18T10:00:00Z", "2026-12-18T10:00:00+00:00", True),
    (compare.OBSERVATION, "notes", "a", "b", False),
    # Photo: the cases the dialog, the push and the identical check disagreed on.
    (compare.PHOTO, "notes", "0001", "1", False),                            # round 12 item 15
    (compare.PHOTO, "notes", "", None, True),                                # forms store ''
    (compare.PHOTO, "notes", "  ", None, True),
    (compare.PHOTO, "measure_color", "#aaaaaa", "#eeeeee", False),           # round 12 item 15
    (compare.PHOTO, "scale_microns_per_pixel", 7 / 200 + 1.2e-10, 7 / 200 + 4.2e-10, False),  # round 12 item 7
    (compare.PHOTO, "scale_microns_per_pixel", 7 / 200 + 3e-18, 7 / 200, True),    # float8 text form
    (compare.PHOTO, "ai_crop_x1", 1 / 3, float(f"{1 / 3:.15g}"), True),        # float8 text form
    (compare.PHOTO, "ai_crop_y1", 0.12, 0.1200001, False),                     # no tolerance
    (compare.PHOTO, "sort_order", 2 ** 53, 2 ** 53 + 1, False),                # integers never via float
    (compare.OBSERVATION, "ai_selected_at", "2026-12-18T11:00:00+01:00", "2026-12-18T10:00:00Z", True),
    (compare.OBSERVATION, "gps_altitude", 1.0, 1.0 + 4e-7, True),              # the registry's gps rule
    (compare.OBSERVATION, "gps_accuracy", 5.0, 5.0 + 2e-6, False),
    (compare.PHOTO, "gps_source", 0, None, True),                            # local default 0, cloud NULL
    (compare.PHOTO, "gps_source", 1, None, False),
    (compare.PHOTO, "ai_crop_is_custom", True, 1, True),
    (compare.PHOTO, "sort_order", 1, 1.0, True),
    (compare.PHOTO, "captured_at", "2026-12-18T10:00:00Z", "2026-12-18T10:00:00+00:00", True),
    (compare.PHOTO, "captured_at", "2026-12-18T10:00:00+00:00", None, False),
    # Measurement.
    (compare.MEASUREMENT, "length_um", 8.72, 8.72 + 1e-13, True),
    (compare.MEASUREMENT, "length_um", 8.72, 8.46, False),
    (compare.MEASUREMENT, "measurement_type", None, "Manual", True),
    (compare.MEASUREMENT, "gallery_rotation", None, 0, True),
    (compare.MEASUREMENT, "image_id", 8, "8", True),
])
def test_one_answer_per_case(kind, field, left, right, expected):
    assert compare.same(kind, field, left, right) is expected


def test_a_no_baseline_anchor_fill_needs_its_context():
    fill = compare.PhotoContext(baseline_present=False, local_is_anchor_source=True, remote_is_anchor=True)
    instant = "2026-12-18T10:00:00+00:00"
    assert compare.same_photo("captured_at", instant, None, context=fill)
    # A byte-backed photo, a baselined pair, or the other direction: a difference.
    assert not compare.same_photo("captured_at", instant, None, context=compare.PhotoContext(
        baseline_present=False, local_is_anchor_source=False, remote_is_anchor=False))
    assert not compare.same_photo("captured_at", instant, None, context=compare.PhotoContext(
        baseline_present=True, local_is_anchor_source=True, remote_is_anchor=True))
    assert not compare.same_photo("captured_at", None, instant, context=fill)
    assert not compare.same_photo("notes", "a", None, context=fill)


def test_three_way_diff_names_the_side_that_moved():
    rows = compare.diff(compare.PHOTO, ("notes", "measure_color", "stain"),
                        {"notes": "desktop", "measure_color": "#000", "stain": "x"},
                        {"notes": "base", "measure_color": "#000", "stain": "x"},
                        {"notes": "web", "measure_color": "#fff", "stain": "x"})
    assert [(r.field, r.local_changed, r.cloud_changed) for r in rows] == [
        ("notes", True, True), ("measure_color", False, True)]
    assert [(r.field, r.local_changed, r.cloud_changed)
            for r in compare.diff(compare.PHOTO, ("notes",), {"notes": "a"}, None, {"notes": "b"})] == [
        ("notes", True, True)]


def test_rows_compare_by_field_rule():
    assert compare.rows_same(compare.PHOTO, {"notes": "", "gps_source": 0}, {"notes": None, "gps_source": None})
    assert not compare.rows_same(compare.PHOTO, {"notes": "x"}, {"notes": "y"})
    assert not compare.rows_same(compare.PHOTO, {"notes": "x"}, {"notes": "x", "stain": None})


# ── Round 12 item 15: the identical check and the dialog agree ─────────────


@pytest.mark.parametrize("field,desktop,cloud_value", [
    ("measure_color", "#aaaaaa", "#eeeeee"),
    ("notes", "0001", "1"),
])
def test_a_photo_difference_the_identical_check_sees_is_a_dialog_row(two_desktops, tmp_path, field, desktop,
                                                                     cloud_value):
    from tests.test_sync_key_child_identity import ChildCloud, _create_full

    cloud = ChildCloud()
    obs_id, image_id, _m = _create_full(tmp_path, image_type="field")
    assert _push(cloud.client())["errors"] == []
    obs_cloud_id = str(_row("observations", obs_id)["cloud_id"])
    cloud.edit_elsewhere("observation_images", int(_row("images", image_id)["cloud_id"]), **{field: cloud_value})
    _set("images", image_id, **{field: desktop})
    _record(obs_id, ["images"])

    detail = cloud_sync.get_conflict_detail(cloud.client(), obs_id, obs_cloud_id)

    assert not cloud_sync._copies_identical(detail, False, False)
    [pair] = [p for p in detail["image_pairs"] if p.get("local") and p["local"].get("local_id") == image_id]
    # (The fixture's measurement of a field photo is local-only, so the pair's
    # status is measurements_differ; the photo row is what matters here.)
    assert pair["metadata_diff_fields"] == [field]
    assert [row["field"] for row in pair["metadata_diff_details"]] == [field]
