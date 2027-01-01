"""Conflict-dialog review states and their sync-specific mocked fixtures."""
from __future__ import annotations

import base64
import copy
import json

from unittest.mock import patch

from PySide6.QtCore import QBuffer, QByteArray, QIODevice, QPointF
from PySide6.QtGui import QColor, QImage, QPainter

import ui.cloud_conflict_dialog as conflict_ui

from ..context import ReviewContext
from ..registry import ReviewScenario, ScenarioRegistry


VIEWPORT = (1240, 820)


def _fixed_token() -> str:
    def part(value) -> str:
        return base64.urlsafe_b64encode(json.dumps(value).encode()).decode().rstrip("=")

    return (
        f"{part({'alg': 'none'})}."
        f"{part({'sub': 'user-1', 'exp': 4_102_444_800})}.signature"
    )


def _measurement_conflict() -> dict:
    return {
        "status": "values_differ",
        "local_id": 31,
        "cloud_id": "measurement-cloud-31",
        "local_image_id": 8,
        "cloud_image_id": "image-cloud-8",
        "fields": ["length_um", "p1_x", "p2_x"],
        "local_values": {
            "length_um": 8.72,
            "gallery_rotation": 90,
            "p1_x": 3,
            "p2_x": 9,
        },
        "remote_values": {
            "length_um": 8.46,
            "gallery_rotation": 0,
            "p1_x": 2,
            "p2_x": 8,
        },
        "baseline_values": {
            "length_um": 8.46,
            "gallery_rotation": 0,
            "p1_x": 2,
            "p2_x": 8,
        },
        "baseline_available": True,
        "change_origin": "local",
        "geometry_summary": ["length axis moved"],
        "geometry_baseline": "Original geometry",
        "geometry_local": "Length axis moved",
        "geometry_cloud": "Unchanged",
    }


def _default_detail(
    *,
    fields: bool = False,
    measurement: bool = True,
    possible: bool = False,
    identity: bool = False,
) -> dict:
    measurement_conflicts = [_measurement_conflict()] if measurement else []
    pairs = [
        {
            "pairing": "identity_conflict" if identity else "authoritative",
            "match_basis": "cloud_id",
            "status": (
                "identity_conflict"
                if identity
                else ("measurements_differ" if measurement else "same")
            ),
            "identity_conflict_reasons": (
                ["multiple local images share the same cloud ID"] if identity else []
            ),
            "local": {
                "local_id": 8,
                "cloud_id": "image-cloud-8",
                "image_type": "microscope",
                "sort_order": 8,
                "measurement_count": 3,
                "thumbnail_source": "missing.jpg",
            },
            "remote": {
                "local_id": 8,
                "cloud_id": "image-cloud-8",
                "image_type": "microscope",
                "sort_order": 8,
                "measurement_count": 3,
                "thumbnail_source": "cloud/key.webp",
            },
            "measurement_conflicts": measurement_conflicts,
            "measurement_pairs": measurement_conflicts,
        },
        {
            "pairing": "unpaired",
            "status": "possible_match" if possible else "local_only",
            "local": {
                "local_id": 9,
                "image_type": "microscope",
                "sort_order": 9,
                "measurement_count": 0,
                "thumbnail_source": "missing.jpg",
            },
            "remote": None,
            "possible_counterpart": (
                {"cloud_id": "possible-cloud"} if possible else None
            ),
        },
        {
            "pairing": "unpaired",
            "status": "cloud_only",
            "local": None,
            "remote": {
                "cloud_id": "cloud-only",
                "image_type": "field",
                "sort_order": 1,
                "measurement_count": 0,
                "thumbnail_source": "cloud/missing.webp",
            },
        },
    ]
    return {
        "local_id": 593,
        "cloud_id": "902",
        "local_observation": {
            "genus": "Mycena",
            "species": "haematopus",
            "date": "2026-07-19",
            "location": "Oslo",
            "common_name": "",
        },
        "remote_observation": {
            "genus": "Mycena",
            "species": "haematopus",
            "date": "2026-07-19",
            "location": "Oslo",
            "common_name": "Bleeding fairy helmet",
        },
        "field_rows": (
            [
                {
                    "field": "common_name",
                    "label": "Common name",
                    "baseline": "",
                    "local": "",
                    "remote": "Bleeding fairy helmet",
                    "local_changed": False,
                    "remote_changed": True,
                }
            ]
            if fields
            else []
        ),
        "image_pairs": pairs,
        "image_mismatches": [],
        "identity_conflicts": [
            pair for pair in pairs if pair.get("status") == "identity_conflict"
        ],
        "measurement_conflicts": measurement_conflicts,
        "measurement_pairs": measurement_conflicts,
        "baseline_available": True,
        "derived_statistics": (
            {"status": "recompute_from_measurements", "rows": [{}]}
            if measurement
            else None
        ),
        "plan_baseline": {
            "schema_version": 1,
            "local_observation": {},
            "remote_observation": {},
            "local_images": [],
            "remote_images": [],
            "local_measurements": [],
            "remote_measurements": [],
        },
    }


def _drawn_photo(source: str) -> QByteArray:
    """A drawn stand-in for a photo: ``drawn/field-<n>`` or ``drawn/micro-<stain>``."""
    image = QImage(960, 600, QImage.Format_RGB32)
    painter = QPainter(image)
    painter.setRenderHint(QPainter.Antialiasing)
    if "micro" in source:
        ground, wall, inside = (("#f2dcdc", "#9a3b48", "#d9828c") if "congo" in source
                                else ("#e9e3cf", "#4d5580", "#8d93b5"))
        image.fill(QColor(ground))
        painter.setBrush(QColor(inside))
        pen = painter.pen()
        pen.setColor(QColor(wall))
        pen.setWidth(9)
        painter.setPen(pen)
        for x, y in ((210, 190), (460, 150), (720, 230), (320, 430), (580, 400), (810, 470)):
            painter.drawEllipse(QPointF(x, y), 92, 58)
    else:
        number = int(source.rsplit("-", 1)[-1])
        image.fill(QColor(("#40583f", "#5b6a45", "#38504f")[number % 3]))
        painter.setPen(QColor("#6b4a33"))
        painter.fillRect(0, 440, 960, 160, QColor("#6b4a33"))
        for index in range(number + 1):
            x = 480 + (index - number / 2) * 190
            painter.fillRect(int(x) - 14, 250, 28, 210, QColor("#b98579"))
            painter.setBrush(QColor(("#a5524c", "#8f4541", "#b7625a")[index % 3]))
            painter.drawPie(int(x) - 85, 130, 170, 260, 0, 180 * 16)
    painter.end()
    if "upright" in source:
        image = image.copy(255, 0, 450, 600)
    data = QByteArray()
    buffer = QBuffer(data)
    buffer.open(QIODevice.WriteOnly)
    image.save(buffer, "PNG")
    return data


def _start_thumbnail(worker) -> None:
    if str(worker.source).startswith("drawn/"):
        worker.loaded.emit(worker.generation, worker.cache_key, _drawn_photo(worker.source))
    else:
        worker.failed.emit(worker.generation, worker.cache_key, "unavailable")


def _install_fixture(context: ReviewContext) -> None:
    if context.state.get("conflict.fixture-installed"):
        return
    context.enter_fixture(
        patch.object(
            conflict_ui,
            "get_app_settings",
            lambda: {"cloud_access_token": _fixed_token(), "cloud_user_id": "user-1"},
        )
    )
    context.enter_fixture(
        patch.object(
            conflict_ui.ConflictDetailWorker,
            "start",
            lambda self: self.run(),
        )
    )
    context.enter_fixture(
        patch.object(
            conflict_ui.ConflictThumbnailWorker,
            "start",
            _start_thumbnail,
        )
    )
    context.state["conflict.fixture-installed"] = True


def _dialog(context: ReviewContext, detail: dict):
    _install_fixture(context)
    # The dialog defers its worker start through Qt. Keep this scenario's detail
    # provider alive beyond construction so the queued start sees the fixture.
    context.enter_fixture(
        patch.object(
            conflict_ui,
            "get_conflict_detail",
            lambda *_args, **_kwargs: copy.deepcopy(detail),
        )
    )
    conflict = {"local_id": 593, "cloud_id": "902"}
    dialog = conflict_ui.CloudConflictDialog(conflicts=[conflict])
    context.app.processEvents()
    # The production worker is asynchronous. The legacy renderer replaced
    # QThread.start with a synchronous run, but the dialog now sets its loading
    # state immediately after start returns. Deliver the deterministic result
    # through the production completion handler to establish the intended UI.
    dialog._detail_loaded(
        dialog._selection_generation,
        dialog._key(conflict),
        copy.deepcopy(detail),
    )
    context.app.processEvents()
    return dialog


def _mixed(context: ReviewContext):
    dialog = _dialog(context, _default_detail(fields=True, measurement=True))
    dialog._set_choice("field:common_name", "cloud")
    dialog._set_choice("measurement:31", "local")
    dialog._set_choice("image:local:9", "upload")
    dialog._set_choice("image:cloud:cloud-only", "keep_cloud")
    dialog._update_apply_enabled()
    context.app.processEvents()
    # The scenario shows a fully chosen plan: every choice key it sets exists.
    missing = [key for key in ("field:common_name", "measurement:31", "image:local:9", "image:cloud:cloud-only")
               if key not in dialog._choice_groups]
    if missing:
        raise AssertionError(f"mixed-plan scenario: no choice named {missing}")
    return dialog


def _field_only(context: ReviewContext):
    detail = _default_detail(fields=True, measurement=False)
    detail["image_pairs"] = []
    # The photo needs no choice; it is there to recognise the observation by.
    photo = {"image_type": "field", "sort_order": 0, "thumbnail_source": "drawn/upright-field-2", "cloud_id": "field-one"}
    detail["photo_pairs"] = [{"status": "same", "pairing": "authoritative",
                              "local": {**photo, "local_id": 1}, "remote": photo}]
    return _dialog(context, detail)


def _local_cloud_images(context: ReviewContext):
    return _dialog(context, _default_detail(measurement=False))


def _moved_photo_detail() -> dict:
    """A photo the web moved to this observation while this device's copy is
    in another one, and a measurement deleted here and changed in the cloud."""
    detail = _default_detail(measurement=False)
    deleted = {
        **_measurement_conflict(), "status": "cloud_only", "local_id": None, "local_image_id": None,
        "local_values": None, "change_origin": "added_cloud", "geometry_local": "Missing", "deleted_here": True,
    }
    measured = {
        **detail["image_pairs"][0], "status": "measurements_differ",
        "measurement_conflicts": [deleted], "measurement_pairs": [deleted],
    }
    moved = {
        **detail["image_pairs"][2],
        "held_copy": {
            "local_id": 41, "observation_id": 580, "image_type": "field", "sort_order": 2,
            "measurement_count": 0, "title": "Mycena galopus", "date": "2026-07-12",
            "thumbnail_source": "missing.jpg",
        },
    }
    detail["image_pairs"] = [moved, measured]
    detail["measurement_conflicts"] = detail["measurement_pairs"] = [deleted]
    return detail


def _moved_photo(context: ReviewContext):
    return _dialog(context, _moved_photo_detail())


def _geometry(context: ReviewContext):
    return _dialog(context, _default_detail())


def _possible_match(context: ReviewContext):
    return _dialog(context, _default_detail(measurement=False, possible=True))


def _identity(context: ReviewContext):
    return _dialog(context, _default_detail(measurement=False, identity=True))


def _incomplete(context: ReviewContext):
    dialog = _dialog(context, _default_detail())
    dialog._merge_action.trigger()
    context.app.processEvents()
    return dialog


def _progress(context: ReviewContext):
    dialog = _dialog(context, _default_detail(fields=True))
    dialog._keep_local_btn.click()
    dialog._show_status("Applying selected changes…", "info")
    context.app.processEvents()
    return dialog


def _image_order(context: ReviewContext):
    detail = _default_detail(measurement=False)
    detail["image_pairs"] = [
        {
            "status": "same",
            "pairing": "authoritative",
            "local": {
                "local_id": 8,
                "cloud_id": "image-cloud-8",
                "image_type": "microscope",
                "sort_order": 5,
                "measurement_count": 0,
            },
            "remote": {
                "local_id": 8,
                "cloud_id": "image-cloud-8",
                "image_type": "microscope",
                "sort_order": 3,
                "measurement_count": 0,
            },
            "metadata_diff_details": [],
            "measurement_pairs": [],
            "presentation_differences": [
                {
                    "field": "sort_order",
                    "local": 5,
                    "remote": 3,
                    "automatic_policy": "local_desktop",
                }
            ],
        }
    ]
    dialog = _dialog(context, detail)
    dialog._show_matching_action.setChecked(True)
    context.app.processEvents()
    return dialog


def _dependents_detail() -> dict:
    """A taxon conflict with the assessment shown as its dependent unit (the
    category and per-country values as one bundle), a point conflict with
    its country, and a citation conflict outside the per-field list (rows
    as ``get_conflict_detail`` builds them)."""
    detail = _default_detail(measurement=False)
    detail["image_pairs"] = []

    def row(field, label, baseline, local, remote, **extra):
        return {"field": field, "label": label, "baseline": baseline, "local": local, "remote": remote,
                "local_changed": local != baseline, "remote_changed": remote != baseline, **extra}

    detail["field_rows"] = [
        row("genus", "Genus", "Amanita", "Mycena", "Cortinarius", unit="identity"),
        row("gps_latitude", "Latitude", 60.1, 51.1, 52.37, unit="point", bundle="location"),
        row("gps_longitude", "Longitude", 10.2, 10.4, 4.9, unit="point", bundle="location"),
        row("red_list_category", "Red list category", "LC", "EN", "VU", unit="assessment",
            bundle="assessment", bundle_leader=True, dependent_of="identity"),
        row("red_list_categories_json", "Red list categories json", None, None, {"NO": "VU"},
            unit="assessment", bundle="assessment", bundle_leader=False, dependent_of="identity"),
        row("country_code", "Country code", "NO", "NO", "NL", unit="geography",
            dependent_of="point", cleared_with_dependency=True),
        row("citation", "Citation", "Ås 2026", "Ås 2026a", "Ås 2026b", unit="citation"),
    ]
    return detail


def _dependents(context: ReviewContext):
    dialog = _dialog(context, _dependents_detail())
    dialog._set_choice("field:genus", "local")
    dialog._set_choice("field:gps_latitude", "cloud")
    context.app.processEvents()
    return dialog


def _dependents_choices(context: ReviewContext):
    return _dependents(context)


def _whole_photo_detail() -> dict:
    """One photo changed on both sides, in different fields: one whole-photo
    choice, with what each side sends or replaces (owner refinement
    2026-12-18)."""
    detail = _default_detail(measurement=False)
    pair = dict(detail["image_pairs"][0])
    pair["status"] = "metadata_differs"
    pair["metadata_diff_details"] = [
        {"field": "notes", "local": "Clamp connections at every septum", "remote": "Clamps present",
         "baseline": "Clamps present", "change_origin": "local"},
        {"field": "stain", "local": "Congo red", "remote": "Melzer's reagent", "baseline": "Congo red",
         "change_origin": "cloud"},
        {"field": "mount_medium", "local": "Water", "remote": "KOH 3%", "baseline": "Glycerol",
         "change_origin": "both"},
    ]
    detail["image_pairs"] = [pair]
    return detail


def _two_sides_detail() -> dict:
    """Field photos on both sides, one only here and one only in the cloud,
    two written fields, and a microscope photo with other details."""
    detail = _whole_photo_detail()
    micro = copy.deepcopy(detail["image_pairs"][0])
    micro["local"]["thumbnail_source"] = "drawn/micro-congo"
    micro["remote"]["thumbnail_source"] = "drawn/micro-melzer"
    micro["measurement_conflicts"] = micro["measurement_pairs"] = [{
        **_measurement_conflict(),
        "local_values": {"length_um": 8.4, "width_um": 5.1}, "remote_values": {"length_um": 8.9, "width_um": 5.1},
    }]

    def photo(number: int) -> dict:
        return {"image_type": "field", "sort_order": number, "measurement_count": 0,
                "thumbnail_source": f"drawn/field-{number}"}

    detail["image_pairs"] = [
        {"status": "same", "pairing": "authoritative", "measurement_pairs": [],
         "local": {**photo(2), "local_id": 1, "cloud_id": "field-one"},
         "remote": {**photo(2), "local_id": 1, "cloud_id": "field-one"}},
        {"status": "local_only", "pairing": "unpaired", "local": {**photo(3), "local_id": 2}, "remote": None},
        {"status": "cloud_only", "pairing": "unpaired", "local": None,
         "remote": {**photo(0), "cloud_id": "field-two"}},
        micro,
    ]
    detail["field_rows"] = [
        {"field": "common_name", "label": "Common name", "baseline": "", "local": "",
         "remote": "Bleeding fairy helmet", "local_changed": False, "remote_changed": True},
        {"field": "habitat", "label": "Habitat", "baseline": "On a stump", "local": "On a birch stump",
         "remote": "On a mossy birch stump", "local_changed": True, "remote_changed": True},
    ]
    return detail


def _two_sides(context: ReviewContext):
    dialog = _dialog(context, _two_sides_detail())
    for key, value in (("image:local:2", "upload"), ("image:cloud:field-two", "download"),
                       ("field:common_name", "cloud"), ("image_metadata:8", "local"), ("measurement:31", "local")):
        if key not in dialog._choice_groups:
            raise AssertionError(f"two-sides scenario: no choice named {key}")
        dialog._set_choice(key, value)
    context.app.processEvents()
    return dialog


def _whole_photo(context: ReviewContext):
    dialog = _dialog(context, _whole_photo_detail())
    # Show the photo's differences, its consequences and its choice.
    context.app.processEvents()
    bar = dialog._scroll.verticalScrollBar()
    bar.setValue(bar.maximum())
    context.app.processEvents()
    return dialog


def register_conflict_scenarios(registry: ScenarioRegistry) -> None:
    scenarios = (
        ReviewScenario(
            id="conflict.local-changes",
            group="conflict",
            title="Mixed field and measurement choices",
            description="Cloud field changes and local measurement changes are resolved together.",
            viewport=VIEWPORT,
            build=_mixed,
        ),
        ReviewScenario(
            id="conflict.field",
            group="conflict",
            title="Observation field conflict",
            description="A field-only conflict requires an explicit per-field choice.",
            viewport=VIEWPORT,
            build=_field_only,
        ),
        ReviewScenario(
            id="conflict.local-cloud-images",
            group="conflict",
            title="Local-only and cloud-only images",
            description="Unpaired local and cloud media remain visible as explicit choices.",
            viewport=VIEWPORT,
            build=_local_cloud_images,
        ),
        ReviewScenario(
            id="conflict.moved-photo",
            group="conflict",
            title="Photo moved in the cloud, measurement deleted here",
            description="This device's copy can be moved here; the deleted measurement can be deleted in the cloud.",
            viewport=(1240, 1100),
            build=_moved_photo,
        ),
        ReviewScenario(
            id="conflict.moved-photo-dark-nb",
            group="conflict",
            title="Photo moved in the cloud, dark, Norwegian",
            description="The same choices in the dark theme with Norwegian labels.",
            viewport=(1240, 1100),
            build=_moved_photo,
            theme="dark",
            locale="nb_NO",
        ),
        ReviewScenario(
            id="conflict.moved-photo-small-de",
            group="conflict",
            title="Photo moved in the cloud, small window, German",
            description="The same choices in a small window with German labels.",
            viewport=(900, 640),
            build=_moved_photo,
            locale="de_DE",
        ),
        ReviewScenario(
            id="conflict.geometry",
            group="conflict",
            title="Scientific geometry difference",
            description="A measurement axis geometry conflict exposes the scientific detail.",
            viewport=VIEWPORT,
            build=_geometry,
        ),
        ReviewScenario(
            id="conflict.possible-match",
            group="conflict",
            title="Possible image match warning",
            description="An uncertain unpaired image match is presented without asserting identity.",
            viewport=VIEWPORT,
            build=_possible_match,
        ),
        ReviewScenario(
            id="conflict.identity",
            group="conflict",
            title="Identity conflict with Apply disabled",
            description="Ambiguous cloud identity blocks applying an unsafe merge plan.",
            viewport=VIEWPORT,
            build=_identity,
        ),
        ReviewScenario(
            id="conflict.incomplete-plan",
            group="conflict",
            title="Incomplete plan with Apply disabled",
            description="The safe-additions preset leaves a measurement decision unresolved.",
            viewport=VIEWPORT,
            build=_incomplete,
        ),
        ReviewScenario(
            id="conflict.progress",
            group="conflict",
            title="Active apply progress",
            description="The dialog reports active application without a confirmation popup.",
            viewport=VIEWPORT,
            build=_progress,
        ),
        ReviewScenario(
            id="conflict.image-order",
            group="conflict",
            title="Image-order-only informational state",
            description="Presentation-only image ordering remains informational and nonblocking.",
            viewport=VIEWPORT,
            build=_image_order,
        ),
        ReviewScenario(
            id="conflict.dependents",
            group="conflict",
            title="Assessment, country and other field rows",
            description="Dependent rows follow the taxon and location choices; a citation row stands alone.",
            viewport=VIEWPORT,
            build=_dependents,
        ),
        ReviewScenario(
            id="conflict.dependents-choices",
            group="conflict",
            title="Dependent row choosers",
            description="The assessment and country choosers follow the taxon and location choices.",
            viewport=(1240, 1500),
            build=_dependents_choices,
        ),
        ReviewScenario(
            id="conflict.dependents-choices-nb",
            group="conflict",
            title="Dependent row choosers in Norwegian, dark",
            description="The dependent choosers with Norwegian hints in the dark theme.",
            viewport=(1240, 1500),
            build=_dependents_choices,
            theme="dark",
            locale="nb_NO",
        ),
        ReviewScenario(
            id="conflict.dependents-small-dark-nb",
            group="conflict",
            title="Dependent rows, small window, dark, Norwegian",
            description="The dependent rows at a small size in the dark theme with a long-string locale.",
            viewport=(900, 640),
            build=_dependents,
            theme="dark",
            locale="nb_NO",
        ),
        ReviewScenario(
            id="conflict.dependents-de",
            group="conflict",
            title="Dependent rows in German",
            description="The dependent rows with German labels.",
            viewport=VIEWPORT,
            build=_dependents,
            locale="de_DE",
        ),
        ReviewScenario(
            id="conflict.light",
            group="conflict",
            title="Conflict dialog in light mode",
            description="The mixed conflict state uses the real application light theme.",
            viewport=VIEWPORT,
            build=_mixed,
            theme="light",
        ),
        ReviewScenario(
            id="conflict.dark",
            group="conflict",
            title="Conflict dialog in dark mode",
            description="The mixed conflict state uses the real application dark theme.",
            viewport=VIEWPORT,
            build=_mixed,
            theme="dark",
        ),
    )
    scenarios += tuple(
        ReviewScenario(
            id=f"conflict.whole-photo{suffix}",
            group="conflict",
            title=f"Whole-photo choice and its consequences{title}",
            description="One photo changed on both sides in different fields: what each choice sends or replaces.",
            viewport=size,
            build=_whole_photo,
            **extra,
        )
        for suffix, title, size, extra in (
            ("", "", VIEWPORT, {}),
            ("-nb-dark", " (nb_NO, dark)", VIEWPORT, {"locale": "nb_NO", "theme": "dark"}),
            ("-de-small", " (de_DE, small window)", (900, 700), {"locale": "de_DE"}),
        )
    )
    scenarios += tuple(
        ReviewScenario(
            id=f"conflict.two-sides{suffix}",
            group="conflict",
            title=f"Two sides with field photos{title}",
            description="Large field photos, one-sided photos, marked differences and one choice left.",
            viewport=size,
            build=_two_sides,
            **extra,
        )
        for suffix, title, size, extra in (
            ("", "", VIEWPORT, {}),
            ("-tall-dark", " (dark, tall window)", (1240, 1150), {"theme": "dark"}),
            ("-nb", " (nb_NO, tall window)", (1240, 1150), {"locale": "nb_NO"}),
            ("-de-small", " (de_DE, small window)", (900, 640), {"locale": "de_DE"}),
        )
    )
    for scenario in scenarios:
        registry.register(scenario)
