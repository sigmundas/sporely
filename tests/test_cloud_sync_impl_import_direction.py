"""Import-direction rules for ``utils/cloud_sync_impl/`` (Stage S2 of the extraction).

``OWNER_LAYERS`` and ``FACADE_IMPORT_ALLOWLIST`` are the enforced configuration.
Extraction stages extend the layer map as owners appear; an allowlist entry
needs a justification recorded beside it. Neither may be used to weaken the
rules for an existing owner.
"""

from __future__ import annotations

import textwrap
from pathlib import Path

from tools.cloud_sync_import_direction import check_import_direction

ROOT = Path(__file__).resolve().parents[1]

#: Owner module -> layer. An owner may import only owners on a strictly lower layer.
OWNER_LAYERS: dict[str, int] = {
    # Stage S3: leaf and boundary owners.
    "utils.cloud_sync_impl": 0,
    "utils.cloud_sync_impl.common": 0,
    "utils.cloud_sync_impl.errors": 1,
    # R1: the option-B refusal raises a typed error.
    "utils.cloud_sync_impl.capabilities": 2,
    # R2c: the sync lock refuses with a typed error.
    "utils.cloud_sync_impl.sync_lock": 2,
    "utils.cloud_sync_impl.sync_state": 1,
    # Sync-integrity B2: the guarded sync commit is a leaf over the database
    # state store.
    "utils.cloud_sync_impl.sync_commit": 1,
    "utils.cloud_sync_impl.remote_reads": 1,
    # The counters of one sync: a leaf, so the write boundary can count.
    "utils.cloud_sync_impl.sync_summary": 1,
    "utils.cloud_sync_impl.progress": 2,
    "utils.cloud_sync_impl.pull_only": 2,
    "utils.cloud_sync_impl.transport": 2,
    "utils.cloud_sync_impl.image_policy": 2,
    "utils.cloud_sync_impl.tombstones": 3,
    # Stage S4: reconciliation substrate, baseline and calibrations. The pure
    # package (``reconciliation``) sits below every stateful adapter; purity is
    # enforced separately by tests/test_cloud_sync_reconciliation_purity.py.
    "utils.cloud_sync_impl.logs": 0,
    "utils.cloud_sync_impl.local_files": 0,
    # Pure value normalizers sit below the one comparator (redesign S1), which
    # sits below every owner that compares synced values.
    "utils.cloud_sync_impl.reconciliation.values": -1,
    "utils.cloud_sync_impl.reconciliation.compare": 0,
    "utils.cloud_sync_impl.reconciliation.location_precision": 0,
    "utils.cloud_sync_impl.reconciliation.report": 0,
    "utils.cloud_sync_impl.sample_source": 0,
    "utils.cloud_sync_impl.reconciliation.calibrations": 1,
    "utils.cloud_sync_impl.reconciliation.identity": 1,
    "utils.cloud_sync_impl.reconciliation.images": 1,
    "utils.cloud_sync_impl.reconciliation.measurements": 1,
    "utils.cloud_sync_impl.reconciliation.asymmetry": 2,
    "utils.cloud_sync_impl.identity_state": 2,
    "utils.cloud_sync_impl.identity_push": 2,
    "utils.cloud_sync_impl.push_payloads": 2,
    "utils.cloud_sync_impl.image_payloads": 2,
    "utils.cloud_sync_impl.baseline": 4,
    "utils.cloud_sync_impl.media_signature": 4,
    "utils.cloud_sync_impl.location_precision": 5,
    "utils.cloud_sync_impl.preflight": 6,
    "utils.cloud_sync_impl.calibrations": 7,
    # Stage S5: image identity and the remote side of metadata-only anchors.
    "utils.cloud_sync_impl.image_identity": 2,
    "utils.cloud_sync_impl.anchors": 7,
    # Stage S6: images, measurements and derived products. Image owners sit
    # below measurement owners; measurement reconciliation calls mosaic push.
    "utils.cloud_sync_impl.exif": 0,
    "utils.cloud_sync_impl.mosaic_signature": 0,
    # R3: what the derived jobs read, and whether they are owed: read by the
    # widening check (disclosure), the push's selection and the job runner.
    "utils.cloud_sync_impl.job_inputs": 1,
    "utils.cloud_sync_impl.image_files": 1,
    "utils.cloud_sync_impl.status_messages": 1,
    "utils.cloud_sync_impl.pending_images": 3,
    "utils.cloud_sync_impl.original_recovery": 5,
    "utils.cloud_sync_impl.image_pull": 8,
    "utils.cloud_sync_impl.image_push": 8,
    "utils.cloud_sync_impl.measurements": 8,
    "utils.cloud_sync_impl.spore_mosaic": 10,
    # S4b: the automatic jobs (mosaic, spore summaries) with their pending
    # records run the mosaic owner; the measurement repair records and runs
    # them.
    "utils.cloud_sync_impl.jobs": 11,
    "utils.cloud_sync_impl.measurement_reconcile": 12,
    # Stage S7: the conflict-plan model sits above the baseline owner (which
    # must never import it); read-only conflict detail sits above the model.
    # Conflict execution stays in the facade and imports both downward.
    "utils.cloud_sync_impl.conflict_plan": 7,
    "utils.cloud_sync_impl.conflict_detail": 8,
    # Ingestion/location provenance: pure vocabulary and bundle helpers.
    # Its bundle members derive from the field registry (C1), one layer below.
    "utils.cloud_sync_impl.reconciliation.location_provenance": 1,
    # Sync-integrity C1: the observation field registry, a pure leaf every
    # owner that lists observation fields builds on.
    "utils.cloud_sync_impl.reconciliation.fields": 0,
    # Per-record sync keys: the env-gated crash hook is a leaf; observation
    # create identity (adoption, legacy recovery) sits above the payloads.
    "utils.cloud_sync_impl.fault_injection": 0,
    "utils.cloud_sync_impl.observation_identity": 3,
    # Child (image, measurement) create identity builds on the observation
    # owner's key match and sits below the anchor, image and measurement pushes.
    "utils.cloud_sync_impl.child_identity": 5,
    # Pull pairing by sync_key (key holder lookup) sits on the pure values.
    "utils.cloud_sync_impl.pull_identity": 1,
    # Durable observation-delete intent reuses the child owner's settings
    # helper and sits above it.
    "utils.cloud_sync_impl.observation_delete": 6,
    # Installed taxonomy release lookups: a stateful leaf that the identity
    # owners pass into the pure identity classifier.
    "utils.cloud_sync_impl.installed_taxonomy": 0,
    "utils.cloud_sync_impl.identity_refusals": 1,
    # Sync-integrity D3: the save_observation wire (send-once client methods)
    # is a leaf over the errors; the save scheduler (attempt, dispatch,
    # acknowledgement) sits above the baseline, the location-precision
    # guard and the payload owners it composes.
    "utils.cloud_sync_impl.observation_save": 3,
    # Redesign S2: the one write boundary (tickets, send_once) sits on the
    # errors; every writer imports it.
    "utils.cloud_sync_impl.sync_writer": 2,
    "utils.cloud_sync_impl.observation_save_push": 6,
    # The frozen create marker and the single-send INSERT (D0 §10) build the
    # create's phase 2 with the save scheduler, one layer below.
    "utils.cloud_sync_impl.observation_create": 7,
    # Redesign S4: the one decision per linked photo sits below the baseline
    # store (a bulk snapshot never baselines a photo whose local row differs)
    # and the push preflight that classify with it; the writer's child authorization
    # reads the save scheduler's privacy hold; per-row reconciliation acts on
    # both, above the baseline and calibration owners.
    "utils.cloud_sync_impl.photo_decision": 3,
    # S4b: the one decision per linked measurement, beside the photo's; the
    # baseline store and per-row reconciliation classify with it.
    "utils.cloud_sync_impl.measurement_decision": 3,
    # S4b: the disclosure rules (narrowing, widening, the privacy hold) sit
    # on the payloads; the child writer asks them and sits below the create
    # identity owner, which authorizes every child create.
    "utils.cloud_sync_impl.disclosure": 3,
    "utils.cloud_sync_impl.child_writer": 4,
    "utils.cloud_sync_impl.reconcile_child": 8,
    # R4: a resolution as a local rebase decides on the comparison
    # (conflict detail) and builds per-row baselines (reconcile_child).
    # The queued photo removals: a photo's row (reconcile_child) or only its
    # picture; the child reconciler takes over the pictures removed elsewhere.
    "utils.cloud_sync_impl.photo_release": 9,
    "utils.cloud_sync_impl.resolution": 9,
    # R2a part 2: the one per-row child reconciler acts through the photo
    # and measurement writers, the photo byte helpers and the anchors; the
    # mosaic backfill and the measurement repair push through it.
    "utils.cloud_sync_impl.child_reconcile": 10,
}

#: Owner modules allowed to import the facade at runtime (transitional; each
#: entry needs a justification comment). Empty unless a later stage justifies one.
FACADE_IMPORT_ALLOWLIST: frozenset[str] = frozenset()


def test_cloud_sync_impl_import_direction():
    assert check_import_direction(
        ROOT, layers=OWNER_LAYERS, facade_allowlist=FACADE_IMPORT_ALLOWLIST
    ) == []


# --- synthetic cases ---------------------------------------------------------

LAYERS = {"utils.cloud_sync_impl.base": 0, "utils.cloud_sync_impl.upper": 1}


def _pkg(tmp_path: Path, files: dict[str, str]) -> Path:
    pkg = tmp_path / "utils" / "cloud_sync_impl"
    pkg.mkdir(parents=True)
    (tmp_path / "utils" / "__init__.py").write_text("")
    (tmp_path / "utils" / "cloud_sync.py").write_text("")
    (pkg / "__init__.py").write_text("")
    for name, text in files.items():
        (pkg / name).write_text(textwrap.dedent(text))
    return tmp_path


def _check(tmp_path, files, **kwargs):
    return check_import_direction(_pkg(tmp_path, files), layers=kwargs.pop("layers", LAYERS), **kwargs)


def test_clean_owners_pass(tmp_path):
    assert _check(tmp_path, {
        "base.py": "from __future__ import annotations\nimport json\n",
        "upper.py": "from __future__ import annotations\nfrom utils.cloud_sync_impl.base import json\nfrom . import base\n",
    }) == []


def test_top_level_facade_import_fails(tmp_path):
    violations = _check(tmp_path, {"base.py": "from utils.cloud_sync import SporelyCloudClient\n", "upper.py": ""})
    assert any("imports the facade" in v for v in violations)


def test_function_local_facade_import_fails(tmp_path):
    violations = _check(tmp_path, {
        "base.py": "def f():\n    from utils import cloud_sync\n    return cloud_sync\n",
        "upper.py": "",
    })
    assert any("base:2: imports the facade" in v for v in violations)


def test_lazy_importlib_facade_import_fails(tmp_path):
    violations = _check(tmp_path, {
        "base.py": "import importlib\n\ndef f():\n    return importlib.import_module('utils.cloud_sync')\n",
        "upper.py": "",
    })
    assert any("imports the facade" in v for v in violations)


def test_relative_facade_import_fails(tmp_path):
    violations = _check(tmp_path, {"base.py": "from .. import cloud_sync\n", "upper.py": ""})
    assert any("imports the facade" in v for v in violations)


def test_type_checking_import_used_only_in_annotations_passes(tmp_path):
    assert _check(tmp_path, {
        "base.py": textwrap.dedent("""
            from __future__ import annotations
            from typing import TYPE_CHECKING
            if TYPE_CHECKING:
                from utils.cloud_sync import SporelyCloudClient

            def f(client: SporelyCloudClient) -> SporelyCloudClient:
                return client
            """),
        "upper.py": "",
    }) == []


def test_type_checking_import_used_outside_annotations_fails(tmp_path):
    violations = _check(tmp_path, {
        "base.py": textwrap.dedent("""
            from __future__ import annotations
            from typing import TYPE_CHECKING
            if TYPE_CHECKING:
                from utils.cloud_sync import SporelyCloudClient

            def f(client: SporelyCloudClient):
                return isinstance(client, SporelyCloudClient)
            """),
        "upper.py": "",
    })
    assert any("used outside annotations" in v for v in violations)


def test_type_checking_import_without_future_annotations_fails(tmp_path):
    violations = _check(tmp_path, {
        "base.py": textwrap.dedent("""
            from typing import TYPE_CHECKING
            if TYPE_CHECKING:
                from utils.cloud_sync import SporelyCloudClient

            def f(client: SporelyCloudClient):
                return client
            """),
        "upper.py": "",
    })
    assert any("__future__" in v for v in violations)


def test_allowlisted_owner_may_import_facade(tmp_path):
    assert _check(
        tmp_path,
        {"base.py": "from utils import cloud_sync\n", "upper.py": ""},
        facade_allowlist=frozenset({"utils.cloud_sync_impl.base"}),
    ) == []


def test_upward_owner_import_fails(tmp_path):
    violations = _check(tmp_path, {
        "base.py": "def f():\n    from utils.cloud_sync_impl import upper\n    return upper\n",
        "upper.py": "",
    })
    assert any("strictly downward" in v for v in violations)


def test_same_layer_cycle_fails(tmp_path):
    layers = {"utils.cloud_sync_impl.a": 0, "utils.cloud_sync_impl.b": 0}
    violations = _check(tmp_path, {"a.py": "from . import b\n", "b.py": "from . import a\n"}, layers=layers)
    assert len([v for v in violations if "strictly downward" in v]) == 2


def test_undeclared_owner_fails(tmp_path):
    violations = _check(tmp_path, {"base.py": "", "upper.py": "", "stray.py": ""})
    assert any("stray: owner module is not declared" in v for v in violations)


def test_package_init_importing_owner_fails(tmp_path):
    root = _pkg(tmp_path, {"base.py": "", "upper.py": ""})
    (root / "utils" / "cloud_sync_impl" / "__init__.py").write_text("from . import base\n")
    violations = check_import_direction(root, layers=LAYERS)
    assert any("package __init__ imports owner" in v for v in violations)


def test_aliased_import_module_is_rejected(tmp_path):
    violations = _check(tmp_path, {
        "base.py": "from importlib import import_module as load\n\ndef f():\n    return load('utils.cloud_sync')\n",
        "upper.py": "",
    })
    assert any("dynamic import machinery" in v for v in violations)


def test_sys_modules_lookup_is_rejected(tmp_path):
    violations = _check(tmp_path, {
        "base.py": "import sys\nname = 'utils.' + 'cloud_sync'\n\ndef f():\n    return sys.modules[name]\n",
        "upper.py": "",
    })
    assert any("dynamic import machinery `.modules`" in v for v in violations)


def test_locally_defined_type_checking_guard_is_not_trusted(tmp_path):
    violations = _check(tmp_path, {
        "base.py": textwrap.dedent("""
            from __future__ import annotations
            TYPE_CHECKING = True
            if TYPE_CHECKING:
                from utils.cloud_sync import SporelyCloudClient

            def f(client: SporelyCloudClient) -> SporelyCloudClient:
                return client
            """),
        "upper.py": "",
    })
    assert any("imports the facade" in v for v in violations)


def test_rebound_type_checking_guard_is_not_trusted(tmp_path):
    violations = _check(tmp_path, {
        "base.py": textwrap.dedent("""
            from __future__ import annotations
            from typing import TYPE_CHECKING
            TYPE_CHECKING = True
            if TYPE_CHECKING:
                from utils.cloud_sync import SporelyCloudClient

            def f(client: SporelyCloudClient) -> SporelyCloudClient:
                return client
            """),
        "upper.py": "",
    })
    assert any("imports the facade" in v for v in violations)


def test_typing_attribute_guard_is_trusted_only_unmodified(tmp_path):
    source = textwrap.dedent("""
        from __future__ import annotations
        import typing
        {extra}
        if typing.TYPE_CHECKING:
            from utils.cloud_sync import SporelyCloudClient

        def f(client: SporelyCloudClient) -> SporelyCloudClient:
            return client
        """)
    assert _check(tmp_path / "ok", {"base.py": source.format(extra=""), "upper.py": ""}) == []
    violations = _check(tmp_path / "bad", {
        "base.py": source.format(extra="typing.TYPE_CHECKING = True"), "upper.py": "",
    })
    assert any("imports the facade" in v for v in violations)


def test_wildcard_import_voids_type_checking_guard(tmp_path):
    violations = _check(tmp_path, {
        "base.py": textwrap.dedent("""
            from __future__ import annotations
            from typing import TYPE_CHECKING
            from json import *
            if TYPE_CHECKING:
                from utils.cloud_sync import SporelyCloudClient

            def f(client: SporelyCloudClient) -> SporelyCloudClient:
                return client
            """),
        "upper.py": "",
    })
    assert any("imports the facade" in v for v in violations)
