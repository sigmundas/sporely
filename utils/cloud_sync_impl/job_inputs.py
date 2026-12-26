"""What the derived jobs of an observation read, and whether they are owed
(redesign §11.4 "R3 in detail").

The jobs publish two outputs derived from an observation's measurements: the
public spore mosaic and the structured spore summaries. Their inputs are one
set of local rows (:func:`public_measurement_rows`): measurements linked to a
cloud row, on a microscope photo linked to a cloud row that is not removed. A
measurement kept only on this device, or on a photo kept here, has no link
and is never an input.

A job is **owed** when no verified output is recorded for the observation's
current cloud binding and the digest of its current inputs
(``observation_sync_job_outputs``, written only by ``jobs`` after it read
back what is served). Nothing records "owed": an edit, a pull, a removal, a
relink or a replaced source file changes the digest or the binding. A leaf:
the save's widening check, the push's selection and the job runner read it.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from typing import Callable

from database import observation_sync_state as state
from utils.cloud_sync_impl.mosaic_signature import _local_spore_mosaic_signature
from utils.spore_summary import compute_observation_spore_summaries
from utils.spore_summary_sync import _SUMMARY_MATERIAL_FIELDS

_MOSAIC_GEOMETRY = ('length_um', 'width_um', 'p1_x', 'p1_y', 'p2_x', 'p2_y')
_MOSAIC_TYPES = frozenset({'', 'manual', 'spore', 'spores'})


@dataclass(frozen=True)
class JobInputs:
    """One observation's job inputs, read on one connection."""
    observation_id: int
    cloud_id: str
    link_generation: int
    spores_public: bool                 # the disclosure the observation will have after its save
    rows: list[dict] = field(default_factory=list)
    digests: dict[str, str] = field(default_factory=dict)       # by job
    recorded: dict[str, dict] = field(default_factory=dict)     # verified outputs, by job
    mosaic_evidence: str = ''           # observations.mosaic_signature

    def mosaic_rows(self) -> list[dict]:
        return mosaic_measurements(self.rows) if self.spores_public else []

    def owed(self) -> list[str]:
        return [job for job, digest in self.digests.items() if not self._acknowledged(job, digest)]

    def _acknowledged(self, job: str, digest: str) -> bool:
        output = self.recorded.get(job) or {}
        return (output.get('cloud_id'), output.get('link_generation'), output.get('input_digest')) == (
            self.cloud_id, self.link_generation, digest)


class JobHeld(Exception):
    """The job may not start or go on now; nothing further was changed."""


@dataclass
class JobRun:
    """One job's run: its inputs, what it may use, and its permission."""
    inputs: JobInputs
    rows: list[dict]                    # the input rows the cloud holds on a live photo
    begin: Callable[[], None]           # raises JobHeld; called before each change of what is served
    photo_keys: frozenset[str] = frozenset()    # storage keys the observation's photos name
    status_cb: Callable[[str], None] | None = None
    retire_only: bool = False           # delete an outdated mosaic; render and upload nothing
    served: str = ''                    # the mosaic served afterwards: ``<tiles>:<storage key>``


def public_measurement_rows(cursor, observation_id: int) -> list[dict]:
    """The measurements both jobs may publish (module docstring), with the
    photo context they read."""
    return _public_rows_by_observation(cursor, int(observation_id)).get(int(observation_id), [])


def _public_rows_by_observation(cursor, observation_id: int | None = None) -> dict[int, list[dict]]:
    """The public measurement rows of one observation, or of every one (one
    query: the push's selection reads all of them)."""
    # (A photo here whose removal is still queued loses only its picture:
    # its measurements stay, ``photo_release``.)
    not_removed = ("AND NOT EXISTS (SELECT 1 FROM image_tombstones t WHERE t.deleted_cloud_id = i.cloud_id "
                   "AND (t.delete_synced_at IS NOT NULL OR COALESCE(t.intent, '') <> 'local'))"
                   if state._table_exists(cursor, 'image_tombstones') else '')
    result = cursor.execute(
        f"""
        SELECT i.observation_id, m.id, m.image_id, m.length_um, m.width_um, m.measurement_type, m.measured_at,
               m.p1_x, m.p1_y, m.p2_x, m.p2_y, m.p3_x, m.p3_y, m.p4_x, m.p4_y,
               m.gallery_rotation, m.cloud_id,
               i.cloud_id AS image_cloud_id, i.filepath AS image_filepath,
               i.scale_microns_per_pixel, i.resample_scale_factor,
               i.mount_medium, i.stain, i.sample_type, i.contrast, i.micro_category
        FROM spore_measurements m JOIN images i ON i.id = m.image_id
        WHERE {'i.observation_id = ? AND' if observation_id is not None else ''} i.image_type = 'microscope'
          AND TRIM(COALESCE(i.cloud_id, '')) <> '' AND TRIM(COALESCE(m.cloud_id, '')) <> ''
          {not_removed}
        ORDER BY m.id
        """, () if observation_id is None else (int(observation_id),))
    names = [column[0] for column in result.description][1:]
    rows: dict[int, list[dict]] = {}
    for owner, *values in result.fetchall():
        rows.setdefault(int(owner or 0), []).append(dict(zip(names, values)))
    return rows


def mosaic_measurements(rows: list[dict]) -> list[dict]:
    """The spores of ``rows`` a mosaic can show: measured, with an axis."""
    return [row for row in rows if all(row.get(key) is not None for key in _MOSAIC_GEOMETRY)
            and str(row.get('measurement_type') or '').lower() in _MOSAIC_TYPES]


def _summary_digest(rows: list[dict]) -> str:
    """The content of the summaries computed from ``rows`` (no timestamp)."""
    content = [{key: summary.get(key) for key in _SUMMARY_MATERIAL_FIELDS}
               for summary in compute_observation_spore_summaries(observation_id=0, measurements=rows)]
    return hashlib.sha256(json.dumps(content, sort_keys=True, default=str).encode('utf-8')).hexdigest()


def load_job_inputs(cursor, observation_id: int) -> JobInputs | None:
    """The current job inputs of a linked observation, with the digest of
    each job's; ``None`` when it is gone or not linked."""
    observation_id = int(observation_id)
    row = cursor.execute('SELECT cloud_id, sync_link_generation, spore_data_visibility, mosaic_signature '
                         'FROM observations WHERE id = ?', (observation_id,)).fetchone()
    if row is None or not str(row[0] or '').strip():
        return None
    return _job_inputs(observation_id, row, public_measurement_rows(cursor, observation_id),
                       state.job_outputs(cursor, observation_id))


def _job_inputs(observation_id: int, row, rows: list[dict], recorded: dict[str, dict]) -> JobInputs:
    """``row``: cloud id, link generation, spore data visibility, mosaic signature."""
    public = str(row[2] or 'public').strip().lower() == 'public'
    return JobInputs(
        observation_id=observation_id, cloud_id=str(row[0]).strip(), link_generation=int(row[1] or 0),
        spores_public=public, rows=rows,
        digests={
            # (The mosaic's own signature: the rows, the photos' scale and
            # source-file generation, the pipeline version, the visibility.)
            'mosaic': _local_spore_mosaic_signature(
                observation_id, mosaic_measurements(rows) if public else [],
                {'spore_data_visibility': 'public' if public else 'private'}),
            'spore_summary': _summary_digest(rows),
        },
        recorded=recorded, mosaic_evidence=str(row[3] or '').strip(),
    )


def owed_jobs(cursor, observation_id: int) -> list[str]:
    """The jobs of an observation without a verified output for its current
    inputs."""
    inputs = load_job_inputs(cursor, observation_id)
    return inputs.owed() if inputs is not None else []


def owed_observation_ids(cursor) -> list[int]:
    """Every linked observation that owes a job (a media push visits them).
    Read in a few queries for all of them, never one set per observation: the
    push runs beside a busy UI, where each database call may wait."""
    candidates = cursor.execute(
        "SELECT o.id, o.cloud_id, o.sync_link_generation, o.spore_data_visibility, o.mosaic_signature "
        "FROM observations o WHERE TRIM(COALESCE(o.cloud_id, '')) <> '' AND ("
        "TRIM(COALESCE(o.mosaic_signature, '')) <> '' "
        "OR EXISTS (SELECT 1 FROM observation_sync_job_outputs j WHERE j.observation_id = o.id) "
        "OR o.id IN (SELECT i.observation_id FROM images i JOIN spore_measurements m ON m.image_id = i.id "
        "WHERE i.image_type = 'microscope' "
        "AND TRIM(COALESCE(m.cloud_id, '')) <> '')) ORDER BY o.id").fetchall()
    if not candidates:
        return []
    rows = _public_rows_by_observation(cursor)
    recorded = state.all_job_outputs(cursor)
    return [int(row[0]) for row in candidates
            if _job_inputs(int(row[0]), tuple(row)[1:], rows.get(int(row[0]), []),
                           recorded.get(int(row[0]), {})).owed()]
