"""The public spore mosaic job: what is served, its retirement and rebuild
(redesign §11.4, owner decisions 2026-12-22).

``spore_measurement_mosaics`` holds one atlas row per pipeline version of an
observation, with a tile row per spore shown. After the job runs, at most one
atlas is served and it shows only current public inputs
(``job_inputs.JobRun.rows``):

- every atlas not proven to show only current inputs is deleted, the stored
  object first and then its row (its tiles go with it), before anything is
  rendered: what the user removed never waits for a rebuild;
- an atlas that already matches is accepted by reads alone;
- an atlas larger than the cloud accepts shows fewer spores, spread evenly
  (``select_atlas_sources``);
- otherwise the atlas is rebuilt. A valid one stays served until its
  replacement is stored, also when the upload fails, and for good when its
  spores cannot be rendered here (a source file is missing).

While a photo or a measurement of the observation is under review, only the
first of these happens (``JobRun.retire_only``, owner decision 2026-12-23 B).

A deletion touches only rows and objects read in this run for this
observation and account, never an object a remaining atlas or a photo names.
A failed read raises before anything is deleted.
"""

from __future__ import annotations

import tempfile
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote

from database.schema import get_images_dir

from utils.cloud_sync_impl.common import _normalize_cloud_media_key
from utils.cloud_sync_impl.errors import (
    CloudSyncError,
    is_cloud_auth_error,
    is_cloud_temporary_unavailable_error,
)
from utils.cloud_sync_impl.image_push import _object_is_stored
from utils.cloud_sync_impl.job_inputs import JobRun, mosaic_measurements
from utils.cloud_sync_impl.sync_writer import WriteNoAnswerError

# Public status codes returned by `_push_spore_mosaic_for_observation`. Kept
# as short kebab-cased strings so callers can aggregate them into counters
# and log them verbatim. Auth / temporary errors are NOT translated to a
# code — they propagate as exceptions so the caller can abort cleanly.
#
# Skip-status differentiation (Phase 2.D): previously every "nothing to
# upload" outcome collapsed into MOSAIC_STATUS_SKIP_MISSING_SOURCE_IMAGES
# regardless of whether the source files were absent, calibration was
# missing, geometry was invalid, or the render loop failed on every
# tile. Each has a different remediation, so callers now branch on:
#
#   * SKIP_MISSING_SOURCE_IMAGES — every eligible item's source file
#     was absent from the local media directory.
#   * SKIP_MISSING_CALIBRATION   — every item lacked both a per-image
#     µm/px calibration and a stored length_um the planner could use.
#   * SKIP_INVALID_GEOMETRY      — every item had degenerate source
#     dimensions or a degenerate p1..p4 axis.
#   * SKIP_NO_USABLE_SOURCES     — the batch was skipped for mixed or
#     otherwise-uncategorised reasons; keeps the generic bucket alive
#     for backfills of pre-instrumented rows.
#   * SKIP_RENDER_FAILURE        — the planner produced tiles but the
#     render loop raised on every one of them.
MOSAIC_STATUS_GENERATED = 'generated'


MOSAIC_STATUS_SKIP_UNCHANGED = 'skip_unchanged'


#: No inputs (no spores, or their data is not public): no mosaic is served.
MOSAIC_STATUS_NONE = 'none'


#: The inputs cannot be rendered here (a source file is missing): the served
#: mosaic stays, because every spore it shows is still an input.
MOSAIC_STATUS_KEPT = 'kept'


#: They cannot be rendered here and nothing valid was served: none is.
MOSAIC_STATUS_NOT_RENDERABLE = 'not_renderable'


#: The observation's photos or measurements are under review: only what may
#: no longer be shown was deleted.
MOSAIC_STATUS_RETIRED_ONLY = 'retired_only'


MOSAIC_STATUS_SKIP_MISSING_SOURCE_IMAGES = 'skip_missing_source_images'


MOSAIC_STATUS_SKIP_MISSING_CALIBRATION = 'skip_missing_calibration'


MOSAIC_STATUS_SKIP_INVALID_GEOMETRY = 'skip_invalid_geometry'


MOSAIC_STATUS_SKIP_RENDER_FAILURE = 'skip_render_failure'


MOSAIC_STATUS_SKIP_NO_USABLE_SOURCES = 'skip_no_usable_sources'


MOSAIC_STATUS_FAIL_BUILD = 'fail_build'


#: A source file is here but cannot be read: tried again, never taken for a
#: missing one.
MOSAIC_STATUS_FAIL_SOURCE_UNREADABLE = 'fail_source_unreadable'


MOSAIC_STATUS_FAIL_UPLOAD = 'fail_upload'


MOSAIC_STATUS_FAIL_MOSAIC_UPSERT = 'fail_mosaic_upsert'


MOSAIC_STATUS_FAIL_NO_MOSAIC_ID = 'fail_no_mosaic_id'


MOSAIC_STATUS_FAIL_TILE_CLEANUP = 'fail_tile_cleanup'


MOSAIC_STATUS_FAIL_TILE_INSERT = 'fail_tile_insert'


MOSAIC_STATUS_FAIL_VERIFY = 'fail_verify'


#: The outcomes whose served state was read back and is the output for the
#: current inputs.
MOSAIC_DONE = frozenset({
    MOSAIC_STATUS_GENERATED, MOSAIC_STATUS_SKIP_UNCHANGED, MOSAIC_STATUS_NONE, MOSAIC_STATUS_KEPT,
    MOSAIC_STATUS_NOT_RENDERABLE,
})


def _classify_mosaic_build_skips(
    skipped: list[tuple[int, str]],
    *,
    include_all_missing_source: bool = True,
) -> str:
    """Bucket the per-item skip reasons from `build_spore_mosaic` into
    one of the ``MOSAIC_STATUS_SKIP_*`` failure codes.

    A batch with a uniform reason maps to a specific code; mixed reasons
    map to ``MOSAIC_STATUS_SKIP_NO_USABLE_SOURCES``. When
    ``include_all_missing_source`` is False (callers who already handled
    the ``sources_from_measurement_rows`` prefilter separately), the
    "source image missing" bucket falls through to the generic code
    instead of hiding actual planner failures.
    """
    if not skipped:
        return MOSAIC_STATUS_SKIP_NO_USABLE_SOURCES
    reasons = {reason for _mid, reason in skipped}
    if (
        include_all_missing_source
        and reasons and all(r == 'source image missing' for r in reasons)
    ):
        return MOSAIC_STATUS_SKIP_MISSING_SOURCE_IMAGES
    if reasons and all(r == 'missing_calibration' for r in reasons):
        return MOSAIC_STATUS_SKIP_MISSING_CALIBRATION
    if reasons and all(r == 'invalid source dims' for r in reasons):
        return MOSAIC_STATUS_SKIP_INVALID_GEOMETRY
    if any(str(r).startswith('render failed:') for r in reasons):
        return MOSAIC_STATUS_SKIP_RENDER_FAILURE
    return MOSAIC_STATUS_SKIP_NO_USABLE_SOURCES


#: Why nothing was rendered, where the same inputs may render next time.
_TRY_AGAIN = frozenset({MOSAIC_STATUS_FAIL_BUILD, MOSAIC_STATUS_SKIP_RENDER_FAILURE})


@dataclass
class ServedMosaic:
    """One atlas row as read, with its tiles by cloud measurement id."""
    row: dict
    tiles: dict[str, dict] = field(default_factory=dict)

    @property
    def id(self) -> str:
        return str(self.row.get('id'))

    @property
    def version(self) -> int:
        return int(self.row.get('version') or 0)

    @property
    def key(self) -> str:
        return _normalize_cloud_media_key(self.row.get('storage_key'))


def _served_mosaics(client, obs_cloud_id: str) -> list[ServedMosaic]:
    """Every atlas of the observation, the one the public pages take first
    (the highest version). Complete, or it raises."""
    rows = client._get_paginated(
        f'spore_measurement_mosaics?observation_id=eq.{obs_cloud_id}&user_id=eq.{client.user_id}'
        '&select=id,observation_id,user_id,version,storage_key,width_px,height_px&order=id.asc')
    served = [ServedMosaic(dict(row)) for row in rows]
    for mosaic in served:
        if str(mosaic.row.get('observation_id')) != str(obs_cloud_id) \
                or str(mosaic.row.get('user_id')) != str(client.user_id) or not mosaic.row.get('id'):
            raise CloudSyncError(f'mosaic read of observation {obs_cloud_id} answered another row; nothing changed')
    if served:
        by_id = {mosaic.id: mosaic for mosaic in served}
        for tile in client._get_paginated(
                f'spore_measurement_mosaic_tiles?mosaic_id=in.({",".join(sorted(by_id))})'
                '&select=measurement_id,mosaic_id,x_px,y_px,w_px,h_px,overlay_json&order=measurement_id.asc'):
            by_id[str(tile['mosaic_id'])].tiles[str(tile['measurement_id'])] = dict(tile)
    return sorted(served, key=lambda mosaic: (mosaic.version, int(mosaic.id)), reverse=True)


def _shows_only(client, mosaic: ServedMosaic, wanted: set[str], shown: tuple[int, str] | None, *,
                interrupted: bool) -> bool:
    """Whether the atlas is stored and every spore in it is proven to be in
    ``wanted``. A tile row goes with its measurement while the pixels stay,
    so the tiles must also be all of the atlas's: as many as this desktop
    recorded when it verified that object (``shown``), or, for any other
    atlas, every cell without a tile is blank in the atlas itself.
    ``interrupted``: an earlier run stopped while it changed what is served,
    so the row may name an object already deleted."""
    if not mosaic.tiles or not set(mosaic.tiles) <= wanted:
        return False
    recorded = shown is not None and shown[1] == mosaic.key
    if (interrupted or not recorded) and not _object_is_stored(client, mosaic.key):
        return False
    return len(mosaic.tiles) == shown[0] if recorded else _blank_without_a_tile(client, mosaic)


def _blank_without_a_tile(client, mosaic: ServedMosaic) -> bool:
    """Whether every cell of the stored atlas that no tile names is empty
    background (a removed spore's pixels are not)."""
    from PIL import Image

    from utils.cloud_spore_mosaic import DEFAULT_BACKGROUND_RGB

    tiles = list(mosaic.tiles.values())
    width, height = int(tiles[0]['w_px']), int(tiles[0]['h_px'])
    named = {(int(tile['x_px']), int(tile['y_px'])) for tile in tiles}
    with tempfile.TemporaryDirectory() as folder:
        path = client._get_media_worker().download_to_file(mosaic.key, Path(folder) / 'atlas.webp')
        with Image.open(path) as image:
            atlas = image.convert('RGB')
    for y in range(0, atlas.height, height):
        for x in range(0, atlas.width, width):
            # (Lossy encoding bleeds a few pixels over a cell's edge.)
            cell = atlas.crop((x + 16, y + 16, x + width - 16, y + height - 16))
            if (x, y) not in named and any(
                    abs(low - empty) > 10 or abs(high - empty) > 10
                    for (low, high), empty in zip(cell.getextrema(), DEFAULT_BACKGROUND_RGB)):
                return False
    return True


def _remove_mosaic_object(client, obs_cloud_id: str, key: str, named: set[str] | frozenset[str]) -> None:
    """Delete one stored atlas of the observation, unless a remaining atlas
    row or a photo names it. (An object already gone is done.)"""
    if not key or key in named:
        return
    if not key.startswith(f'{client.user_id}/{obs_cloud_id}/spore_mosaic'):
        raise CloudSyncError(f'mosaic object {key} is not one of observation {obs_cloud_id}; not deleted')
    client._storage_remove([key])


def _retire(client, run: JobRun, mosaic: ServedMosaic, remaining: list[ServedMosaic]) -> None:
    """Delete one atlas as read: the object, then its row (a crash in between
    leaves the row, whose key the next run deletes again)."""
    run.begin()
    _remove_mosaic_object(client, run.inputs.cloud_id, mosaic.key,
                          run.photo_keys | {other.key for other in remaining})
    client._delete(
        f'spore_measurement_mosaics?id=eq.{mosaic.id}&observation_id=eq.{run.inputs.cloud_id}'
        f'&user_id=eq.{client.user_id}&storage_key=eq.{quote(str(mosaic.row.get("storage_key") or ""), safe="")}',
        write='mosaic.row')
    print(f'[cloud_sync] Mosaic retired obs {run.inputs.observation_id}: version={mosaic.version} '
          f'tiles={len(mosaic.tiles)}', flush=True)


def _push_spore_mosaic_for_observation(client, run: JobRun) -> str:
    """Bring the observation's served mosaic in line with ``run`` (module
    docstring); returns a ``MOSAIC_STATUS_*`` code. Errors of a read or a
    deletion propagate: the job stays owed."""
    from utils.cloud_spore_mosaic import MOSAIC_PIPELINE_VERSION, select_atlas_sources, sources_from_measurement_rows

    inputs = run.inputs
    rows = mosaic_measurements(run.rows) if inputs.spores_public else []
    wanted = {str(row['cloud_id']).strip() for row in rows}
    sources, skipped = sources_from_measurement_rows(rows, image_dir=get_images_dir()) if rows else ([], [])
    for measurement_id, reason in skipped:
        print(f'[cloud_sync]   Mosaic source skip m={measurement_id}: {reason}', flush=True)
    renderable = {str(source.cloud_measurement_id).strip() for source in sources}
    # An atlas too large for the cloud shows fewer spores. ``renderable`` keeps
    # them all: one left out for room is never one that cannot be rendered.
    sources = select_atlas_sources(sources) if sources else sources
    shows = {str(source.cloud_measurement_id).strip() for source in sources}
    if len(shows) < len(renderable):
        print(f'[cloud_sync] Mosaic obs {inputs.observation_id}: shows {len(shows)} of {len(renderable)} spores '
              '(the largest image the cloud accepts)', flush=True)
    # What this desktop last verified: the digest (none while a run changes
    # what is served), the number of tiles and the object (none from an older
    # build).
    signature, count, key = [*inputs.mosaic_evidence.split(':', 2), '', ''][:3]
    shown = (int(count), key) if count.isdigit() else None

    served = _served_mosaics(client, inputs.cloud_id)
    matching = next((mosaic for mosaic in served if mosaic.version == MOSAIC_PIPELINE_VERSION and mosaic.tiles
                     and signature == inputs.digests['mosaic'] and set(mosaic.tiles) == shows
                     and len(rows) == len(inputs.mosaic_rows())), None)
    unchanged = matching is not None
    keep = matching or next((mosaic for mosaic in served if _shows_only(
        client, mosaic, wanted, shown, interrupted=bool(inputs.mosaic_evidence) and not signature)), None)
    for position, mosaic in enumerate(served):
        if mosaic is not keep:
            _retire(client, run, mosaic, [other for other in [*served[position + 1:], keep]
                                          if other is not None and other is not mosaic])
    if run.retire_only:
        return MOSAIC_STATUS_RETIRED_ONLY
    if any(str(reason).startswith('open failed') for _measurement_id, reason in skipped):
        return MOSAIC_STATUS_FAIL_SOURCE_UNREADABLE
    if unchanged:
        status, expected = MOSAIC_STATUS_SKIP_UNCHANGED, keep
    elif not rows:
        status, expected = MOSAIC_STATUS_NONE, None
    else:
        status, expected = _rebuild(client, run, sources, keep, lost=set(keep.tiles) - renderable if keep else set())
        if status not in MOSAIC_DONE:
            return status
    after = _served_mosaics(client, inputs.cloud_id)
    if [(mosaic.id, mosaic.key, set(mosaic.tiles)) for mosaic in after] != (
            [(expected.id, expected.key, set(expected.tiles))] if expected is not None else []):
        return MOSAIC_STATUS_FAIL_VERIFY
    run.served = f'{len(expected.tiles)}:{expected.key}' if expected is not None else ''
    return status


def _rebuild(client, run: JobRun, sources: list, keep: ServedMosaic | None, *, lost: set[str]
             ) -> tuple[str, ServedMosaic | None]:
    """Render and store the atlas; ``(status, the atlas then served)``. A
    valid served one (``keep``) stays when a spore it shows (``lost``), or
    everything, cannot be rendered here."""
    not_renderable = (MOSAIC_STATUS_KEPT, keep) if keep is not None else (MOSAIC_STATUS_NOT_RENDERABLE, None)
    if lost or not sources:
        return not_renderable
    manifest, code = _render(run, sources)
    if manifest is None:
        return (code, None) if code in _TRY_AGAIN else not_renderable
    status, stored = _store(client, run, manifest, keep)
    if stored is not None and keep is not None and stored.id != keep.id:
        _retire(client, run, keep, [stored])
    return status, stored


def _render(run: JobRun, sources: list) -> tuple[object | None, str]:
    """The atlas manifest for ``sources``, or ``(None, why)``."""
    from utils.cloud_spore_mosaic import (
        DEFAULT_TILE_SIZE_PX,
        MOSAIC_PROGRESS_ENCODING,
        MOSAIC_PROGRESS_PLANNING,
        MOSAIC_PROGRESS_RENDERING,
        build_spore_mosaic,
    )

    observation_id = run.inputs.observation_id
    print(f'[cloud_sync] Mosaic start obs {observation_id}: measurements={len(sources)}', flush=True)

    def _mosaic_progress(stage: str, current: int, total: int) -> None:
        if stage == MOSAIC_PROGRESS_PLANNING and current == 0:
            _status(run, "Planning spore mosaic…")
        elif stage == MOSAIC_PROGRESS_RENDERING:
            _status(run, f"Rendering spore mosaic {current}/{total}…" if total > 0 else "Rendering spore mosaic…")
        elif stage == MOSAIC_PROGRESS_ENCODING and current == 0:
            _status(run, "Encoding spore mosaic…")

    try:
        build_result = build_spore_mosaic(sources, tile_size_px=DEFAULT_TILE_SIZE_PX, progress_cb=_mosaic_progress)
    except Exception as exc:
        print(f'[cloud_sync] Mosaic build failed obs {observation_id}: {exc}', flush=True)
        return None, MOSAIC_STATUS_FAIL_BUILD
    manifest = build_result.manifest
    if manifest is None or not manifest.tiles:
        # Distinguish the planner-level "all skipped" categories from
        # the render-level "no tiles rendered" so the operator sees a
        # specific remediation string.  Mixed skips fall through to the
        # generic NO_USABLE_SOURCES bucket rather than MISSING_SOURCE_IMAGES.
        aggregate_skips: list[tuple[int, str]] = list(build_result.skipped)
        aggregate_reason = build_result.reason
        code = _classify_mosaic_build_skips(aggregate_skips)
        for mid, reason in aggregate_skips:
            print(
                f'[cloud_sync]   Mosaic aggregate skip m={mid}: {reason}',
                flush=True,
            )
        print(
            (
                f'[cloud_sync] Mosaic empty obs {observation_id}: '
                f'nothing to upload (reason={aggregate_reason!r}, code={code})'
            ),
            flush=True,
        )
        return None, code

    if any(str(reason).startswith(('open failed', 'render failed')) for _mid, reason in manifest.skipped):
        return None, MOSAIC_STATUS_FAIL_BUILD       # a spore it should show did not render: never a lesser atlas
    for mid, reason in manifest.skipped:
        print(f'[cloud_sync]   Mosaic tile skip m={mid}: {reason}', flush=True)

    timings = getattr(manifest, "timings", None)
    if timings is not None:
        try:
            summary = timings.summary()
        except Exception:
            summary = None
        if summary is not None:
            print(
                f'[cloud_sync] Mosaic timings obs {observation_id}: {summary}',
                flush=True,
            )

    print(
        (
            f'[cloud_sync] Mosaic physical crop plan obs {observation_id}: '
            f'common_crop_um=({manifest.common_crop_width_um:.3f},{manifest.common_crop_height_um:.3f}) '
            f'output_tile=({manifest.tile_width_px},{manifest.tile_height_px})'
        ),
        flush=True,
    )

    # Diagnostic log for the first few tiles so we can see, at a glance,
    # whether the polygon geometry landed for a given observation. Useful
    # when a backfill run "succeeds" but the landing tile still looks
    # empty — the log makes it obvious whether the pipeline is emitting
    # polygon overlays or falling back to bare tiles.
    _DIAG_TILE_LIMIT = 3
    with_polygon = sum(
        1 for tile in manifest.tiles if tile.overlay_json is not None
    )
    print(
        (
            f'[cloud_sync] Mosaic diag obs {observation_id}: '
            f'tiles={len(manifest.tiles)} with_polygon={with_polygon}'
        ),
        flush=True,
    )
    for tile in manifest.tiles[:_DIAG_TILE_LIMIT]:
        diag = tile.diagnostics or {}
        print(
            (
                f'[cloud_sync]   Mosaic diag m={tile.measurement_id} '
                f'p3={diag.get("have_p3")} p4={diag.get("have_p4")} '
                f'gallery_rot={diag.get("gallery_rotation_deg")} '
                f'rot={diag.get("rotation_deg")} '
                f'L_um={diag.get("length_um")} W_um={diag.get("width_um")} '
                f'L_axis_px={diag.get("length_axis_px")} '
                f'W_axis_px={diag.get("width_axis_px")} '
                f'L_pxpum={diag.get("length_axis_px_per_um")} '
                f'W_pxpum={diag.get("width_axis_px_per_um")} '
                f'fallback={diag.get("scale_fallback_reason")} '
                f'natural_um={diag.get("natural_crop_um")} '
                f'common_um={diag.get("common_crop_um")} '
                f'crop_px={diag.get("crop_px")} '
                f'crop_after={diag.get("crop_rect_after_shift")} '
                f'padded=({diag.get("padded_x")},{diag.get("padded_y")}) '
                f'tile=({tile.w_px},{tile.h_px}) '
                f'polygon={diag.get("polygon_present")} '
                f'reason={diag.get("reason_no_polygon")} '
                f'poly_bounds={diag.get("polygon_bounds")}'
            ),
            flush=True,
        )

    return manifest, ''


def _status(run: JobRun, message: str) -> None:
    print(f'[cloud_sync] Mosaic status obs {run.inputs.observation_id}: {message}', flush=True)
    if run.status_cb is not None:
        try:
            run.status_cb(message)
        except Exception:
            pass                        # a progress callback never breaks a job


def _same_tiles(current: ServedMosaic, tiles: list[dict]) -> bool:
    columns = ('x_px', 'y_px', 'w_px', 'h_px', 'overlay_json')
    return {key: [tile.get(c) for c in columns] for key, tile in current.tiles.items()} == {
        str(tile['measurement_id']): [tile.get(c) for c in columns] for tile in tiles}


def _store(client, run: JobRun, manifest, keep: ServedMosaic | None) -> tuple[str, ServedMosaic | None]:
    """Store the rendered atlas over the served one (``keep``) when that is
    this pipeline version's, or in a new row; ``(status, the atlas
    stored)``, ``None`` when it was not.

    A replaced atlas's old object goes after the new object is stored and
    before the row names it: until then the row still says which object to
    delete, so a stop in between never leaves an atlas that was served and
    that nothing names."""
    from utils.cloud_spore_mosaic import MOSAIC_PIPELINE_VERSION, build_storage_key, compute_content_digest

    current = keep if keep is not None and keep.version == MOSAIC_PIPELINE_VERSION else None
    observation_id, obs_cloud_id = run.inputs.observation_id, run.inputs.cloud_id

    def _failed(what: str, exc: Exception, code: str) -> tuple[str, None]:
        if is_cloud_auth_error(exc) or is_cloud_temporary_unavailable_error(exc):
            raise exc
        print(f'[cloud_sync] Mosaic {what} failed obs {observation_id}: {exc}', flush=True)
        return code, None

    # The key names the content, so an immutable cached copy is never stale.
    storage_key = build_storage_key(client.user_id, obs_cloud_id, MOSAIC_PIPELINE_VERSION,
                                    compute_content_digest(manifest.image_bytes))
    tiles = [{'measurement_id': tile.cloud_measurement_id, 'x_px': tile.x_px, 'y_px': tile.y_px,
              'w_px': tile.w_px, 'h_px': tile.h_px, 'overlay_json': tile.overlay_json}
             for tile in manifest.tiles]
    if current is not None and current.key == storage_key and _same_tiles(current, tiles):
        return MOSAIC_STATUS_SKIP_UNCHANGED, current        # the same pixels and tiles: nothing to write
    payload = {
        'observation_id': obs_cloud_id, 'user_id': client.user_id, 'storage_key': storage_key,
        'width_px': manifest.width_px, 'height_px': manifest.height_px, 'tile_size_px': manifest.tile_size_px,
        'version': int(MOSAIC_PIPELINE_VERSION),
        'tile_width_px': int(manifest.tile_width_px) if manifest.tile_width_px > 0 else None,
        'tile_height_px': int(manifest.tile_height_px) if manifest.tile_height_px > 0 else None,
        'common_crop_width_um': float(manifest.common_crop_width_um) if manifest.common_crop_width_um > 0 else None,
        'common_crop_height_um': (float(manifest.common_crop_height_um)
                                  if manifest.common_crop_height_um > 0 else None),
    }
    run.begin()                         # (rendering can take long)
    # The Worker stores an atlas only for a row it can name: a new atlas
    # reserves its row first; a replaced one keeps its old key until the new
    # object is stored.
    mosaic_id = current.id if current is not None else ''
    if current is None:
        try:
            reserved = client._post('spore_measurement_mosaics', payload, write='mosaic.row')
        except Exception as exc:
            return _failed('row reservation', exc, MOSAIC_STATUS_FAIL_MOSAIC_UPSERT)
        mosaic_id = str((reserved or [{}])[0].get('id') or '')
        if not mosaic_id:
            return MOSAIC_STATUS_FAIL_NO_MOSAIC_ID, None

    _status(run, "Uploading spore mosaic…")
    run.begin()
    try:
        client._get_media_worker().put_bytes(
            manifest.image_bytes, storage_key, content_type=manifest.content_type,
            cache_control='public, max-age=31536000, immutable', timeout=120,
            upload_meta={
                'user_id': client.user_id, 'uploaded_at': datetime.now(timezone.utc).isoformat(),
                'uploaded_by': client.user_id, 'upload_mode': 'full', 'upload_variant': 'spore_mosaic',
                'stored_width': str(manifest.width_px), 'stored_height': str(manifest.height_px),
                'stored_bytes': str(len(manifest.image_bytes)),
            },
            options={
                'mosaicId': mosaic_id, 'uploadMode': 'full', 'uploadVariant': 'spore_mosaic',
                'sourceWidth': manifest.width_px, 'sourceHeight': manifest.height_px,
                'storedWidth': manifest.width_px, 'storedHeight': manifest.height_px,
            }, write='media.mosaic_upload',
        )
    except Exception as exc:
        if current is None and not isinstance(exc, WriteNoAnswerError):
            # The reserved row names no stored atlas: it goes (an unanswered
            # upload may have landed; the next run retires the row).
            try:
                _retire(client, run, ServedMosaic({'id': mosaic_id, 'version': payload['version'],
                                                   'storage_key': storage_key}), [keep] if keep else [])
            except Exception as cleanup:
                print(f'[cloud_sync] Mosaic reservation cleanup failed obs {observation_id}: {cleanup}', flush=True)
        return _failed('upload', exc, MOSAIC_STATUS_FAIL_UPLOAD)

    _status(run, "Saving spore mosaic metadata…")
    run.begin()                         # (so can the upload)
    if current is not None:
        if current.key != storage_key:
            _remove_mosaic_object(client, obs_cloud_id, current.key, run.photo_keys)
            run.begin()
        try:
            client._patch(f'spore_measurement_mosaics?id=eq.{mosaic_id}',
                          {**payload, 'updated_at': datetime.now(timezone.utc).isoformat()}, write='mosaic.row')
        except Exception as exc:
            return _failed('row update', exc, MOSAIC_STATUS_FAIL_MOSAIC_UPSERT)
    try:
        # A measurement has one tile whatever atlas it is on (the table's key):
        # the served atlas's tiles go before these are inserted.
        if keep is not None:
            client._delete(f'spore_measurement_mosaic_tiles?mosaic_id=eq.{keep.id}', write='mosaic.row')
    except Exception as exc:
        return _failed('tile cleanup', exc, MOSAIC_STATUS_FAIL_TILE_CLEANUP)
    run.begin()
    try:
        client._post('spore_measurement_mosaic_tiles', [{**tile, 'mosaic_id': mosaic_id} for tile in tiles],
                     write='mosaic.row')
    except Exception as exc:
        return _failed('tile insert', exc, MOSAIC_STATUS_FAIL_TILE_INSERT)
    stored = ServedMosaic({'id': mosaic_id, 'version': payload['version'], 'storage_key': storage_key},
                          {str(tile['measurement_id']): tile for tile in tiles})
    print(f'[cloud_sync] Mosaic done obs {observation_id}: tiles={len(tiles)} '
          f'size={manifest.width_px}x{manifest.height_px} bytes={len(manifest.image_bytes)} '
          f'storage_key={storage_key}', flush=True)
    return MOSAIC_STATUS_GENERATED, stored
