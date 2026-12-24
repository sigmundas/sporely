"""Remote capability probes and metadata-purpose constants.

Relocated verbatim from ``utils/cloud_sync.py`` (the compatibility facade)
in Stage S3 of the cloud-sync extraction.
"""

from __future__ import annotations

from database import observation_sync_state as state
from utils.cloud_sync_impl.errors import ChildInventoryRefusedError, CloudChildVersionsMissingError


def _require_child_versions(client) -> None:
    """Refuse, before anything is read or written, a sync of observations
    with a server that lacks D6 option B (redesign §11, R1): child reads
    select ``row_version`` and every child write is pinned to it; there is
    no fallback. One cached probe per client (``child_versions_ready``);
    every entry point that reads or writes child rows calls this first."""
    probe = getattr(client, 'child_versions_ready', None)
    if callable(probe) and not probe():
        print('[cloud_sync] refused: the cloud lacks child row versions (D6 option B)', flush=True)
        raise CloudChildVersionsMissingError()


def _owner_sync_parents_supported(client) -> bool:
    """True only when the server confirms the owner-sync parent capability.

    Fails closed: a client without the probe, or any probe failure, means no
    owner-sync parent is created, so an older server can never receive a
    metadata-only row its public RPCs would expose.
    """
    probe = getattr(client, '_observation_images_support_metadata_purpose', None)
    if not callable(probe):
        return False
    try:
        return bool(probe())
    except Exception:
        return False


def _remote_metadata_purpose(client, remote_row: dict) -> str | None:
    """A parent's stored purpose: from the row if read, else a targeted read."""
    if 'metadata_purpose' in remote_row:
        return str(remote_row.get('metadata_purpose') or '') or None
    fetch = getattr(client, 'fetch_image_metadata_purpose', None)
    cloud_image_id = str(remote_row.get('id') or '').strip()
    if not callable(fetch) or not cloud_image_id:
        return None
    purpose = fetch(cloud_image_id)
    remote_row['metadata_purpose'] = purpose
    return purpose


METADATA_PURPOSE_OWNER_SYNC = 'owner_sync'


METADATA_PURPOSE_PUBLIC_MICROSCOPY = 'public_microscopy'


def read_child_inventory(client: "SporelyCloudClient", obs_cloud_id, observation_id=None) -> dict:
    """One observation's coherent read (redesign §2): its row, every photo
    (tombstones included) and every measurement of them, from one snapshot.
    Raises :class:`ChildInventoryRefusedError` when the server refuses it
    (not the account's, a foreign child, too large): that observation's
    child sync is refused, never served by separate reads. With the local
    ``observation_id``, the running sync notes the row read (what the privacy
    hold compares with) and whether the read was complete (what a widening
    needs)."""
    inventory = client.get_observation_child_inventory(obs_cloud_id)
    if observation_id is not None:
        state.note_children_read(observation_id, bool((inventory or {}).get('complete')),
                                 (inventory or {}).get('images'))
        state.note_cloud_row(observation_id, (inventory or {}).get('observation'))
    if inventory is None:
        raise ChildInventoryRefusedError(obs_cloud_id, 'missing')
    if not inventory.get('complete'):
        raise ChildInventoryRefusedError(obs_cloud_id, inventory.get('reason'))
    return inventory
