"""Read-only lookups in the installed taxonomy release (a stateful leaf owner).

The pure reconciliation package does no I/O, so a pure decision that needs the
installed release receives the lookup as an argument (for example
``_classify_identity_sync_change(..., release_resolves_tuple=...)``). Callers
pass ``_installed_release_resolves_tuple`` from here.
"""

from __future__ import annotations


def _installed_release_resolves_tuple(
    source_system: str, namespace: str, external_id: str, sporely_taxon_id: int,
) -> bool:
    """Whether the installed taxonomy release still maps the provider tuple to
    ``sporely_taxon_id`` (or to the association primary that id belongs to).

    Any failure, a missing artifact or a different mapping is False: a proof
    recorded under an older release is not re-asserted on its own say-so.
    """
    try:
        from database.taxon_lookup import association_primary_id, resolve_installed_external_identity
        from utils.vernacular_utils import resolve_vernacular_db_path
        db_path = resolve_vernacular_db_path()
        resolved = resolve_installed_external_identity(
            db_path, source_system=source_system, namespace=namespace, external_id=external_id,
        )
        if resolved is None:
            return False
        accepted = {int(sporely_taxon_id), association_primary_id(db_path, int(sporely_taxon_id))}
        return int(resolved.sporely_taxon_id) in accepted
    except Exception:
        return False
