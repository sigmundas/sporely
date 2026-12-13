"""The cloud's refusals of a desktop taxonomy identity, per cloud observation.

The desktop's taxonomy release holds Sporely IDs that the cloud's scoped
release lacks. The guarded identification RPC refuses those with ``22023``
(`CloudSyncTaxonIdentityMixin._is_missing_from_cloud_release`), and the push
keeps the cloud row as it was or preserves the provider tuple
(`_preserve_identity_missing_from_cloud_release`). The desktop identity and
the cloud identity then differ for a reason no further push can change.

When that happens the push writes down which local identity the cloud refused
and which identity the cloud held afterwards. Change detection
(`_classify_identity_sync_change`) and the local-change check
(`_local_has_real_changes_since_snapshot`) treat that exact pair as settled,
so a full pull does not mark the observation dirty again on every run
(2026-12-13). A different local identity or a different cloud identity does
not match the record. A later successful identity RPC for the observation
removes it.

The record is local state in the settings table, one key per cloud
observation; it is never sent to the cloud.
"""

from __future__ import annotations

import json

from database.models import SettingsDB

IDENTITY_RELEASE_REFUSAL_SETTING_PREFIX = 'sporely_cloud_identity_release_refusal_'


def _identity_release_refusal_setting_key(cloud_id: str) -> str:
    return f'{IDENTITY_RELEASE_REFUSAL_SETTING_PREFIX}{str(cloud_id or "").strip()}'


def _load_identity_release_refusal(cloud_id: str) -> dict:
    if not str(cloud_id or '').strip():
        return {}
    raw = str(SettingsDB.get_setting(_identity_release_refusal_setting_key(cloud_id), '') or '').strip()
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
    except (TypeError, ValueError):
        return {}
    return parsed if isinstance(parsed, dict) else {}


def record_identity_release_refusal(cloud_id: str, *, local_key: str, cloud_key: str) -> None:
    """Record that the cloud refused ``local_key`` while it held ``cloud_key``."""
    cloud_value = str(cloud_id or '').strip()
    local_value = str(local_key or '').strip()
    if not cloud_value or not local_value:
        return
    record = {'local': local_value, 'cloud': str(cloud_key or '').strip()}
    if _load_identity_release_refusal(cloud_value) == record:
        return
    SettingsDB.set_setting(
        _identity_release_refusal_setting_key(cloud_value),
        json.dumps(record, ensure_ascii=True, sort_keys=True, separators=(',', ':')),
    )


def clear_identity_release_refusal(cloud_id: str) -> None:
    """Forget a recorded refusal (the cloud accepted an identity since)."""
    cloud_value = str(cloud_id or '').strip()
    if not cloud_value or not _load_identity_release_refusal(cloud_value):
        return
    SettingsDB.set_setting(_identity_release_refusal_setting_key(cloud_value), '')


def identity_refused_by_cloud_release(cloud_id: str, local_key: str, cloud_key: str) -> bool:
    """Whether the cloud refused exactly ``local_key`` while it held ``cloud_key``."""
    record = _load_identity_release_refusal(cloud_id)
    if not record:
        return False
    local_value = str(local_key or '').strip()
    return bool(local_value) and (
        record.get('local') == local_value
        and record.get('cloud') == str(cloud_key or '').strip()
    )
