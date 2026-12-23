"""The pull's missing-media retry never stamps a row synced over its conflict.

Found by the Codex challenge of the D4 fix (audit PR #114, 2026-12-14): the
retry branch made its own dirty/synced decision from the media alone, so a
field conflict the merge had just found (and left dirty, with the old
baseline) was stamped synced once the missing file was restored. The next
push skipped the row, and the pending desktop edit waited for an unrelated
re-dirty. The Observations-tab refresh materializes media, so it reaches the
retry.

The real client, ``push_all``, ``pull_all``, media materialization and
SQLite run against the shared fake cloud of ``test_sync_key_child_identity``,
whose media worker here also keeps the uploaded bytes and serves them back.
"""
from __future__ import annotations

import io
from pathlib import Path

from utils import cloud_sync
from tests.test_sync_key_child_identity import (
    ChildCloud,
    _create_full,
    _push,
    _row,
    _set,
    two_desktops,  # noqa: F401  (fixture)
)


class _ServedBytes:
    ok = True
    status_code = 200

    def __init__(self, body: bytes):
        self._body = body
        self.headers = {"content-type": "image/jpeg", "content-length": str(len(body))}

    def iter_content(self, chunk_size=1):
        yield self._body

    def close(self):
        pass


class _ServingCloud(ChildCloud):
    """The shared fake, with a media worker that can answer a download."""

    def __init__(self):
        super().__init__()
        self.stored_bytes: dict[str, bytes] = {}

    def media(self, method, url, **kwargs):
        if method.upper() == "PUT":
            data = kwargs.get("data")
            body = data.read() if hasattr(data, "read") else bytes(data or b"")
            response = super().media(method, url, **{**kwargs, "data": io.BytesIO(body)})
            self.stored_bytes[self.media_requests[-1][1]] = body
            return response
        if method.upper() == "GET":
            key = self._media_key(url)
            if key in self.stored_bytes:
                self.media_requests.append(("GET", key))
                return _ServedBytes(self.stored_bytes[key])
        return super().media(method, url, **kwargs)

    def _media_key(self, url: str) -> str:
        super().media("HEAD", url)  # records the request, answers 404
        return self.media_requests.pop()[1]


def test_a_restored_missing_file_does_not_stamp_a_field_conflict_synced(two_desktops, tmp_path, monkeypatch):
    cloud = _ServingCloud()
    obs_id, image_id, _measurement_id = _create_full(tmp_path, image_type="field")
    assert _push(cloud.client())["errors"] == []
    obs_cloud_id = str(_row("observations", obs_id)["cloud_id"])
    _set("observations", obs_id, notes="desktop note", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="web note")
    Path(_row("images", image_id)["filepath"]).unlink()

    applied = []
    real_apply = cloud_sync._apply_remote_images_to_local

    def recording_apply(*args, **kwargs):
        applied.append(kwargs.get("allow_delete"))
        return real_apply(*args, **kwargs)

    monkeypatch.setattr(cloud_sync, "_apply_remote_images_to_local", recording_apply)
    client = cloud.client()
    result = cloud_sync.pull_all(
        client, remote_obs=client.list_remote_observations(), sync_calibrations=False,
        materialize_remote_images=True, sync_images=False, full_pull=True,
    )

    assert False in applied, "the missing-media retry ran"
    assert any(method == "GET" for method, _key in cloud.media_requests), "it downloaded"
    assert Path(_row("images", image_id)["filepath"]).exists(), "the file was restored"
    row = _row("observations", obs_id)
    assert row["notes"] == "desktop note"
    assert row["sync_status"] == "dirty", "the retry stamped the conflict synced"
    issues = cloud_sync.summarize_sync_issues(result["errors"])
    assert [entry["local_id"] for entry in issues["conflicts"]] == [obs_id], result["errors"]


def test_a_restored_missing_file_does_not_stamp_a_pending_desktop_edit_synced(two_desktops, tmp_path):
    """No cloud change at all: the row reaches the retry with its own edit."""
    cloud = _ServingCloud()
    obs_id, image_id, _measurement_id = _create_full(tmp_path, image_type="field")
    assert _push(cloud.client())["errors"] == []
    _set("observations", obs_id, notes="desktop note", sync_status="dirty")
    Path(_row("images", image_id)["filepath"]).unlink()

    client = cloud.client()
    cloud_sync.pull_all(
        client, remote_obs=client.list_remote_observations(), sync_calibrations=False,
        materialize_remote_images=True, sync_images=False, full_pull=True,
    )

    assert Path(_row("images", image_id)["filepath"]).exists(), "the file was restored"
    row = _row("observations", obs_id)
    assert row["notes"] == "desktop note"
    assert row["sync_status"] == "dirty", "the retry stamped the unpushed edit synced"

    assert _push(client)["errors"] == []
    obs_cloud_id = str(row["cloud_id"])
    [remote] = [r for r in cloud.rows("observations") if str(r["id"]) == obs_cloud_id]
    assert remote["notes"] == "desktop note", "the next push still sends it"
