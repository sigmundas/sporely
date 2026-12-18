"""Stage S2 of the executor redesign: one write boundary (design §2 V1).

Every mutating request to the Sporely cloud is one ``send_once`` under a
``WriteTicket`` minted by ``sync_writer``: a request without a ticket, with
a forged one, or with a valid ticket for another request is refused before
anything is sent; nothing below the caller resends (one resend after a 401
only); a redirect is never followed. The inventory of write paths is the
reviewed list, and no other code sends a write.
"""

from __future__ import annotations

import ast
import re
from pathlib import Path
from types import SimpleNamespace

import pytest
import requests

from utils import cloud_sync
from utils.cloud_sync_impl import sync_writer
from utils.cloud_sync_impl.sync_writer import (
    LEGACY_PATHS,
    WriteNoAnswerError,
    WriteTicket,
    WriteTicketError,
    legacy_ticket,
    send_once,
)

ROOT = Path(__file__).resolve().parents[1]
URL = "https://example.invalid/rest/v1/observation_images?id=eq.1&user_id=eq.u1"
BODY = {"notes": "a"}


class _Recorder:
    def __init__(self, *answers):
        self.calls = []
        self.answers = list(answers)

    def __call__(self, method, url, **kwargs):
        self.calls.append((method, url, kwargs))
        answer = self.answers.pop(0) if self.answers else SimpleNamespace(status_code=204, ok=True)
        if isinstance(answer, Exception):
            raise answer
        return answer


def _ticket(**over):
    args = dict(account="u1", method="PATCH", url=URL, json_body=BODY)
    args.update(over)
    return legacy_ticket("photo.anchor_metadata", **args)


# ── The ticket binds the request ───────────────────────────────────────────


def test_a_write_without_a_ticket_is_refused_before_it_is_sent():
    request = _Recorder()
    with pytest.raises(WriteTicketError, match="no write ticket"):
        send_once(request, None, "PATCH", URL, account="u1", json_body=BODY)
    assert request.calls == []


def test_a_forged_ticket_is_refused():
    request = _Recorder()
    real = _ticket()
    forged = WriteTicket(path=real.path, account=real.account, method=real.method, target=real.target,
                         digest=real.digest)
    with pytest.raises(WriteTicketError, match="no write ticket"):
        send_once(request, forged, "PATCH", URL, account="u1", json_body=BODY)
    assert request.calls == []


@pytest.mark.parametrize("change,label", [
    (dict(url=URL.replace("id=eq.1", "id=eq.2")), "target"),
    (dict(json_body={"notes": "b"}), "payload"),
    (dict(account="u2"), "account"),
    (dict(method="DELETE"), "method"),
])
def test_a_valid_ticket_for_another_request_is_refused(change, label):
    request = _Recorder()
    ticket = _ticket()
    send = dict(method="PATCH", url=URL, account="u1", json_body=BODY)
    send.update(change)
    with pytest.raises(WriteTicketError, match=label):
        send_once(request, ticket, send.pop("method"), send.pop("url"), **send)
    assert request.calls == []


def test_a_path_outside_the_inventory_cannot_mint():
    with pytest.raises(WriteTicketError, match="inventory"):
        legacy_ticket("photo.anything_else", account="u1", method="PATCH", url=URL, json_body=BODY)
    with pytest.raises(WriteTicketError, match="account"):
        legacy_ticket("photo.anchor_metadata", account="", method="PATCH", url=URL, json_body=BODY)


def test_an_upload_binds_its_object_key_and_bytes():
    request = _Recorder()
    url = "https://media.example.invalid/upload/u1/o/k.webp"
    ticket = legacy_ticket("media.upload", account="u1", method="PUT", url=url, data=b"abc", object_key="u1/o/k.webp")
    with pytest.raises(WriteTicketError, match="payload"):
        send_once(request, ticket, "PUT", url, account="u1", data=b"abd", object_key="u1/o/k.webp")
    with pytest.raises(WriteTicketError, match="object key"):
        send_once(request, ticket, "PUT", url, account="u1", data=b"abc", object_key="u1/o/other.webp")
    assert request.calls == []
    send_once(request, ticket, "PUT", url, account="u1", data=b"abc", object_key="u1/o/k.webp")
    assert len(request.calls) == 1


# ── Sent once ──────────────────────────────────────────────────────────────


def test_no_answer_is_never_resent():
    request = _Recorder(requests.ConnectionError("reset"))
    with pytest.raises(WriteNoAnswerError):
        send_once(request, _ticket(), "PATCH", URL, account="u1", json_body=BODY)
    assert len(request.calls) == 1


def test_a_redirect_is_refused_and_not_followed():
    request = _Recorder(SimpleNamespace(status_code=307, ok=False))
    with pytest.raises(WriteTicketError, match="redirect"):
        send_once(request, _ticket(), "PATCH", URL, account="u1", json_body=BODY)
    assert len(request.calls) == 1
    assert request.calls[0][2]["allow_redirects"] is False


def test_the_only_resend_is_once_after_a_401():
    request = _Recorder(SimpleNamespace(status_code=401, ok=False), SimpleNamespace(status_code=401, ok=False))
    refreshes = []
    answer = send_once(request, _ticket(), "PATCH", URL, account="u1", json_body=BODY,
                       refresh=lambda: refreshes.append(1) or True)
    assert answer.status_code == 401
    assert len(request.calls) == 2 and refreshes == [1]


def test_a_failed_refresh_does_not_resend():
    request = _Recorder(SimpleNamespace(status_code=401, ok=False))
    send_once(request, _ticket(), "PATCH", URL, account="u1", json_body=BODY, refresh=lambda: False)
    assert len(request.calls) == 1


# ── The client: one write method, reads only on the retried transport ──────


def _client(*answers):
    client = cloud_sync.SporelyCloudClient("token", "u1")
    recorder = _Recorder(*answers)
    client._s.request = recorder
    client._check_upload_refusal = lambda: None
    return client, recorder


def test_a_transient_gateway_answer_to_a_write_is_not_retried():
    client, recorder = _client(SimpleNamespace(status_code=503, ok=False, text="upstream", headers={}))
    with pytest.raises(WriteNoAnswerError):
        client._patch("observation_images?id=eq.1", BODY, write="photo.anchor_metadata")
    assert len(recorder.calls) == 1


def test_the_retried_transport_refuses_writes():
    client, recorder = _client()
    with pytest.raises(WriteTicketError):
        client._request_with_refresh("PATCH", f"{cloud_sync.SUPABASE_URL}/rest/v1/observations?id=eq.1", json=BODY)
    with pytest.raises(WriteTicketError):
        client._request_with_refresh("POST", f"{cloud_sync.SUPABASE_URL}/rest/v1/rpc/save_observation", json={})
    assert recorder.calls == []


def test_a_write_rpc_names_its_path():
    client, recorder = _client()
    with pytest.raises(WriteTicketError):
        client._rpc("sync_reference_work", {"p_payload": {}})
    assert recorder.calls == []


def test_the_worker_refuses_a_write_without_a_path():
    from utils.r2_storage import CloudflareMediaWorkerClient

    worker = CloudflareMediaWorkerClient("token", base_url="https://media.example.invalid")
    worker.account = "u1"
    sent = []
    worker._session = SimpleNamespace(request=lambda *a, **k: sent.append(a) or SimpleNamespace(status_code=200))
    with pytest.raises(WriteTicketError):
        worker._request("DELETE", key="u1/o/k.webp")
    assert sent == []


# ── The inventory is the reviewed list, and nothing else writes ────────────


def _write_names_used() -> set[str]:
    names: set[str] = set()
    files = [*(ROOT / "utils").rglob("*.py"), *(ROOT / "tools").rglob("*.py")]
    for path in files:
        tree = ast.parse(path.read_text(), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.keyword) and node.arg == "write" and isinstance(node.value, ast.Constant):
                names.add(node.value.value)
            if isinstance(node, ast.Call) and getattr(node.func, "attr", getattr(node.func, "id", "")) in {
                    "legacy_ticket", "_send_write"} and node.args and isinstance(node.args[0], ast.Constant):
                names.add(node.args[0].value)
            if isinstance(node, ast.arg) and node.arg == "write":
                pass
    from utils.cloud_sync_impl.child_identity import _CREATE_WRITE_PATHS

    names |= set(_CREATE_WRITE_PATHS.values())
    names |= {"media.delete", "observation.save", "observation.settle"}   # defaults and computed names
    return names


def test_the_inventory_is_exactly_the_write_paths_in_use():
    assert _write_names_used() == set(LEGACY_PATHS)


_MUTATING = {"POST", "PUT", "PATCH", "DELETE"}
_BOUNDARY_SCOPE = [ROOT / "utils" / "cloud_sync.py", ROOT / "utils" / "spore_summary_sync.py",
                   *(ROOT / "utils" / "cloud_sync_impl").rglob("*.py")]


def test_no_module_sends_a_write_around_the_boundary():
    offenders = []
    for path in _BOUNDARY_SCOPE:
        if path.name == "sync_writer.py":
            continue
        tree = ast.parse(path.read_text(), filename=str(path))
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            func = node.func
            name = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", "")
            first = node.args[0] if node.args else None
            literal = first.value.upper() if isinstance(first, ast.Constant) and isinstance(first.value, str) else ""
            if name in {"post", "put", "patch", "delete"} and isinstance(func, ast.Attribute) \
                    and ast.unparse(func.value).split(".")[-1] in {"requests", "_s", "_session", "session"}:
                offenders.append(f"{path.relative_to(ROOT)}:{node.lineno} {ast.unparse(func)}")
            if name == "request" and literal in _MUTATING:
                offenders.append(f"{path.relative_to(ROOT)}:{node.lineno} {ast.unparse(func)}({literal})")
            if name in {"_request_with_refresh"} and literal in _MUTATING - {"POST"}:
                offenders.append(f"{path.relative_to(ROOT)}:{node.lineno} {name}({literal})")
    assert offenders == []


def test_auth_endpoints_are_the_only_direct_posts():
    """Sign-in, token refresh and sign-out exchange credentials, not data; they
    keep the retried transport and are listed here by name."""
    source = (ROOT / "utils" / "cloud_sync.py").read_text()
    direct = re.findall(r"_request_with_transient_retry\(\s*requests\.request,\s*'POST',\s*f'\{SUPABASE_URL\}/([^'?]+)", source)
    assert sorted(set(direct)) == ["auth/v1/logout", "auth/v1/token"]


def test_the_app_never_writes_storage_with_admin_credentials():
    """The direct R2 client (admin credentials) is for operator tools only."""
    for path in [ROOT / "utils" / "cloud_sync.py", *(ROOT / "utils" / "cloud_sync_impl").rglob("*.py")]:
        assert "CloudflareR2Client" not in path.read_text(), path


def test_the_bypasses_are_gone():
    """S2 deleted the retried PATCH variant, the direct-R2 loader the app used
    with admin credentials, and the one-off incident recovery tool."""
    for name in ("_patch_with_precondition", "_get_r2", "_using_default_r2_loader"):
        assert not hasattr(cloud_sync.SporelyCloudClient, name), name
    for path in ("utils/cloud_media_recovery.py", "scripts/recover_cloud_media.py"):
        assert not (ROOT / path).exists(), path


# ── S2 review: issuance, rules, accounts, answers, read-only clients ───────


def test_a_ticket_is_delivered_once_and_a_copy_is_not_issued():
    import dataclasses

    request = _Recorder()
    ticket = _ticket()
    send_once(request, ticket, "PATCH", URL, account="u1", json_body=BODY)
    with pytest.raises(WriteTicketError, match="already delivered"):
        send_once(request, ticket, "PATCH", URL, account="u1", json_body=BODY)
    copy = dataclasses.replace(_ticket())
    with pytest.raises(WriteTicketError, match="no write ticket"):
        send_once(request, copy, "PATCH", URL, account="u1", json_body=BODY)
    assert len(request.calls) == 1


def test_a_path_covers_only_its_methods_and_resources():
    with pytest.raises(WriteTicketError, match="does not cover"):
        legacy_ticket("photo.anchor_metadata", account="u1", method="DELETE", url=URL)
    with pytest.raises(WriteTicketError, match="does not cover"):
        legacy_ticket("photo.anchor_metadata", account="u1", method="PATCH",
                      url="https://example.invalid/rest/v1/observations?id=eq.1", json_body=BODY)
    with pytest.raises(WriteTicketError, match="one body"):
        legacy_ticket("media.upload", account="u1", method="PUT", url="https://m.invalid/upload/k",
                      json_body={}, data=b"x")


def test_the_origin_is_part_of_the_target():
    request = _Recorder()
    with pytest.raises(WriteTicketError, match="target"):
        send_once(request, _ticket(), "PATCH", URL.replace("example.invalid", "elsewhere.invalid"),
                  account="u1", json_body=BODY)
    assert request.calls == []


def test_a_refresh_into_another_account_is_not_resent():
    request = _Recorder(SimpleNamespace(status_code=401, ok=False))
    who = {"account": "u1"}

    def refresh():
        who["account"] = "u2"
        return True

    with pytest.raises(WriteTicketError, match="another account"):
        send_once(request, _ticket(), "PATCH", URL, account=lambda: who["account"], json_body=BODY,
                  refresh=refresh)
    assert len(request.calls) == 1


@pytest.mark.parametrize("answer,outcome", [
    (SimpleNamespace(status_code=201, ok=True, text="request timeout", json=lambda: [{"id": 1}], headers={}), "ok"),
    (SimpleNamespace(status_code=500, ok=False, text="", json=lambda: {"code": "23514"}, headers={}), "definite"),
    (SimpleNamespace(status_code=520, ok=False, text="", json=lambda: {}, headers={}), "unknown"),
])
def test_only_an_answer_that_proves_nothing_is_temporary(answer, outcome):
    client, recorder = _client(answer)
    if outcome == "unknown":
        with pytest.raises(WriteNoAnswerError):
            client._patch("observation_images?id=eq.1", BODY, write="photo.anchor_metadata")
    elif outcome == "definite":
        with pytest.raises(cloud_sync.CloudWriteRejectedError):
            client._patch("observation_images?id=eq.1", BODY, write="photo.anchor_metadata")
    else:
        client._patch("observation_images?id=eq.1", BODY, write="photo.anchor_metadata")
    assert len(recorder.calls) == 1


def test_an_unreadable_returning_answer_proves_nothing():
    def broken():
        raise ValueError("not json")

    client, _recorder = _client(SimpleNamespace(status_code=200, ok=True, text="<html>", json=broken, headers={}))
    with pytest.raises(WriteNoAnswerError):
        client.reserve_image_storage_path_for_promotion("3044", "u1/762/x.webp")


def test_the_retried_transport_matches_the_read_rpc_route_exactly():
    client, recorder = _client()
    for url in (f"{cloud_sync.SUPABASE_URL}/storage/v1/object/avatars/rest/v1/rpc/list_reference_library_feed",
                f"https://elsewhere.invalid/rest/v1/rpc/list_reference_library_feed"):
        with pytest.raises(WriteTicketError):
            client._request_with_refresh("POST", url, json={})
    assert recorder.calls == []


def test_the_read_only_clients_send_no_write_at_all():
    from utils.cloud_sync_impl import observation_create
    from utils.cloud_sync_impl.pull_only import PullOnlyCloudClient, PullOnlyModeError

    client = cloud_sync.SporelyReadOnlyCloudClient("token", "u1")
    sent = []
    client._s.request = lambda *a, **k: sent.append(a)
    with pytest.raises(cloud_sync.CloudSyncError):
        observation_create.post_observation_once(client, {"sync_key": "k"})
    worker = client._get_media_worker()
    worker._session = SimpleNamespace(request=lambda *a, **k: sent.append(a))
    with pytest.raises(cloud_sync.CloudSyncError):
        worker.delete_object("u1/o/k.webp")
    pull = PullOnlyCloudClient(cloud_sync.SporelyCloudClient("token", "u1"))
    pull_worker = pull._get_media_worker()
    pull_worker._session = SimpleNamespace(request=lambda *a, **k: sent.append(a))
    with pytest.raises(PullOnlyModeError):
        pull_worker.put_bytes(b"x", "u1/o/k.webp", write="media.upload")
    assert sent == []


def test_a_failed_object_delete_is_never_mistaken_for_404():
    from utils.r2_storage import CloudflareMediaWorkerClient

    worker = CloudflareMediaWorkerClient("token", base_url="https://media.example.invalid")
    worker.account = "u1"

    def fail(*_a, **_k):
        raise requests.ConnectionError("reset while deleting u1/404/k.webp")

    worker._session = SimpleNamespace(request=fail)
    with pytest.raises(WriteNoAnswerError):
        worker.delete_objects(["u1/404/a.webp", "u1/404/b.webp"])


def test_a_file_upload_is_bound_to_the_file_it_sends(tmp_path):
    from utils.r2_storage import CloudflareMediaWorkerClient

    path = tmp_path / "a.webp"
    path.write_bytes(b"RIFF....WEBP")
    worker = CloudflareMediaWorkerClient("token", base_url="https://media.example.invalid")
    worker.account = "u1"
    sent = []

    def request(method, url, **kwargs):
        sent.append((method, url, kwargs.get("data").read()))
        return SimpleNamespace(status_code=201, ok=True, json=lambda: {"ok": True, "key": "u1/1/a.webp"},
                               headers={}, text="")

    worker._session = SimpleNamespace(request=request)
    worker.put_file(path, "u1/1/a.webp", content_type="image/webp", write="media.upload")
    assert [(m, body) for m, _u, body in sent] == [("PUT", b"RIFF....WEBP")]
