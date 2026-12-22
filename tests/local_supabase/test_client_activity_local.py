"""Desktop client activity (record_client_activity) against the local stack."""
from __future__ import annotations

import pytest

from tests.local_supabase.conftest import sql


def _activity(user_id: str) -> list[list[str]]:
    return sql(
        "SELECT client, app_version FROM public.client_activity_daily "
        f"WHERE user_id = '{user_id}' ORDER BY client, app_version"
    )


def _profile(user_id: str) -> list[list[str]]:
    return sql(f"SELECT last_client, last_app_version FROM public.profiles WHERE id = '{user_id}'")


@pytest.fixture()
def owner(make_user):
    return make_user()


def test_startup_then_syncs_record_one_desktop_row_with_one_request(owner, device):
    a = device("a")
    out = a.run("client_activity", triggers=["startup", "sync", "sync"], **owner.credentials)
    assert out["results"] == [True, False, False]
    assert out["rpc_calls"].get("record_client_activity") == 1
    assert _activity(owner.id) == [["desktop_app", "0.9.99-harness"]]
    assert _profile(owner.id) == [["desktop_app", "0.9.99-harness"]]


def test_account_switch_records_the_second_account_separately(owner, make_user, device):
    other = make_user()
    a = device("a")
    a.run("client_activity", triggers=["startup"], **owner.credentials)
    out = a.run("client_activity", triggers=["sign_in", "sync"], **other.credentials)
    assert out["results"] == [True, False]
    assert _activity(other.id) == [["desktop_app", "0.9.99-harness"]]
    assert _activity(owner.id) == [["desktop_app", "0.9.99-harness"]]


def test_download_only_sync_records_no_activity(owner, device):
    a = device("a")
    a.run("pull_only", **owner.credentials)
    assert _activity(owner.id) == []
