"""One shared note for web and desktop (owner decision 2026-12-26).

``notes`` is what both apps show; ``open_comment`` is the desktop's older
field. Real ``MainWindow`` and Rediger in an isolated profile, no network.
"""
from __future__ import annotations

import pytest
from PySide6.QtCore import Qt

from database.models import ObservationDB
from tests.test_cloud_row_in_rediger import _ids, _open, cloud_row  # noqa: F401
from tests.test_edit_mode import _open_rediger, _type_into
from tests.test_files_source import profile, window  # noqa: F401
from utils.observation_note import shared_note_text


@pytest.mark.parametrize("notes,comment,shown", [
    ("Web", None, "Web"),
    (None, "Desk", "Desk"),
    ("Same ", "Same", "Same"),
    ("Web", "Desk", "Web\n\nDesk"),
    (None, "  ", ""),
])
def test_shared_note_text(notes, comment, shown):
    assert shared_note_text({"notes": notes, "open_comment": comment}) == shown


def _stored(observation_id: int) -> tuple:
    row = ObservationDB.get_observation(observation_id)
    return row["notes"], row["open_comment"]


def _rediger_with(qtbot, window, notes, comment):
    first = window.ids_for_test["first"]
    ObservationDB.update_observation(
        first, notes=notes, open_comment=comment, private_comment="Mine", allow_nulls=True)
    page = _open_rediger(qtbot, window)
    qtbot.wait(50)
    return first, page


@pytest.mark.parametrize("notes,comment", [("Web", None), (None, "Desk"), ("Web", "Desk")])
def test_the_note_is_shown_edited_and_cleared(qtbot, window, notes, comment):
    first, page = _rediger_with(qtbot, window, notes, comment)
    box = page.editor().note_input
    assert box.toPlainText() == shared_note_text({"notes": notes, "open_comment": comment})

    # Another field: neither text moves.
    _type_into(qtbot, page.editor().location_input, "Lade")
    page.save_now()
    assert ObservationDB.get_observation(first)["location"] == "Lade"
    assert _stored(first) == (notes, comment)

    # An edit goes to the note the web shows; the old field is emptied.
    _type_into(qtbot, box, "Edited")
    page.save_now()
    assert _stored(first) == ("Edited", None)

    # Clearing sticks, also after opening it again.
    box.setFocus(Qt.OtherFocusReason)
    box.selectAll()
    qtbot.keyClick(box, Qt.Key_Delete)
    page.save_now()
    assert _stored(first) == (None, None)
    page.reload()
    qtbot.waitUntil(lambda: page.editor() is not None, timeout=5000)
    assert page.editor().note_input.toPlainText() == ""
    assert ObservationDB.get_observation(first)["private_comment"] == "Mine"


def test_a_web_note_that_arrives_meanwhile_is_kept(qtbot, window):
    first, page = _rediger_with(qtbot, window, "Web", None)
    ObservationDB.update_observation(first, notes="Newer on the web")
    _type_into(qtbot, page.editor().location_input, "Lade")
    page.save_now()
    assert _stored(first) == ("Newer on the web", None)


def test_typing_an_old_comment_again_after_a_save_keeps_it_shared(qtbot, window):
    first, page = _rediger_with(qtbot, window, None, "Desk")
    for text in ("Edited", "Desk"):
        _type_into(qtbot, page.editor().note_input, text)
        page.save_now()
        assert _stored(first) == (text, None)


def test_the_edited_text_wins_whole_over_a_web_change_meanwhile(qtbot, window):
    first, page = _rediger_with(qtbot, window, "Web", "Desk")
    ObservationDB.update_observation(first, notes="Newer on the web")
    _type_into(qtbot, page.editor().note_input, "Web")
    page.save_now()
    assert _stored(first) == ("Web", None)


@pytest.mark.parametrize("notes,comment", [("Web", None), (None, "Desk"), ("Web", "Desk")])
def test_importing_a_cloud_row_moves_no_text(qtbot, window, cloud_row, notes, comment):  # noqa: F811
    cloud_row["raw"].update(notes=notes, open_comment=comment)
    before = _ids()
    page = _open(qtbot, window, cloud_row)
    qtbot.mouseClick(page.cloud_import_btn, Qt.LeftButton)
    qtbot.waitUntil(lambda: len(_ids() - before) == 1, timeout=5000)
    (local,) = _ids() - before
    assert _stored(local) == (notes, comment)
