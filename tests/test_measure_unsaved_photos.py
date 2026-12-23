"""Mål's strip: a click always does something.

Real ``MainWindow`` in an isolated profile under ``tmp_path``; no network.
A photo that is not saved to the observation cannot be measured: a click on
one says so and offers the page where it is saved. Saved photos open by strip
click and by the previous/next keys.
"""
from __future__ import annotations

import pytest
from PySide6.QtCore import Qt
from PySide6.QtTest import QTest
from PySide6.QtWidgets import QApplication

from database.models import ImageDB
from tests.test_files_source import _add, profile, window  # noqa: F401 (fixtures)

UNSAVED = "This photo is not saved. Save it to the observation to measure it."


@pytest.fixture
def measure(qtbot, window, profile):  # noqa: F811
    """Mål with two saved microscope photos and one unsaved photo from Files."""
    first = window.ids_for_test["first"]
    window.ids_for_test["saved"] = [
        ImageDB.add_image(first, str(profile.jpeg(f"m{n}.JPG", seed=10 + n)), "microscope", scale=0.05,
                          objective_name="63X")
        for n in range(2)
    ]
    _add(qtbot, window, profile, "new.JPG", 5)
    window.tab_widget.setCurrentWidget(window.measure_tab)
    strip = window.measure_gallery
    qtbot.waitUntil(lambda: len(strip._frames) == 4, timeout=5000)
    _click(qtbot, window, window.ids_for_test["saved"][0])
    return window


def _click(qtbot, window, image_id):  # noqa: F811
    strip = window.measure_gallery
    index = [item.get("id") for item in strip._items].index(image_id)
    qtbot.mouseClick(strip._frames[index], Qt.LeftButton)


def _marked(window):  # noqa: F811
    """The photos drawn as selected in the strip."""
    strip = window.measure_gallery
    return [frame.image_key for frame in strip._frames if getattr(frame, "_thumbnail_selected", False)]


def test_an_unsaved_photo_says_it_must_be_saved_first(qtbot, measure):
    shown = measure.current_image_id
    _click(qtbot, measure, None)
    controller = measure._measure_hint_controller
    assert controller.notice_text() == UNSAVED
    assert measure.measure_hint_bar.isVisible()
    # The photo shown stays the one marked in the strip.
    assert measure.current_image_id == shown
    assert measure.measure_gallery.selected_keys() == {shown}
    assert _marked(measure) == [shown]
    # Choosing a saved photo answers it.
    _click(qtbot, measure, measure.ids_for_test["saved"][1])
    assert not controller.has_notice() and not measure.measure_hint_bar.isVisible()


def test_the_notice_opens_the_photo_where_it_is_saved(qtbot, measure):
    _click(qtbot, measure, None)
    button = measure.measure_hint_bar._undo_btn
    assert button.isVisible() and button.text() == "Show in Images"
    qtbot.mouseClick(button, Qt.LeftButton)
    live, page = measure.live_lab_tab, measure.files_source_page
    assert measure.tab_widget.currentWidget() is live and live.current_source() == live.SOURCE_FILES
    editor = page.editor()
    assert editor.import_results[editor.selected_index] in editor.unsaved_new_results()
    assert page.save_btn.isVisible()
    qtbot.mouseClick(page.save_btn, Qt.LeftButton)
    first = measure.ids_for_test["first"]
    qtbot.waitUntil(lambda: len(ImageDB.get_images_for_observation(first)) == 4, timeout=5000)
    qtbot.waitUntil(lambda: page.editor() is not editor, timeout=5000)

    new_id = max(row["id"] for row in ImageDB.get_images_for_observation(first))
    measure.tab_widget.setCurrentWidget(measure.measure_tab)
    strip = measure.measure_gallery
    qtbot.waitUntil(lambda: new_id in [item.get("id") for item in strip._items], timeout=5000)
    qtbot.waitUntil(lambda: len(strip._frames) == 4, timeout=5000)
    _click(qtbot, measure, new_id)
    assert measure.current_image_id == new_id


def test_the_notice_goes_with_its_observation_or_its_photo(qtbot, measure):
    first, other = measure.ids_for_test["first"], measure.ids_for_test["other"]
    controller = measure._measure_hint_controller
    _click(qtbot, measure, None)
    measure.on_observation_selected(other, "Other", switch_tab=False)
    assert not controller.has_notice()
    measure.on_observation_selected(first, "First", switch_tab=False)
    qtbot.waitUntil(lambda: len(measure.measure_gallery._frames) == 4, timeout=5000)
    _click(qtbot, measure, None)
    assert controller.has_notice()
    # The photo is discarded in Images without using the notice.
    measure.tab_widget.setCurrentWidget(measure.live_lab_tab)
    qtbot.mouseClick(measure.files_source_page.discard_btn, Qt.LeftButton)
    qtbot.waitUntil(lambda: not measure.measure_gallery.staged_items(first), timeout=5000)
    assert not controller.has_notice()  # at once, not only when Measure shows again
    measure.tab_widget.setCurrentWidget(measure.measure_tab)
    qtbot.wait(100)
    assert not controller.has_notice() and not measure.measure_hint_bar.isVisible()


def test_saved_photos_switch_by_click_and_by_previous_and_next(qtbot, measure):
    one, two = measure.ids_for_test["saved"]
    for image_id in (two, one, two):
        _click(qtbot, measure, image_id)
        assert measure.current_image_id == image_id
        assert measure.measure_gallery.selected_keys() == {image_id}
    measure.activateWindow()
    qtbot.waitUntil(measure.isActiveWindow, timeout=3000)
    _click(qtbot, measure, two)
    qtbot.waitUntil(lambda: QApplication.focusWidget() is not None, timeout=3000)
    # The strip has the focus after the click: its own arrow keys, and P and N.
    for back, forward in ((Qt.Key_P, Qt.Key_N), (Qt.Key_Left, Qt.Key_Right)):
        QTest.keyClick(QApplication.focusWidget(), back)
        assert measure.current_image_id == one
        QTest.keyClick(QApplication.focusWidget(), forward)
        assert measure.current_image_id == two
