"""Mål's strip: a click always does something.

Real ``MainWindow`` in an isolated profile under ``tmp_path``; no network.
A photo that is not saved to the observation cannot be measured: a click on
one shows that, and the page where it is saved, in place of the photo. Saved photos open by strip
click and by the previous/next keys.
"""
from __future__ import annotations

import shutil
from pathlib import Path

import pytest
from PySide6.QtCore import QPoint, Qt
from PySide6.QtTest import QTest
from PySide6.QtWidgets import QApplication

from database.models import ImageDB, MeasurementDB
from database.schema import get_connection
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


def _message_shown(window):  # noqa: F811
    message = window.measure_unsaved_message
    if not message.isVisible():
        return False
    assert window.measure_unsaved_text.text() == UNSAVED and window.measure_unsaved_btn.isVisible()
    # One message, not two; and no photo behind it.
    assert not window._measure_hint_controller.has_notice() and not window.measure_hint_bar.isVisible()
    assert window.current_image_id is None and window.image_label.original_pixmap is None
    return True


def _stored():
    """Every photo and measurement row, as stored."""
    conn = get_connection()
    try:
        return [
            [tuple(row) for row in conn.execute(f"SELECT * FROM {table} ORDER BY id")]
            for table in ("images", "spore_measurements")
        ]
    finally:
        conn.close()


def _click_photo(qtbot, window, *points):  # noqa: F811
    """Clicks at fractions of the image area, where the photo is or would be."""
    label = window.image_label
    for x, y in points:
        qtbot.mouseClick(label, Qt.LeftButton, pos=QPoint(int(label.width() * x), int(label.height() * y)))


LINE = ((0.45, 0.45), (0.55, 0.45))
RECTANGLE = ((0.45, 0.45), (0.55, 0.45), (0.5, 0.55), (0.5, 0.4))


def test_an_unsaved_photo_shows_its_message_in_place_of_the_photo(qtbot, measure):
    place = measure.measure_image_area.geometry()
    _click(qtbot, measure, None)
    assert _message_shown(measure)
    message, area = measure.measure_unsaved_message, measure.measure_image_area
    assert area.geometry() == place  # nothing moved
    assert message.mapTo(area, message.rect().center()).x() == pytest.approx(area.width() / 2, abs=3)
    assert _marked(measure) == [measure.measure_gallery._items[0]["filepath"]]
    # A refresh of the strip leaves both.
    measure.refresh_observation_images(force_refresh=True)
    qtbot.waitUntil(lambda: len(measure.measure_gallery._frames) == 4, timeout=5000)
    assert _message_shown(measure)
    assert _marked(measure) == [measure.measure_gallery._items[0]["filepath"]]
    two = measure.ids_for_test["saved"][1]
    _click(qtbot, measure, two)
    assert not measure.measure_unsaved_message.isVisible()
    assert measure.current_image_id == two and measure.image_label.original_pixmap is not None
    assert measure.measure_toolbar.isVisible() and measure.measure_scale_section.isVisible()
    assert _marked(measure) == [two]


def test_a_live_capture_shows_the_same_message(qtbot, measure, profile):  # noqa: F811
    first = measure.ids_for_test["first"]
    strip = measure.measure_gallery
    path = str(profile.jpeg("capture.JPG", seed=40))
    strip.set_staged_items(first, [{"id": "pending:1", "filepath": path}])
    qtbot.waitUntil(lambda: len(strip._frames) == 5, timeout=5000)
    _click(qtbot, measure, "pending:1")
    assert _message_shown(measure) and _marked(measure) == ["pending:1"]
    qtbot.mouseClick(measure.measure_unsaved_btn, Qt.LeftButton)
    live = measure.live_lab_tab
    assert measure.tab_widget.currentWidget() is live and live.current_source() == live.SOURCE_LIVE


@pytest.mark.parametrize("mode, clicks", [("mode_lines", LINE), ("mode_rect", RECTANGLE)])
def test_nothing_is_measured_on_the_photo_shown_before(qtbot, measure, mode, clicks):
    one = measure.ids_for_test["saved"][0]
    getattr(measure, mode).setChecked(True)
    measure.on_measure_mode_changed()
    assert measure.measurement_active
    _click_photo(qtbot, measure, *clicks)
    assert len(MeasurementDB.get_measurements_for_image(one)) == 1  # the clicks do measure
    assert measure.spore_preview.measurement_id is not None
    # Half of another one, and a note not stored yet, when the unsaved photo is clicked.
    _click_photo(qtbot, measure, *clicks[:-1])
    assert measure._measurement_in_progress()
    measure.measure_image_note_input.setPlainText("a note")
    _click(qtbot, measure, None)
    assert _message_shown(measure)
    assert ImageDB.get_image(one)["notes"] == "a note"  # kept with its own photo
    assert not measure._measurement_in_progress() and measure.spore_preview.measurement_id is None
    label = measure.image_label
    assert not (label.measurement_lines or label.measurement_rectangles or label.measurement_labels)
    assert not measure.measurements_table.selectedIndexes()
    assert not measure.measure_image_note_input.isEnabled()
    for row in (measure.measure_toolbar, measure.measure_scale_section, measure.measure_drawer):
        assert not row.isVisible()  # the tools, the photo's scale and its display settings

    stored, active = _stored(), measure.measurement_active
    _click_photo(qtbot, measure, *clicks, *clicks)
    qtbot.mouseClick(label, Qt.RightButton, pos=label.rect().center())
    measure.activateWindow()
    qtbot.waitUntil(lambda: measure.isActiveWindow() and QApplication.focusWidget() is not None, timeout=3000)
    for key in (Qt.Key_M, Qt.Key_Delete, Qt.Key_Escape):
        QTest.keyClick(QApplication.focusWidget(), key)
    QTest.keyClick(QApplication.focusWidget(), Qt.Key_D, Qt.AltModifier)
    measure._commit_measure_image_note()
    qtbot.wait(100)
    assert _message_shown(measure) and _stored() == stored and measure.measurement_active == active

    # Back on the photo: its measurement is there, and the next one is its own.
    _click(qtbot, measure, one)
    assert label.measurement_lines or label.measurement_rectangles
    _click_photo(qtbot, measure, *clicks)
    assert len(MeasurementDB.get_measurements_for_image(one)) == 2


def test_a_scale_bar_calibration_in_progress_ends(qtbot, measure):
    measure._on_set_from_scalebar_clicked()
    _click_photo(qtbot, measure, LINE[0])
    assert measure.calibration_mode and len(measure.calibration_points) == 1
    _click(qtbot, measure, None)
    assert _message_shown(measure) and not measure.calibration_mode and not measure.calibration_points
    _click(qtbot, measure, measure.ids_for_test["saved"][1])
    assert not measure.calibration_mode


def test_previous_and_next_leave_the_message(qtbot, measure):
    strip = measure.measure_gallery
    order = [item.get("id") for item in strip._items]
    assert order[0] is None  # unsaved photos come first
    measure.activateWindow()
    qtbot.waitUntil(measure.isActiveWindow, timeout=3000)
    for key in (Qt.Key_N, Qt.Key_Right):
        _click(qtbot, measure, None)
        assert _message_shown(measure)
        QTest.keyClick(QApplication.focusWidget(), key)
        assert measure.current_image_id == order[1] and _marked(measure) == [order[1]]
    _click(qtbot, measure, None)
    QTest.keyClick(QApplication.focusWidget(), Qt.Key_P)  # nothing before it
    assert _message_shown(measure)
    QTest.keyClick(QApplication.focusWidget(), Qt.Key_N)
    assert measure.current_image_id == order[1]
    QTest.keyClick(QApplication.focusWidget(), Qt.Key_P)  # and back
    assert _message_shown(measure)


def test_a_measurement_in_the_table_opens_its_photo(qtbot, measure):
    one = measure.ids_for_test["saved"][0]
    measure.mode_lines.setChecked(True)
    measure.on_measure_mode_changed()
    _click_photo(qtbot, measure, *LINE)
    _click(qtbot, measure, None)
    measure.measurements_table.selectRow(0)
    assert measure.current_image_id == one and not measure.measure_unsaved_message.isVisible()


def test_the_message_opens_the_photo_where_it_is_saved(qtbot, measure):
    _click(qtbot, measure, None)
    button = measure.measure_unsaved_btn
    assert button.text() == "Show in Images"
    qtbot.mouseClick(button, Qt.LeftButton)
    live, page = measure.live_lab_tab, measure.files_source_page
    assert measure.tab_widget.currentWidget() is live and live.current_source() == live.SOURCE_FILES
    editor = page.editor()
    assert editor.import_results[editor.selected_index] in editor.unsaved_new_results()
    # Back without saving: still the message, not another photo.
    measure.tab_widget.setCurrentWidget(measure.measure_tab)
    qtbot.wait(100)
    assert _message_shown(measure)
    qtbot.mouseClick(button, Qt.LeftButton)
    assert page.save_btn.isVisible()
    qtbot.mouseClick(page.save_btn, Qt.LeftButton)
    first = measure.ids_for_test["first"]
    qtbot.waitUntil(lambda: len(ImageDB.get_images_for_observation(first)) == 4, timeout=5000)
    qtbot.waitUntil(lambda: page.editor() is not editor, timeout=5000)

    # Saved: Measure opens it.
    new_id = max(row["id"] for row in ImageDB.get_images_for_observation(first))
    measure.tab_widget.setCurrentWidget(measure.measure_tab)
    qtbot.waitUntil(lambda: len(measure.measure_gallery._frames) == 4, timeout=5000)
    assert not measure.measure_unsaved_message.isVisible()
    assert measure.current_image_id == new_id and _marked(measure) == [new_id]
    assert measure.image_label.original_pixmap is not None and measure.measure_toolbar.isVisible()


def test_the_message_goes_with_its_observation_or_its_photo(qtbot, measure):
    first, other = measure.ids_for_test["first"], measure.ids_for_test["other"]
    _click(qtbot, measure, None)
    measure.on_observation_selected(other, "Other", switch_tab=False)
    assert not measure.measure_unsaved_message.isVisible()
    measure.on_observation_selected(first, "First", switch_tab=False)
    qtbot.waitUntil(lambda: len(measure.measure_gallery._frames) == 4, timeout=5000)
    _click(qtbot, measure, None)
    assert _message_shown(measure)
    # The photo is discarded in Images.
    measure.tab_widget.setCurrentWidget(measure.live_lab_tab)
    qtbot.mouseClick(measure.files_source_page.discard_btn, Qt.LeftButton)
    qtbot.waitUntil(lambda: not measure.measure_gallery.staged_items(first), timeout=5000)
    measure.tab_widget.setCurrentWidget(measure.measure_tab)
    qtbot.wait(100)
    assert not measure.measure_unsaved_message.isVisible()
    assert measure.current_image_id is not None and measure.measure_toolbar.isVisible()


def _save_all(qtbot, window, count):  # noqa: F811
    """Show in Images, then Save to observation; back in Measure."""
    first, page = window.ids_for_test["first"], window.files_source_page
    qtbot.mouseClick(window.measure_unsaved_btn, Qt.LeftButton)
    editor = page.editor()
    qtbot.mouseClick(page.save_btn, Qt.LeftButton)
    qtbot.waitUntil(lambda: len(ImageDB.get_images_for_observation(first)) == count, timeout=5000)
    qtbot.waitUntil(lambda: page.editor() is not editor, timeout=5000)
    window.tab_widget.setCurrentWidget(window.measure_tab)
    qtbot.waitUntil(lambda: len(window.measure_gallery._frames) == count, timeout=5000)


def test_view_s_older_photo_does_not_replace_the_message(qtbot, measure, monkeypatch):
    one = measure.ids_for_test["saved"][0]
    first = measure.ids_for_test["first"]
    tab = measure.observations_tab
    monkeypatch.setattr(tab, "get_selected_observation", lambda: (first, "First"))
    monkeypatch.setattr(tab, "selected_observation_id", first, raising=False)
    monkeypatch.setattr(tab, "_image_browser_observation_id", first, raising=False)
    monkeypatch.setattr(tab.image_browser, "current_image_id", lambda: one)
    _click(qtbot, measure, None)
    assert measure._unsaved_photo["view_image_id"] == one
    measure.tab_widget.setCurrentWidget(measure.analysis_tab)
    measure.tab_widget.setCurrentWidget(measure.measure_tab)
    assert _message_shown(measure)
    _save_all(qtbot, measure, 4)
    assert measure.current_image_id == max(row["id"] for row in ImageDB.get_images_for_observation(first))


def test_choosing_the_same_photo_again_in_view_opens_it(qtbot, measure, monkeypatch):
    first, one = measure.ids_for_test["first"], measure.ids_for_test["saved"][0]
    tab = measure.observations_tab
    monkeypatch.setattr(tab, "get_selected_observation", lambda: (first, "First"))
    monkeypatch.setattr(tab, "selected_observation_id", first, raising=False)
    monkeypatch.setattr(tab, "_image_browser_observation_id", first, raising=False)
    monkeypatch.setattr(tab.image_browser, "current_image_id", lambda: one)
    _click(qtbot, measure, None)
    measure.tab_widget.setCurrentIndex(0)
    qtbot.waitUntil(lambda: measure.measure_gallery._frame_for_key(one) is not None, timeout=5000)
    _click(qtbot, measure, one)
    measure.tab_widget.setCurrentWidget(measure.measure_tab)
    assert measure.current_image_id == one and not measure.measure_unsaved_message.isVisible()


def test_a_right_click_on_a_saved_photo_chooses_nothing(qtbot, measure, monkeypatch):
    first, strip = measure.ids_for_test["first"], measure.measure_gallery
    tab = measure.observations_tab
    monkeypatch.setattr(tab, "get_selected_observation", lambda: (first, "First"))
    monkeypatch.setattr(tab, "selected_observation_id", first, raising=False)
    _click(qtbot, measure, None)
    saved = next(f for f in strip._frames if f.image_key == measure.ids_for_test["saved"][1])
    strip._set_context_menu_selection(saved)  # the menu opens on it and is dismissed
    assert strip.selected_keys() == {saved.image_key}
    measure.tab_widget.setCurrentWidget(measure.analysis_tab)
    measure.tab_widget.setCurrentWidget(measure.measure_tab)
    qtbot.wait(100)
    assert _message_shown(measure)


def test_the_saved_photo_opens_without_a_row_selected_in_the_list(qtbot, measure, monkeypatch):
    monkeypatch.setattr(measure.observations_tab, "get_selected_observation", lambda: None)
    _click(qtbot, measure, None)
    _save_all(qtbot, measure, 4)
    first = measure.ids_for_test["first"]
    assert measure.current_image_id == max(row["id"] for row in ImageDB.get_images_for_observation(first))


def test_deleting_another_photo_keeps_the_message(qtbot, measure, monkeypatch):
    monkeypatch.setattr(measure, "_question_yes_no", lambda *args, **kwargs: True)
    first = measure.ids_for_test["first"]
    _click(qtbot, measure, None)
    for row in ImageDB.get_images_for_observation(first):
        measure._on_measure_gallery_delete_requested(row["id"])
        assert _message_shown(measure)
    assert not ImageDB.get_images_for_observation(first)
    assert _marked(measure) == [measure.measure_gallery._items[0]["filepath"]]


def test_a_new_file_for_the_same_unsaved_photo_keeps_the_message(qtbot, measure):
    _click(qtbot, measure, None)
    old = measure.measure_gallery._items[0]["filepath"]
    qtbot.mouseClick(measure.measure_unsaved_btn, Qt.LeftButton)
    editor = measure.files_source_page.editor()
    editor._on_rotate_current_image_clicked()  # a new working file, as a new RAW render is
    qtbot.waitUntil(
        lambda: measure.measure_gallery.staged_items(measure.ids_for_test["first"])[0]["filepath"] != old, timeout=5000)
    measure.tab_widget.setCurrentWidget(measure.measure_tab)
    qtbot.wait(100)
    assert _message_shown(measure)
    qtbot.mouseClick(measure.measure_unsaved_btn, Qt.LeftButton)
    assert editor.import_results[editor.selected_index] in editor.unsaved_new_results()


def test_of_two_files_with_one_name_the_clicked_one_opens(qtbot, measure, profile):  # noqa: F811
    editor = measure.files_source_page.editor()
    source = Path(editor.unsaved_new_results()[0].original_filepath or editor.unsaved_new_results()[0].filepath)
    twin = source.parent / "other-card" / source.name
    twin.parent.mkdir()
    shutil.copy(profile.jpeg("twin.JPG", seed=77), twin)
    editor.add_images([str(twin)])
    qtbot.waitUntil(lambda: len(editor.unsaved_new_results()) == 2, timeout=5000)
    strip = measure.measure_gallery
    qtbot.waitUntil(lambda: len(strip._frames) == 5, timeout=5000)
    clicked = editor.unsaved_new_results()[1]
    qtbot.mouseClick(strip._frames[1], Qt.LeftButton)
    assert _message_shown(measure)
    _save_all(qtbot, measure, 5)
    assert clicked.image_id and measure.current_image_id == clicked.image_id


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
