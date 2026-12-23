"""The AI crop is only for field photos.

Real ``MainWindow`` in an isolated profile under ``tmp_path``; no network.
A microscope photo added in Bilder › Files and SD card gets no crop, a crop
already stored on one is neither shown nor changed, and changing a photo's type
in the editor moves between "no crop" and the field photo's crop.
"""
from __future__ import annotations

import pytest
from PySide6.QtCore import Qt

import utils.ai_image_prep as ai_image_prep
from database.models import ImageDB
from database.schema import get_connection
from tests.test_files_source import profile, window  # noqa: F401 (fixtures)

CROP_COLUMNS = (
    "ai_crop_x1", "ai_crop_y1", "ai_crop_x2", "ai_crop_y2", "ai_crop_source_w", "ai_crop_source_h", "crop_mode",
)
STORED = (0.1, 0.2, 0.6, 0.7)


def _open(qtbot, window, observation_id):  # noqa: F811
    window.on_observation_selected(observation_id, "Shown", switch_tab=False)
    page = window.files_source_page
    qtbot.waitUntil(lambda: page.observation_id() == observation_id and page.editor() is not None, timeout=5000)
    return page.editor()


def _choose(qtbot, editor, radio):
    qtbot.mouseClick(radio, Qt.LeftButton)
    assert radio.isChecked()


def _add_photo(qtbot, editor, profile, *, microscope):  # noqa: F811
    _choose(qtbot, editor, editor.micro_radio if microscope else editor.field_radio)
    editor.add_images([str(profile.jpeg("new.JPG", seed=5))])
    qtbot.waitUntil(lambda: bool(editor.unsaved_new_results()), timeout=5000)
    editor._select_image(len(editor.import_results) - 1)
    qtbot.waitUntil(lambda: editor.preview.original_pixmap is not None, timeout=5000)
    return editor.import_results[-1]


def _shown_crop(editor):
    """The photo's crop as given to its thumbnail, and the rectangle on the photo."""
    return editor._ai_crop_preview_data_for_index(editor._current_single_index())[0], editor.preview.crop_box


def _save(qtbot, window, observation_id, count):  # noqa: F811
    page = window.files_source_page
    editor = page.editor()
    qtbot.mouseClick(page.save_btn, Qt.LeftButton)
    qtbot.waitUntil(lambda: page.editor() is not editor, timeout=5000)
    rows = ImageDB.get_images_for_observation(observation_id)
    assert len(rows) == count
    return rows


def _store_type(image_id, image_type):
    conn = get_connection()
    conn.execute("UPDATE images SET image_type = ? WHERE id = ?", (image_type, image_id))
    conn.commit()
    conn.close()


def _crop_columns(row):
    return {name: row[name] for name in CROP_COLUMNS}


def _default(result):
    return pytest.approx(ai_image_prep.get_default_ai_crop_rect(*result.ai_crop_source_size))


def test_a_new_microscope_photo_has_no_ai_crop(qtbot, window, profile):  # noqa: F811
    other = window.ids_for_test["other"]
    editor = _open(qtbot, window, other)
    result = _add_photo(qtbot, editor, profile, microscope=True)
    assert (result.ai_crop_box, result.ai_crop_source_size, result.crop_mode) == (None, None, None)
    assert _shown_crop(editor) == (None, None)
    (row,) = _save(qtbot, window, other, 1)
    assert row["image_type"] == "microscope"
    assert set(_crop_columns(row).values()) == {None}


def test_a_new_field_photo_still_gets_the_default_ai_crop(qtbot, window, profile):  # noqa: F811
    other = window.ids_for_test["other"]
    editor = _open(qtbot, window, other)
    result = _add_photo(qtbot, editor, profile, microscope=False)
    assert result.ai_crop_box == _default(result)
    assert None not in _shown_crop(editor)
    (row,) = _save(qtbot, window, other, 1)
    assert row["crop_mode"] == "ai" and row["ai_crop_x1"] is not None


def test_changing_the_type_drops_the_crop_and_brings_it_back(qtbot, window, profile):  # noqa: F811
    other = window.ids_for_test["other"]
    editor = _open(qtbot, window, other)
    result = _add_photo(qtbot, editor, profile, microscope=False)
    pixmap = editor.preview.original_pixmap
    editor.preview.set_crop_box((0.1 * pixmap.width(), 0.2 * pixmap.height(),
                                 0.6 * pixmap.width(), 0.7 * pixmap.height()))
    editor.preview.cropChanged.emit(editor.preview.crop_box)  # the user's own rectangle
    assert result.ai_crop_box == pytest.approx(STORED)

    _choose(qtbot, editor, editor.micro_radio)
    assert (result.ai_crop_box, result.crop_mode) == (None, None)
    assert _shown_crop(editor) == (None, None)
    _choose(qtbot, editor, editor.field_radio)
    assert result.ai_crop_box == pytest.approx(STORED) and result.crop_mode == "ai"
    assert None not in _shown_crop(editor)

    _choose(qtbot, editor, editor.micro_radio)
    (row,) = _save(qtbot, window, other, 1)
    assert row["image_type"] == "microscope"
    assert set(_crop_columns(row).values()) == {None}


def test_a_microscope_photo_made_a_field_photo_gets_the_default_crop(qtbot, window, profile):  # noqa: F811
    editor = _open(qtbot, window, window.ids_for_test["other"])
    result = _add_photo(qtbot, editor, profile, microscope=True)
    _choose(qtbot, editor, editor.field_radio)
    assert result.ai_crop_box == _default(result) and result.crop_mode == "ai"
    assert None not in _shown_crop(editor)


def _stored_microscope_photo(window, profile):  # noqa: F811
    other = window.ids_for_test["other"]
    path = profile.jpeg("stored.JPG", seed=7)
    image_id = ImageDB.add_image(
        other, str(path), "microscope", ai_crop_box=STORED, ai_crop_source_size=(400, 300), crop_mode="ai",
    )
    return other, image_id


def test_a_stored_microscope_crop_is_not_shown_and_not_changed(qtbot, window, profile):  # noqa: F811
    other, image_id = _stored_microscope_photo(window, profile)
    before = _crop_columns(ImageDB.get_image(image_id))
    editor = _open(qtbot, window, other)
    editor._select_image(0)
    qtbot.waitUntil(lambda: editor.preview.original_pixmap is not None, timeout=5000)
    assert _shown_crop(editor) == (None, None)
    editor.image_note_input.setPlainText("An unrelated edit")
    qtbot.waitUntil(window.files_source_page.save_row.isVisible, timeout=3000)
    (row,) = _save(qtbot, window, other, 1)
    assert row["notes"] == "An unrelated edit"
    assert _crop_columns(row) == before


def test_trying_another_type_and_going_back_is_not_a_change(qtbot, window, profile):  # noqa: F811
    other, _image_id = _stored_microscope_photo(window, profile)
    editor = _open(qtbot, window, other)
    editor._select_image(0)
    result = editor.import_results[0]
    before = (result.ai_crop_box, result.ai_crop_source_size, result.crop_mode)
    _choose(qtbot, editor, editor.field_radio)
    assert None not in _shown_crop(editor)
    _choose(qtbot, editor, editor.micro_radio)
    assert (result.ai_crop_box, result.ai_crop_source_size, result.crop_mode) == before
    assert _shown_crop(editor) == (None, None)


def test_undoing_an_image_crop_after_a_type_change_keeps_the_type_rule(qtbot, window, profile):  # noqa: F811
    editor = _open(qtbot, window, window.ids_for_test["other"])
    result = _add_photo(qtbot, editor, profile, microscope=False)
    index = len(editor.import_results) - 1
    pixmap = editor.preview.original_pixmap
    qtbot.mouseClick(editor.image_crop_btn, Qt.LeftButton)
    editor.preview.cropChanged.emit((0.0, 0.0, pixmap.width() / 2, pixmap.height() / 2))
    assert index in editor._image_crop_undo_by_index
    _choose(qtbot, editor, editor.micro_radio)
    qtbot.mouseClick(editor.image_crop_btn, Qt.LeftButton)  # Undo crop
    assert index not in editor._image_crop_undo_by_index
    assert result.image_type == "microscope" and result.ai_crop_box is None
    assert _shown_crop(editor) == (None, None)


def _draw_own_crop(editor):
    pixmap = editor.preview.original_pixmap
    editor.preview.cropChanged.emit((0.1 * pixmap.width(), 0.2 * pixmap.height(),
                                     0.6 * pixmap.width(), 0.7 * pixmap.height()))


def test_the_kept_field_crop_survives_an_undone_image_crop(qtbot, window, profile):  # noqa: F811
    editor = _open(qtbot, window, window.ids_for_test["other"])
    result = _add_photo(qtbot, editor, profile, microscope=False)
    _draw_own_crop(editor)
    _choose(qtbot, editor, editor.micro_radio)
    pixmap = editor.preview.original_pixmap
    qtbot.mouseClick(editor.image_crop_btn, Qt.LeftButton)
    editor.preview.cropChanged.emit((0.0, 0.0, pixmap.width() / 2, pixmap.height() / 2))
    qtbot.mouseClick(editor.image_crop_btn, Qt.LeftButton)  # Undo crop
    _choose(qtbot, editor, editor.field_radio)
    assert result.ai_crop_box == pytest.approx(STORED) and result.crop_mode == "ai"


@pytest.mark.parametrize("stored_type", ["field", None])  # None opens as a field photo
def test_the_kept_field_crop_turns_with_the_photo(qtbot, window, profile, stored_type):  # noqa: F811
    other = window.ids_for_test["other"]
    image_id = ImageDB.add_image(
        other, str(profile.jpeg("field.JPG", seed=9)), "field",
        ai_crop_box=STORED, ai_crop_source_size=(480, 320), crop_mode="ai",
    )
    _store_type(image_id, stored_type)
    editor = _open(qtbot, window, other)
    editor._select_image(0)
    result = editor.import_results[0]
    turned = pytest.approx((0.2, 0.4, 0.7, 0.9))
    _choose(qtbot, editor, editor.micro_radio)
    editor._on_rotate_current_image_clicked()
    assert result.ai_crop_box is None
    # The file is rotated at once: the stored field photo's crop follows it.
    row = ImageDB.get_image(image_id)
    assert row["image_type"] == stored_type
    assert tuple(row[name] for name in CROP_COLUMNS[:4]) == turned
    assert (row["ai_crop_source_w"], row["ai_crop_source_h"]) == (320, 480)
    _choose(qtbot, editor, editor.field_radio)
    assert result.ai_crop_box == turned and result.ai_crop_source_size == (320, 480)


def test_a_turned_crop_that_could_not_be_stored_is_left_to_save(qtbot, window, profile, monkeypatch):  # noqa: F811
    other = window.ids_for_test["other"]
    ImageDB.add_image(
        other, str(profile.jpeg("field.JPG", seed=9)), "field",
        ai_crop_box=STORED, ai_crop_source_size=(480, 320), crop_mode="ai",
    )
    editor = _open(qtbot, window, other)
    editor._select_image(0)
    qtbot.wait(900)  # longer than the unsaved-work check
    assert not window.files_source_page.save_row.isVisible()

    def fail(*args, **kwargs):
        raise RuntimeError("database is locked")

    with monkeypatch.context() as patch:
        patch.setattr(ImageDB, "update_image", fail)
        editor._on_rotate_current_image_clicked()
    qtbot.waitUntil(window.files_source_page.save_row.isVisible, timeout=3000)
    row = _save(qtbot, window, other, 1)[0]
    assert tuple(row[name] for name in CROP_COLUMNS[:4]) == pytest.approx((0.2, 0.4, 0.7, 0.9))


@pytest.mark.parametrize("microscope", [True, False])
def test_rotating_a_working_copy_leaves_the_saved_photos_crop(qtbot, window, profile, microscope):  # noqa: F811
    other = window.ids_for_test["other"]
    image_id = ImageDB.add_image(
        other, str(profile.jpeg("field.JPG", seed=9)), "field",
        ai_crop_box=STORED, ai_crop_source_size=(480, 320), crop_mode="ai",
    )
    before = ImageDB.get_image(image_id)
    editor = _open(qtbot, window, other)
    editor._select_image(0)
    pixmap = editor.preview.original_pixmap
    qtbot.mouseClick(editor.image_crop_btn, Qt.LeftButton)
    editor.preview.cropChanged.emit((0.0, 0.0, 0.8 * pixmap.width(), 0.8 * pixmap.height()))
    assert editor.import_results[0].filepath != before["filepath"]  # a working copy
    if microscope:
        _choose(qtbot, editor, editor.micro_radio)
    else:
        assert editor.import_results[0].ai_crop_box  # still has a rectangle, to be stored on Save
    editor._on_rotate_current_image_clicked()
    assert _crop_columns(ImageDB.get_image(image_id)) == _crop_columns(before)


def test_a_note_on_a_mixed_selection_changes_no_type_or_crop(qtbot, window, profile):  # noqa: F811
    other, _image_id = _stored_microscope_photo(window, profile)
    ImageDB.add_image(
        other, str(profile.jpeg("field.JPG", seed=9)), "field",
        ai_crop_box=STORED, ai_crop_source_size=(480, 320), crop_mode="ai",
    )
    editor = _open(qtbot, window, other)
    micro = next(i for i, item in enumerate(editor.import_results) if item.image_type == "microscope")
    editor._select_image(micro)
    editor.gallery.select_paths([item.filepath for item in editor.import_results])
    editor._on_gallery_selection_changed(editor.gallery.selected_paths())
    assert len(editor.selected_indices) == 2 and editor.micro_radio.isChecked()
    editor.image_note_input.setPlainText("Both")
    assert {item.notes for item in editor.import_results} == {"Both"}
    assert sorted(item.image_type for item in editor.import_results) == ["field", "microscope"]
    assert [item.ai_crop_box for item in editor.import_results] == [pytest.approx(STORED)] * 2
    before = {row["id"]: _crop_columns(row) for row in ImageDB.get_images_for_observation(other)}
    qtbot.waitUntil(window.files_source_page.save_row.isVisible, timeout=3000)
    rows = _save(qtbot, window, other, 2)  # with both still selected
    assert sorted(row["image_type"] for row in rows) == ["field", "microscope"]
    assert {row["id"]: _crop_columns(row) for row in rows} == before


def test_a_photo_taken_out_of_the_selection_is_not_the_one_edited(qtbot, window, profile):  # noqa: F811
    other, _image_id = _stored_microscope_photo(window, profile)
    ImageDB.add_image(
        other, str(profile.jpeg("field.JPG", seed=9)), "field",
        ai_crop_box=STORED, ai_crop_source_size=(480, 320), crop_mode="ai",
    )
    editor = _open(qtbot, window, other)
    qtbot.waitUntil(lambda: len(editor.gallery._frames) == 2, timeout=5000)
    types = [item.image_type for item in editor.import_results]
    field, micro = types.index("field"), types.index("microscope")
    paths = [item.filepath for item in editor.import_results]

    def click(index, modifier=Qt.NoModifier):
        frame = next(f for f in editor.gallery._frames if f.image_path == paths[index])
        qtbot.mouseClick(frame, Qt.LeftButton, modifier)

    click(field)
    click(micro, Qt.ControlModifier)
    assert len(editor.selected_indices) == 2
    click(micro, Qt.ControlModifier)  # out again: the field photo is left, and shown
    assert editor.selected_indices == [field] and editor.selected_index == field
    assert editor.field_radio.isChecked()
    editor.image_note_input.setPlainText("Field only")
    assert [item.image_type for item in editor.import_results] == types
    assert editor.import_results[field].notes == "Field only" and editor.import_results[micro].notes != "Field only"
    assert editor.import_results[field].ai_crop_box == pytest.approx(STORED)


def test_a_photo_opened_from_another_page_is_the_one_edited(qtbot, window, profile):  # noqa: F811
    other, _image_id = _stored_microscope_photo(window, profile)
    ImageDB.add_image(other, str(profile.jpeg("field.JPG", seed=9)), "field")
    editor = _open(qtbot, window, other)
    qtbot.waitUntil(lambda: len(editor.gallery._frames) == 2, timeout=5000)
    first, second = editor.import_results
    frame = next(f for f in editor.gallery._frames if f.image_path == first.filepath)
    qtbot.mouseClick(frame, Qt.LeftButton)
    window.open_files_for_image(other, second.filepath)
    assert editor.selected_index == 1
    editor.image_note_input.setPlainText("Second")
    assert second.notes == "Second" and first.notes != "Second"
    sizes = [editor._get_image_size(item.filepath) for item in (first, second)]
    editor._on_rotate_current_image_clicked()
    assert editor._get_image_size(first.filepath) == sizes[0]
    assert editor._get_image_size(second.filepath) == sizes[1][::-1]


@pytest.mark.parametrize("stored", [None, STORED])
def test_rotating_after_a_type_change_stores_no_crop_of_the_new_type(qtbot, window, profile, stored):  # noqa: F811
    other = window.ids_for_test["other"]
    crop = {"ai_crop_box": stored, "ai_crop_source_size": (480, 320), "crop_mode": "ai"} if stored else {}
    image_id = ImageDB.add_image(other, str(profile.jpeg("m.JPG", seed=9)), "microscope", **crop)
    editor = _open(qtbot, window, other)
    editor._select_image(0)
    _choose(qtbot, editor, editor.field_radio)
    assert editor.import_results[0].ai_crop_box
    editor._on_rotate_current_image_clicked()
    row = ImageDB.get_image(image_id)
    assert row["image_type"] == "microscope"
    # Its own stored crop, if any, turns with the file; the field one is not stored.
    expected = pytest.approx((0.2, 0.4, 0.7, 0.9)) if stored else (None,) * 4
    assert tuple(row[name] for name in CROP_COLUMNS[:4]) == expected


@pytest.mark.parametrize("working_copy", [False, True])
def test_a_crop_drawn_on_unsaved_changes_is_stored_only_on_save(qtbot, window, profile, working_copy):  # noqa: F811
    other = window.ids_for_test["other"]
    image_id = ImageDB.add_image(
        other, str(profile.jpeg("m.JPG", seed=9)), "field" if working_copy else "microscope",
        ai_crop_box=(0.2, 0.2, 0.9, 0.9), ai_crop_source_size=(480, 320), crop_mode="ai",
    )
    before = _crop_columns(ImageDB.get_image(image_id))
    editor = _open(qtbot, window, other)
    editor._select_image(0)
    if working_copy:
        pixmap = editor.preview.original_pixmap
        qtbot.mouseClick(editor.image_crop_btn, Qt.LeftButton)
        editor.preview.cropChanged.emit((0.0, 0.0, 0.8 * pixmap.width(), 0.8 * pixmap.height()))
    else:
        _choose(qtbot, editor, editor.field_radio)
    _draw_own_crop(editor)
    assert editor.import_results[0].ai_crop_box == pytest.approx(STORED, abs=0.01)
    assert _crop_columns(ImageDB.get_image(image_id)) == before
    editor.preview.cropChanged.emit(None)  # and taken away again
    assert _crop_columns(ImageDB.get_image(image_id)) == before
    _draw_own_crop(editor)
    qtbot.waitUntil(window.files_source_page.save_row.isVisible, timeout=3000)
    row = _save(qtbot, window, other, 1)[0]
    assert row["image_type"] == "field"
    assert tuple(row[name] for name in CROP_COLUMNS[:4]) == pytest.approx(STORED, abs=0.01)


@pytest.mark.parametrize("stored_type", ["field", None])  # None opens as a field photo
def test_a_crop_drawn_on_a_saved_photo_is_stored_at_once(qtbot, window, profile, stored_type):  # noqa: F811
    other = window.ids_for_test["other"]
    image_id = ImageDB.add_image(other, str(profile.jpeg("f.JPG", seed=9)), "field")
    _store_type(image_id, stored_type)
    editor = _open(qtbot, window, other)
    editor._select_image(0)
    _draw_own_crop(editor)
    assert tuple(ImageDB.get_image(image_id)[name] for name in CROP_COLUMNS[:4]) == pytest.approx(STORED)


def test_an_image_crop_leaves_no_rectangle_on_a_microscope_photo(qtbot, window, profile):  # noqa: F811
    editor = _open(qtbot, window, window.ids_for_test["other"])
    result = _add_photo(qtbot, editor, profile, microscope=True)
    pixmap = editor.preview.original_pixmap
    qtbot.mouseClick(editor.image_crop_btn, Qt.LeftButton)
    editor.preview.cropChanged.emit((0.0, 0.0, pixmap.width() / 2, pixmap.height() / 2))
    assert result.crop_mode == "image" and result.ai_crop_box is None
    assert _shown_crop(editor) == (None, None)


def test_the_observation_dialogs_strip_shows_no_stored_microscope_crop(profile):  # noqa: F811
    from ui.image_import_dialog import ImageImportResult
    from ui.observation_details_dialog import ObservationDetailsDialog

    photo = ImageImportResult(
        filepath=str(profile.jpeg("strip.JPG", seed=8)), image_type="microscope",
        ai_crop_box=STORED, ai_crop_source_size=(400, 300), crop_mode="ai",
    )
    dialog = ObservationDetailsDialog.__new__(ObservationDetailsDialog)
    assert ObservationDetailsDialog._image_gallery_ai_crop_preview(dialog, photo) == (None, None)
    photo.image_type = "field"
    assert ObservationDetailsDialog._image_gallery_ai_crop_preview(dialog, photo) == (STORED, (400, 300))
