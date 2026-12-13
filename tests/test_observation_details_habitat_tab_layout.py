"""The taxonomy tabs in two columns. Biotope, substrate and grows-on: fields
on the left, note on the right; narrow level dropdowns whose popups wrap long
names. Species: the card on the left, determination and flags on the right."""
from __future__ import annotations

import os
from types import SimpleNamespace

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest
from PySide6.QtCore import QEvent, QPoint, QPointF, Qt
from PySide6.QtGui import QFocusEvent, QFont, QWheelEvent
from PySide6.QtWidgets import QApplication

import ui.observations_tab as observations_tab

# The longest NiN2 level-3 name sits under NA T > NA T29.
NIN2_LONG_PATH = "[269, 450, 452]"
NIN2_LONG_NAME_START = "NA T29-C-2 Stein- og grusstrender"


@pytest.fixture
def dialog(monkeypatch, qtbot):
    fake_client = SimpleNamespace(
        user_id=None,
        fetch_cloud_plan_profile=lambda: {"cloud_plan": "free", "is_pro": False},
        count_remote_privacy_slots=lambda: 0,
        list_remote_observations=lambda: [],
    )
    dialog_cls = observations_tab.ObservationDetailsDialog
    monkeypatch.setattr(observations_tab.SettingsDB, "get_setting", lambda key, default=None: default)
    monkeypatch.setattr(dialog_cls, "_load_objectives", lambda self: {"default": {"is_default": True}})
    monkeypatch.setattr(dialog_cls, "_load_tag_options", lambda self, category: [f"{category}-default"])
    monkeypatch.setattr(dialog_cls, "_apply_primary_metadata", lambda self: None)
    monkeypatch.setattr(dialog_cls, "_apply_suggested_taxon", lambda self: None)
    monkeypatch.setattr(dialog_cls, "_sync_taxon_cache", lambda self: None)
    monkeypatch.setattr(dialog_cls, "_complete_deferred_dialog_setup", lambda self: None)
    monkeypatch.setattr(observations_tab.SporelyCloudClient, "from_stored_credentials", lambda: fake_client)
    # The tracked NiN2 and substrate trees load as in the app.
    widget = dialog_cls(parent=None, observation=None, draft_data=None, image_results=[])
    qtbot.addWidget(widget)
    widget.resize(1280, 1000)
    widget.show()
    QApplication.processEvents()
    return widget


def _show_tab(dialog, tab) -> None:
    dialog.taxonomy_tabs.setCurrentWidget(tab)
    QApplication.processEvents()


@pytest.mark.parametrize(
    ("tab_attr", "fields_attr", "note_attr"),
    [
        ("nin2_tab", "nin2", "nin2_note_input"),
        ("substrate_tab", "substrate", "substrate_note_input"),
        ("grows_tab", None, "grows_on_note_input"),
    ],
)
def test_note_sits_right_of_the_fields_and_matches_their_height(dialog, tab_attr, fields_attr, note_attr) -> None:
    _show_tab(dialog, getattr(dialog, tab_attr))
    tab = getattr(dialog, tab_attr).widget()
    note = getattr(dialog, note_attr)
    if fields_attr is None:
        fields = dialog.host_genus_input.parentWidget()
        while fields.parentWidget() is not tab:
            fields = fields.parentWidget()
    else:
        fields = dialog._habitat_tree_states[fields_attr]["group"]
    fields_rect = fields.geometry()
    note_top_left = note.mapTo(tab, note.rect().topLeft())
    note_bottom = note.mapTo(tab, note.rect().bottomLeft()).y()

    assert note_top_left.x() > fields_rect.right()
    assert note_top_left.y() >= fields_rect.top()
    # The note fills the row the fields set: same bottom edge, within a pixel.
    assert abs(note_bottom - fields_rect.bottom()) <= 1
    # Neither column takes the whole width.
    assert fields_rect.width() < tab.width() * 0.6


def test_long_names_do_not_widen_the_level_dropdowns(dialog) -> None:
    _show_tab(dialog, dialog.nin2_tab)
    combos = dialog._habitat_tree_states["nin2"]["combos"]
    before = [combo.minimumSizeHint().width() for combo in combos]
    dialog._apply_habitat_tree_path("nin2", NIN2_LONG_PATH)
    QApplication.processEvents()
    after = [combo.minimumSizeHint().width() for combo in combos]
    assert after == before
    assert max(after) < 250


def test_chosen_long_name_shows_its_start_and_full_tooltip(dialog) -> None:
    _show_tab(dialog, dialog.nin2_tab)
    dialog._apply_habitat_tree_path("nin2", NIN2_LONG_PATH)
    QApplication.processEvents()
    level3 = dialog._habitat_tree_states["nin2"]["combos"][2]
    assert level3.currentText().startswith(NIN2_LONG_NAME_START)
    assert level3.toolTip() == level3.currentText()
    assert level3.lineEdit().cursorPosition() == 0


def _focus(qtbot, dialog, widget) -> None:
    dialog.activateWindow()
    qtbot.waitUntil(dialog.isActiveWindow, timeout=2000)
    widget.setFocus(Qt.OtherFocusReason)
    qtbot.waitUntil(widget.hasFocus, timeout=2000)


def test_picking_keeps_the_caret_for_editing_and_leaving_shows_the_start(dialog, qtbot) -> None:
    _show_tab(dialog, dialog.nin2_tab)
    dialog._apply_habitat_tree_path("nin2", "[269, 450]")
    QApplication.processEvents()
    level3 = dialog._habitat_tree_states["nin2"]["combos"][2]
    _focus(qtbot, dialog, level3)
    index = next(i for i in range(level3.count()) if level3.itemText(i).startswith(NIN2_LONG_NAME_START))
    level3.showPopup()
    QApplication.processEvents()
    view = level3.view()
    rect = view.visualRect(view.model().index(index, 0))
    qtbot.mouseClick(view.viewport(), Qt.LeftButton, pos=rect.center())
    QApplication.processEvents()
    name = level3.itemText(index)
    assert level3.currentIndex() == index
    assert level3.toolTip() == name
    # Still the field being edited: the caret is where editing expects it.
    assert dialog.focusWidget() is level3
    assert level3.lineEdit().cursorPosition() == len(name)
    # macOS hands focus back to the field once the popup has closed (the
    # offscreen platform never does); a user leaves the field after that.
    if QApplication.platformName() == "cocoa":
        qtbot.waitUntil(level3.hasFocus, timeout=2000)
    # Leaving the field shows the start of the name.
    _focus(qtbot, dialog, dialog.nin2_note_input)
    assert level3.lineEdit().cursorPosition() == 0


def test_backspace_after_a_pick_edits_the_name(dialog, qtbot) -> None:
    _show_tab(dialog, dialog.nin2_tab)
    level1 = dialog._habitat_tree_states["nin2"]["combos"][0]
    _focus(qtbot, dialog, level1)
    index = level1.findText("NA T Fastmarkssystemer")
    assert index > 0
    level1.setCurrentIndex(index)
    QApplication.processEvents()
    qtbot.keyClick(level1, Qt.Key_Backspace)
    QApplication.processEvents()
    assert level1.lineEdit().text() == "NA T Fastmarkssysteme"


def test_typing_to_filter_keeps_the_typed_text_and_cursor(dialog, qtbot) -> None:
    _show_tab(dialog, dialog.nin2_tab)
    level1 = dialog._habitat_tree_states["nin2"]["combos"][0]
    full_count = level1.count()
    _focus(qtbot, dialog, level1)
    qtbot.keyClicks(level1, "fast")
    QApplication.processEvents()
    assert level1.lineEdit().text() == "fast"
    assert level1.lineEdit().cursorPosition() == len("fast")
    assert level1.toolTip() == ""
    names = [level1.itemText(i) for i in range(1, level1.count())]
    assert names and len(names) < full_count - 1
    assert all("fast" in name.lower() for name in names)


@pytest.mark.parametrize("tab_attr", ["nin2_tab", "substrate_tab", "grows_tab"])
def test_tab_reaches_the_note_after_the_fields(dialog, tab_attr) -> None:
    _show_tab(dialog, getattr(dialog, tab_attr))
    tab = getattr(dialog, tab_attr).widget()
    note = {"nin2_tab": dialog.nin2_note_input, "substrate_tab": dialog.substrate_note_input,
            "grows_tab": dialog.grows_on_note_input}[tab_attr]
    order = []
    widget = tab.nextInFocusChain()
    while widget is not tab:
        if tab.isAncestorOf(widget) and widget.focusPolicy() & Qt.TabFocus and widget.isVisibleTo(tab):
            order.append(widget)
        widget = widget.nextInFocusChain()
    assert order[-1] is note
    assert len(order) > 1


def test_narrow_tab_stacks_the_note_below_the_fields(dialog) -> None:
    _show_tab(dialog, dialog.grows_tab)
    page = dialog.grows_tab.widget()
    assert not page.is_stacked()
    total = sum(dialog.taxonomy_row_splitter.sizes())
    dialog.taxonomy_row_splitter.setSizes([360, total - 360])
    QApplication.processEvents()
    assert page.width() < page.STACK_BELOW_WIDTH
    assert page.is_stacked()
    note_top = dialog.grows_on_note_input.mapTo(page, dialog.grows_on_note_input.rect().topLeft()).y()
    genus = dialog.host_genus_input
    assert note_top > genus.mapTo(page, genus.rect().bottomLeft()).y()
    # The host fields keep room for a name such as Pseudotsuga menziesii.
    assert genus.width() >= genus.fontMetrics().horizontalAdvance("Pseudotsuga") + 24


@pytest.mark.parametrize("tab_attr", ["nin2_tab", "substrate_tab", "grows_tab"])
def test_short_pane_scrolls_instead_of_squashing_the_fields(dialog, tab_attr) -> None:
    _show_tab(dialog, getattr(dialog, tab_attr))
    scroll = getattr(dialog, tab_attr)
    page = scroll.widget()
    # A pane far shorter than the fields need.
    scroll.setFixedHeight(80)
    QApplication.processEvents()
    assert page.height() >= page.minimumSizeHint().height()
    assert scroll.verticalScrollBar().maximum() > 0
    fields = {
        "nin2_tab": dialog._habitat_tree_states["nin2"]["combos"],
        "substrate_tab": dialog._habitat_tree_states["substrate"]["combos"],
        "grows_tab": [dialog.host_genus_input, dialog.host_species_input, dialog.host_vernacular_input],
    }[tab_attr]
    for widget in fields:
        assert widget.height() >= widget.sizeHint().height(), widget


def test_wheel_over_an_unfocused_level_scrolls_instead_of_changing_it(dialog) -> None:
    _show_tab(dialog, dialog.nin2_tab)
    dialog._apply_habitat_tree_path("nin2", NIN2_LONG_PATH)
    QApplication.processEvents()
    level1 = dialog._habitat_tree_states["nin2"]["combos"][0]
    assert not level1.hasFocus()
    before = level1.currentIndex()
    centre = QPointF(level1.rect().center())
    event = QWheelEvent(
        centre, QPointF(level1.mapToGlobal(level1.rect().center())), QPoint(0, 0), QPoint(0, -120),
        Qt.NoButton, Qt.NoModifier, Qt.NoScrollPhase, False,
    )
    QApplication.sendEvent(level1, event)
    QApplication.processEvents()
    assert level1.currentIndex() == before
    assert not event.isAccepted()


def test_switching_windows_keeps_the_caret_for_editing(dialog, qtbot) -> None:
    _show_tab(dialog, dialog.nin2_tab)
    level1 = dialog._habitat_tree_states["nin2"]["combos"][0]
    _focus(qtbot, dialog, level1)
    level1.setCurrentIndex(level1.findText("NA T Fastmarkssystemer"))
    QApplication.processEvents()
    end = len(level1.currentText())
    assert level1.lineEdit().cursorPosition() == end
    QApplication.sendEvent(level1, QFocusEvent(QEvent.FocusOut, Qt.ActiveWindowFocusReason))
    assert level1.lineEdit().cursorPosition() == end


def test_large_font_in_a_narrow_pane_still_stacks(dialog) -> None:
    font = QFont(dialog.font())
    font.setPointSize(20)
    dialog.taxonomy_tabs.setFont(font)
    _show_tab(dialog, dialog.substrate_tab)
    scroll = dialog.substrate_tab
    page = scroll.widget()
    # Only what the two columns need at this font may decide.
    page.STACK_BELOW_WIDTH = 0
    total = sum(dialog.taxonomy_row_splitter.sizes())
    dialog.taxonomy_row_splitter.setSizes([360, total - 360])
    QApplication.processEvents()
    assert page.is_stacked()
    note = dialog.substrate_note_input
    note_right = note.mapTo(scroll.viewport(), note.rect().topRight()).x()
    assert note_right <= scroll.viewport().width()


# The Species tab uses the same two columns: the species card, red list and
# AI note on the left; determination, the flags and the common-name language
# on the right.

def _right_of(widget, other, page) -> bool:
    return widget.mapTo(page, widget.rect().topLeft()).x() > other.mapTo(page, other.rect().topRight()).x()


def test_species_tab_puts_determination_flags_and_language_beside_the_card(dialog) -> None:
    _show_tab(dialog, dialog.species_tab)
    page = dialog.species_tab.widget()
    assert not page.is_stacked()
    card = dialog.taxon_picker
    for widget in (
        dialog.determination_method_combo,
        dialog.unidentified_checkbox,
        dialog.uncertain_checkbox,
        dialog.unspontaneous_checkbox,
        dialog.vernacular_language_btn,
    ):
        assert widget.isVisibleTo(page), widget
        assert _right_of(widget, card, page), widget
    # The red list stays under the card, in the left column.
    badge_row_x = dialog.red_list_status_label.mapTo(page, dialog.red_list_status_label.rect().topLeft()).x()
    assert badge_row_x < card.mapTo(page, card.rect().topRight()).x()
    # The language comes first, above Determination.
    button = dialog.vernacular_language_btn
    assert button.mapTo(page, button.rect().bottomLeft()).y() < dialog.determination_method_combo.mapTo(page, QPoint(0, 0)).y()
    # The species column takes about 60% of the width.
    share = card.width() / (page.width() - 16)
    assert 0.5 < share < 0.7, share


def test_species_tab_language_button_names_the_current_language(dialog) -> None:
    text = dialog.vernacular_language_btn.text()
    assert text.startswith("🌐 ") and len(text) > 2
    assert dialog.vernacular_language_btn.menu() is dialog.vernacular_language_menu


def test_species_tab_reaches_the_right_column_after_the_card(dialog) -> None:
    _show_tab(dialog, dialog.species_tab)
    page = dialog.species_tab.widget()
    order = []
    widget = page.nextInFocusChain()
    while widget is not page:
        if page.isAncestorOf(widget) and widget.focusPolicy() & Qt.TabFocus and widget.isVisibleTo(page):
            order.append(widget)
        widget = widget.nextInFocusChain()
    right = [
        dialog.vernacular_language_btn,
        dialog.determination_method_combo,
        dialog.unidentified_checkbox,
        dialog.uncertain_checkbox,
        dialog.unspontaneous_checkbox,
    ]
    for widget in right:
        assert widget in order, widget
    positions = [order.index(w) for w in right]
    assert positions == sorted(positions)
    card_widgets = [w for w in order if dialog.taxon_picker.isAncestorOf(w)]
    assert card_widgets and order.index(card_widgets[-1]) < positions[0]


def test_narrow_species_tab_stacks_the_right_column_below_the_card(dialog) -> None:
    _show_tab(dialog, dialog.species_tab)
    page = dialog.species_tab.widget()
    total = sum(dialog.taxonomy_row_splitter.sizes())
    dialog.taxonomy_row_splitter.setSizes([360, total - 360])
    QApplication.processEvents()
    assert page.is_stacked()
    card = dialog.taxon_picker
    combo = dialog.determination_method_combo
    assert combo.mapTo(page, combo.rect().topLeft()).y() > card.mapTo(page, card.rect().bottomLeft()).y()


def test_narrow_species_tab_stacks_when_new_content_widens_the_card(dialog) -> None:
    _show_tab(dialog, dialog.species_tab)
    scroll = dialog.species_tab
    page = scroll.widget()
    assert not page.is_stacked()
    # The viewport keeps its width; only the card's content grows.
    width_before = scroll.viewport().width()
    dialog.taxon_picker.setMinimumWidth(width_before - 40)
    QApplication.processEvents()
    QApplication.processEvents()
    assert scroll.viewport().width() == width_before
    assert page.is_stacked()
    combo = dialog.determination_method_combo
    assert combo.mapTo(scroll.viewport(), combo.rect().topRight()).x() <= scroll.viewport().width()


def test_wheel_over_unfocused_determination_scrolls_instead_of_changing_it(dialog) -> None:
    _show_tab(dialog, dialog.species_tab)
    combo = dialog.determination_method_combo
    combo.setCurrentIndex(0)
    assert not combo.hasFocus()
    center = QPointF(combo.rect().center())
    event = QWheelEvent(
        center, QPointF(combo.mapToGlobal(combo.rect().center())), QPoint(0, 0), QPoint(0, -120),
        Qt.NoButton, Qt.NoModifier, Qt.NoScrollPhase, False,
    )
    QApplication.sendEvent(combo, event)
    assert combo.currentIndex() == 0


def test_return_elsewhere_does_not_open_the_language_menu(dialog) -> None:
    assert dialog.vernacular_language_btn.autoDefault() is False


def test_choosing_a_language_renames_the_button_in_the_embedded_form(dialog, monkeypatch) -> None:
    settings = {"vernacular_language": "no"}
    monkeypatch.setattr(observations_tab.SettingsDB, "get_setting",
                        lambda key, default=None: settings.get(key, default))
    monkeypatch.setattr(observations_tab.SettingsDB, "set_setting",
                        lambda key, value: settings.__setitem__(key, value))
    import ui.observation_details_dialog as details
    monkeypatch.setattr(details, "update_app_settings", lambda values: None)
    # Embedded in Rediger: not a top-level widget.
    monkeypatch.setattr(QApplication, "topLevelWidgets", staticmethod(lambda: []))
    dialog._populate_vernacular_language_menu()
    assert dialog.vernacular_language_btn.text() == "🌐 Norwegian"
    dialog._on_vernacular_language_selected("sv")
    assert dialog.vernacular_language_btn.text() == "🌐 Swedish"
    # Changed in Settings while this form showed Swedish: picking the saved
    # language from the stale menu still brings the form up to date.
    settings["vernacular_language"] = "de"
    dialog._on_vernacular_language_selected("de")
    assert dialog.vernacular_language_btn.text() == "🌐 German"


def test_language_button_shows_the_translated_language_name(dialog) -> None:
    from pathlib import Path
    from PySide6.QtCore import QTranslator

    translator = QTranslator()
    qm = Path(__file__).resolve().parents[1] / "i18n" / "Sporely_nb_NO.qm"
    assert translator.load(str(qm))
    QApplication.installTranslator(translator)
    try:
        dialog._populate_vernacular_language_menu()
        assert dialog.vernacular_language_btn.text() == "🌐 Norsk"
        assert "Norsk" in [a.text() for a in dialog.vernacular_language_menu.actions()]
    finally:
        QApplication.removeTranslator(translator)


def test_settings_language_change_reaches_the_embedded_rediger_form(monkeypatch) -> None:
    from ui.main_window import MainWindow

    calls = []
    editor = SimpleNamespace(apply_vernacular_language_change=lambda: calls.append("editor"))
    window = SimpleNamespace(
        observations_tab=SimpleNamespace(apply_vernacular_language_change=lambda: calls.append("table")),
        edit_page=SimpleNamespace(editor=lambda: editor),
    )
    monkeypatch.setattr(QApplication, "topLevelWidgets", staticmethod(lambda: []))
    MainWindow.apply_vernacular_language_change(window)
    assert calls == ["table", "editor"]
