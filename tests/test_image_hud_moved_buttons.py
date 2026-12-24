"""Moving a control onto the image tools bar leaves no stale layout item behind.

``outer.addLayout(row)`` makes PySide register a wrapper for each item already
in ``row``. If Qt then deletes such an item on its own (``button.setParent``),
the wrapper stays registered at the freed address, and the next object Qt puts
there reaches Python as a ``QWidgetItem``. CI saw that as ``AttributeError:
'QWidgetItem' object has no attribute 'setTextElideMode'`` while the Edit page
built its form, after Files and SD card had moved its crop buttons.

The tests ask shiboken whether the old wrapper was released. They read an item
only while its layout holds it: reading a stale wrapper is a use after free.
"""
from __future__ import annotations

import os

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import shiboken6
from PySide6.QtWidgets import QHBoxLayout, QLayout, QPushButton, QVBoxLayout, QWidget, QWidgetItem

from tests.test_files_source import profile, window  # noqa: F401
from ui.image_hud import ToolsHud


def _registered_items() -> dict[int, QWidgetItem]:
    return {
        id(wrapper): wrapper for wrapper in shiboken6.getAllValidWrappers() if isinstance(wrapper, QWidgetItem)
    }


def test_add_tool_releases_the_item_of_the_row_the_button_leaves(qtbot):
    panel, host = QWidget(), QWidget()
    qtbot.addWidget(panel)
    qtbot.addWidget(host)
    outer, row, button = QVBoxLayout(panel), QHBoxLayout(), QPushButton("Crop")
    row.addWidget(button)
    before = _registered_items()
    outer.addLayout(row)
    old = [wrapper for key, wrapper in _registered_items().items() if key not in before]
    assert len(old) == 1  # PySide wrapped it in addLayout: what this test is about

    hud = ToolsHud(host)
    hud.add_tool(button)

    assert not shiboken6.isValid(old[0])
    assert row.count() == 0
    assert button.parentWidget() is hud and hud.layout_.indexOf(button) >= 0


def test_the_files_editor_moves_its_crop_buttons_without_stale_items(qtbot, monkeypatch, request):
    left = {}
    add_tool = ToolsHud.add_tool

    def recording_add_tool(hud, button):
        old = [
            layout.itemAt(layout.indexOf(button))
            for layout in button.parentWidget().findChildren(QLayout)
            if layout.indexOf(button) >= 0
        ]
        add_tool(hud, button)
        left[button.text()] = [shiboken6.isValid(wrapper) for wrapper in old]

    monkeypatch.setattr(ToolsHud, "add_tool", recording_add_tool)
    request.getfixturevalue("window")  # opens Files and SD card's editor in place

    assert left["Crop (C)"] == [False] and left["AI crop"] == [False]
    assert not any(valid for wrappers in left.values() for valid in wrappers)
