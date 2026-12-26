"""The observation's one shared note.

``notes`` is the note both apps show and edit (owner decision 2026-12-26).
``open_comment`` is the desktop's older field for the same thing: it is still
read, and emptied when the user edits the text, but no new text goes into it.
"""
from __future__ import annotations

from collections.abc import Mapping


def shared_note_text(observation: Mapping) -> str:
    """The note to show or publish. Two different texts are both kept, the
    shared one first, so neither is hidden."""
    notes = str(observation.get("notes") or "").strip()
    old_comment = str(observation.get("open_comment") or "").strip()
    if not notes or not old_comment or notes == old_comment:
        return notes or old_comment
    return f"{notes}\n\n{old_comment}"
