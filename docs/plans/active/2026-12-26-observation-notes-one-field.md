# Observation notes: one shared text on the web and the desktop (2026-12-26)

**Status: planned, nothing implemented.** Stage 1 is a bug fix and needs no
decision. Stage 2 needs the owner's choice (below).

## The problem

An observation has three text columns, and the two apps use different ones.

| Column | Web and Android | Desktop | Synced | Shown to others |
|---|---|---|---|---|
| `notes` | the "Notes" box | not shown when "Open comment" has text; used as its starting text when it is empty | yes | yes, on shared finds (community, friend and follow views) |
| `open_comment` | not read or written | "Open comment", sent to Artsobservasjoner | yes | no |
| `private_comment` | not read or written | "Private comment" | never | no |

(Each photo also has its own `notes`. That is a separate field and stays.)

1. **A desktop edit can erase web notes.** `_edit_observation_updates`
   (`ui/observations_tab.py`) saves `notes=None` with `allow_nulls=True`, and
   `notes` is a synced field.
   - "Open comment" empty: the dialog loads the web note into it
     (`observation_details_dialog.py`, `legacy_notes`), and saving moves the
     text to `open_comment`. The web then shows an empty "Notes".
   - Both have text: the dialog shows only "Open comment", so saving any
     edit erases a web note the user never saw.
2. **Desktop comments do not show on the web.**

Production, 2026-12-26 (counts only): 814 observations; 11 with `notes`, 10
with `open_comment`, 1 with both and different texts; 9 have only
`open_comment` and look empty on the web. All 9 are public.

## Stage 1. Stop erasing web notes (desktop, bug fix)

- An edit no longer writes `notes` unless the dialog showed that text and the
  user changed it. Text that came from `notes` is saved back to `notes`, not
  moved.
- When both columns have text, the dialog shows the web note too, read-only
  and labelled, so nothing is hidden. No new column.
- Publishing keeps its current rule (`open_comment`, else `notes`).

*Done when* tests that drive the real dialog and save path show: opening and
saving without touching the text leaves both columns and the push payload
unchanged, for `notes` only, `open_comment` only, both, and neither; clearing
the shown text clears the column it came from; the sync sends no `notes`
change for an edit of another field.

Until this ships: avoid editing, on the desktop, an observation that has both
a web note and an open comment.

## Stage 2. One shared text (owner decision)

**Option A, recommended: `notes` is the shared text.** The desktop's "Open
comment" reads and writes `notes`; "Private comment" stays as it is, labelled
as kept only on this computer. No server change and no web change beyond the
label. `open_comment` is no longer edited; the column stays, since the sync
contract and stored data use it.

**Option B: the web gets a second box for `open_comment`.** More work (web,
Android, conflict handling, perhaps the public views) and two similar boxes
for every user.

Decisions for the owner, with option A:
1. **Moving the text makes it visible to others.** The 9 observations with
   only `open_comment` are public, so their text would appear on the web.
   Show the owner the texts first and move only the approved ones. Not all
   need belong to the owner's account; another account's text is not moved.
2. **The label**, the same in both apps: for example "Notes (shown with the
   find)" and "Private comment (only on this computer)".
3. The one observation with two different texts is merged by hand.

*Work.* Desktop: dialog, publishing, detail views, the portable archive import
and the conflict window use one shared text. Move the owner's existing texts
through the ordinary edit path and an ordinary sync, never by SQL in the
cloud. Update `docs/supabase-sync-contract.md` in both repositories.

*Done when* a note written on either side shows on the other and survives an
edit there; publishing to Artsobservasjoner sends the same text as before; the
owner's canary with one observation passes in both directions.

## Out of scope

Syncing the private comment; photo notes; dropping `open_comment`.
