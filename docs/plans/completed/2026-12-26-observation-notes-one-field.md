# Observation notes: one shared text on the web and the desktop (2026-12-26)

**Status: done (2026-12-26).** Option A, chosen by the owner, is on `main`
(sporely PR #142, with the contract text in sporely-web PR #109) and goes out
with the next desktop release. The owner tried one observation in both
directions on their real account, and approved moving their eight old open
comments: moved on the desktop through the app's own save, then synced. Other
users' old comments are not moved by a program: the user's edit moves them. As
built, two different texts are shown together, the shared note first; the
conflict window still lists both columns when both differ.

Known limit, accepted: when an old open comment is edited on the desktop while
the web adds a note, choosing the cloud's note in the conflict window still
empties the old comment. Only observations with an old comment can get there.

## The problem

An observation has three text columns, and the two apps use different ones.

| Column | Web and Android | Desktop | Synced | Shown to others |
|---|---|---|---|---|
| `notes` | the "Notes" box | not shown when "Open comment" has text; used as its starting text when it is empty | yes | yes, on shared finds (community, friend and follow views) |
| `open_comment` | not read or written | "Open comment", sent to Artsobservasjoner | yes | no |
| `private_comment` | not read or written | "Private comment" | never | no |

(Each photo also has its own `notes`. That is a separate field and stays.)

1. **Desktop comments do not show on the web.**
2. **An edit of a web note does not reach the web.** With "Open comment"
   empty, the desktop shows the web note in that box. Editing it there saves
   to `open_comment`; the web keeps showing the old text.
3. **Clearing it does not stick.** The old web note is back in the box when
   the observation is opened again.
4. **A web note is hidden on the desktop** when both columns have text.

**No text is erased.** An earlier version of this plan said that a desktop
edit clears `notes`, because `_edit_observation_updates`
(`ui/observations_tab.py`) returns `notes=None`. That was wrong: Rediger saves
only the columns that differ from when it opened (`EditPage._changed_keys`),
and that value never differs. Checked on 2026-12-26 with the real window: for
an observation with only a web note, and one with both texts, editing another
field, editing the comment and clearing it all left `notes` as it was.

Production, 2026-12-26 (counts only): 814 observations; 11 with `notes`, 10
with `open_comment`, 1 with both and different texts; 9 have only
`open_comment` and look empty on the web. All 9 are public.

## The choice: one shared text

**Option A, recommended: `notes` is the shared text.** It solves all four
points. The desktop's "Open comment" reads and writes `notes`; "Private comment" stays as it is, labelled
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

*Work.* Desktop: the editor (and its `notes=None`, which goes), new observations, publishing, detail views, the portable archive import
and the conflict window use one shared text. Move the owner's existing texts
through the ordinary edit path and an ordinary sync, never by SQL in the
cloud. Update `docs/supabase-sync-contract.md` in both repositories.

*Done when* a note written on either side shows on the other and survives an
edit there; publishing to Artsobservasjoner sends the text the box shows; the
owner's canary with one observation passes in both directions.

## Out of scope

Syncing the private comment; photo notes; dropping `open_comment`.
