# Sync integrity: audit, target architecture and plan (2026-12-14)

Cross-repository audit of sporely-py desktop sync against the sporely-web
database and web client, and the plan that follows from it. It builds on
sporely-py #112 (merged), #113 (open) and sporely-web #93 (open, contract port
of #113). The goal is to remove the causes of the recurring baseline and
dirty-state bugs, not to fix single symptoms.

- **Base:** this branch started at #113's head (`4448c22`), so the
  reproductions cover #113's code; it has since merged #113's D5 fix
  (`ae74cf1`). Line numbers in §2–§4 refer to `utils/cloud_sync.py` at
  `4448c22` unless a file is named.
- **Web:** read-only inspection of sporely-web `main` (`supabase/migrations`,
  `src/screens/find_detail.js`, `src/images.js`, `src/taxonomy-v2.js`,
  `src/location-provenance.js`, `src/sync-queue.js`).
- **Production:** no reads or writes. No migration, deploy or merge.
- **Reproductions:** `tests/test_cloud_sync_interleavings.py`, deterministic
  interleavings: the fake cloud runs a one-shot hook just before or after the
  first matching request, so the tests use no sleep and no threads. The real
  client, `push_all`, `pull_all`, `finalize_sync_candidates`,
  `resolve_conflict_plan` and SQLite run unchanged. A confirmed defect is an
  `xfail(strict=True)` test whose assertion states the invariant; the fix's
  PR removes the marker.

## 0. Owner decisions (2026-12-14)

- Fix D5 in #113 before it merges, with its regression test there. Done:
  `ae74cf1`.
- #114 stays the durable audit, regression suite and plan; it is retargeted
  to `main` after #113 merges.
- The local SQLite schema change for a local edit generation is approved.
- `species_guess` is derived compatibility text, not an independently
  editable identification field, subject to the legacy-data audit in §5.
- The Supabase row-version architecture is approved for design and
  development in an isolated environment. Production migration, deployment
  and retirement of older clients stay separately owner-gated, with backups
  and a coordinated deployment plan.
- **Simplify rather than accumulate compatibility.** The owner is the only
  desktop user. Backwards compatibility with older desktop versions and
  historical local data is not a major concern; SQLite schema changes,
  snapshot format changes and local repair scripts are acceptable. The desktop
  keeps one sync protocol. Interim mechanisms that the target architecture
  would replace (in particular an `updated_at` compare-and-set before
  `row_version`) are dropped. Web functionality, permissions, taxonomy
  identity guarantees, pending user edits and data integrity are preserved.
- The work is organised in four milestones (§9): **A** immediate fixes,
  **B** local integrity and lost-edit protection, including the early web
  PATCH fix, **C** unified field reconciliation, **D** server-enforced
  concurrency protection. D is designed first (§7) so that nothing B or C
  builds has to be undone.

**Second round (2026-12-14):** the architecture and milestones are approved.
- Atomic identification moves to D, as part of `save_observation`, with no
  interim desktop protocol.
- Version-checked deletion gets its own design. Deletion intent is claimed
  before any irreversible media operation.
- The isolated local Supabase stack (Docker) is approved.
- Local SQLite migrations, snapshot restructuring, repair scripts, and removal
  of obsolete desktop compatibility code are approved, with no compatibility
  code for the owner's existing installation.
- Production migrations, deployments and privilege revocations stay
  owner-gated.
- The D0 server contract is
  [`2026-12-14-d0-save-observation-contract.md`](2026-12-14-d0-save-observation-contract.md),
  and it is fixed before B2 and C1.

**Third round (2026-12-14):** milestone A is merged (#113, #115). The owner
accepted the five D0 simplifications:
- (a) no acknowledgement retention before D3;
- (b) one outstanding save per observation;
- (c) minimal receipts;
- (d) no automatic narrowing retry;
- (e) no deletion columns in D1.

**Fourth round (2026-12-15): D1 is approved in principle** (sporely-web #96,
contract sporely-py #120):
1. The three `SECURITY DEFINER` functions (`save_observation`,
   `settle_save_attempt`, `get_active_taxonomy_release`), their private
   helpers and the receipt tables are approved. Explicit ownership checks,
   restricted execution grants and the existing security guarantees stay.
2. Receipts may hold the acknowledged observation content for 30 days; the
   minimal receipt lives until the observation or the account is deleted.
3. The scoped media cascade changes, the `REVOKE TRIGGER` on
   `spore_measurement_mosaics` and the privacy-quota hint are approved.
4. No project-wide `TEMP` or `TRIGGER` revocation in D1. It is a separate
   security-hardening item: inventory effective privileges (including
   `PUBLIC` and inherited grants) and the legitimate dependencies before any
   revocation is proposed.
5. No hard per-observation receipt cap; the existing budget stays. Receipt
   count, storage and excessive-growth monitoring go on the admin backlog.
   Bulk desktop sync must handle the 429 budget correctly (D3 criterion,
   D0 §3.4).
6. The scheduled receipt-image purge is required for production: bounded
   batches, failures visible in operational monitoring. Backup retention is
   documented separately.
7. The production preflight verifies the reviewed trigger function bodies and
   security properties, not only trigger declarations, firing modes and
   owners. A released migration is never edited to accommodate a later
   trigger change.
8. Pre-existing problems are tracked separately. The supautils
   permission-denial crash is a D4 gate: show the hosted project is
   unaffected, or find a supported mitigation, without destructive probes.
9. The database test runner's file-name-only known failures are fixed so
   they cannot mask new regressions.
10. The client-visible contract stays identical in both repositories and
    separates the implemented server capability from what released clients
    use.

Integration order: sporely-web #95, then #96; sporely-py #114, then #120.
No production deployment, project-wide privilege revocation or retirement of
existing interfaces without separate approval. The focus stays on the new
sync architecture and deleting the superseded desktop mechanisms; no new
broad redesign.

Where each decision landed (2026-12-15):
- 4, 5 (backlog), 6 (backup retention) and 8 (pre-existing problems):
  sporely-web `docs/plans/active/2026-12-15-d1-follow-ups.md`.
- 6: sporely-web `20261214130000_schedule_save_receipt_image_purge.sql`
  (hourly pg_cron job, bounded batches, warnings in `admin_sync_health`).
- 7: the D1 install check now covers trigger function bodies, language,
  owner, `SECURITY DEFINER` and settings, and the tables' owners, RLS flags
  and `TRIGGER` grantees; `supabase/save-observation-d4-preflight.sql`
  computes the same for the pre-D1 state, read-only. Run against production
  on 2026-12-15, it matched the reviewed state (latest migration
  `20261209120000`).
- 8 (supautils): production runs supautils 4.0.1; the crash is fixed in
  3.2.2. The D4 preflight re-checks the version.
- 9: sporely-web #95 (signature-matched known failures).
- 10: `docs/supabase-sync-contract.md`, both repositories.

## 1. Invariants

| # | Invariant | Meaning in this code |
|---|---|---|
| I1 | Never advance the baseline over a change that has not been applied, acknowledged or deliberately resolved. | Each snapshot field records a value that the local row holds, or that a resolution chose. A value the desktop has never classified is never baselined. |
| I2 | Never overwrite a concurrent edit without re-evaluating the conflict. | Every cloud write is conditional on the state that was classified. A refused write keeps both edits and is reclassified. |
| I3 | Never stamp an observation synced over unresolved work. | The desktop records "synced" only up to the local edits it actually read before the push or pull, and only when nothing is left undecided. |
| I4 | Every blocking conflict has a resolution mechanism. | Anything that blocks the push gate can be shown and decided in the dialog or settled automatically. |
| I5 | Logical field bundles stay coherent. | The location bundle (coordinates, provenance pair, altitude, accuracy) and the identification bundle (genus, species, common name, identity tuple) are classified, written and baselined as units. |
| I6 | Partial failures, lost responses and retries preserve user intent. | After a crash, refusal or lost answer partway through, the retry reclassifies to the same intent. A half-written bundle never reads as a one-sided change. |

## 2. Findings

### Confirmed defects (reproduced)

| ID | Defect | Invariant | Status | Reproduction |
|---|---|---|---|---|
| D1 | **The observation PATCH has no precondition.** `push_observation` (`:8171`) sends the whole `_OBS_PUSH_COLS` payload, minus unchanged coordinates. The sync classified against the observation list it read at the start. A web save between that read and the PATCH is overwritten on the pushed fields the desktop did not change, because the desktop sends its baseline-equal value back. Exceptions: geography shaping may omit or clear `country_code` and `region_id` (`:2358`), and unchanged or RPC-written coordinates are removed from the PATCH (`:8226`). The same mechanism lets a stale desktop genus/species land beside a newer web identity (I5). | I2, I5 | Open → D | `test_a_web_edit_between_the_sync_read_and_the_patch_is_never_overwritten`, `…_converges` |
| D2 | **Post-write baselines come from a fresh, unconditional read.** `_store_post_push_snapshot` → `_store_remote_snapshot(remote=None)` calls `client.get_observation` after the writes (`:11329`). A web edit between the PATCH and that read is baselined as already seen; the pull skips it and the next desktop push sends the stale local value over it. Same for the identity-review read (GET `:11315`, store `:11317`), keep-local (`:5078`), merge (`:5249`), the conflict plan's final read (GET `:6421`, store `:6446`) and the media materializer's live-GET fallback (`:13300`). Keep-cloud (`:5141`) stores the row it applied. With ordinary Sync now it is worse: the web edit is older than the `synced_at` the push stamps afterwards, so the incremental pull prunes the row (`:12037`) until a full pull. | I1, I2 | Open → D | four safety tests and two `…_converges` tests |
| D3 | **Stamping synced is unconditional, and local edits have no generation.** `push_all` reads the dirty rows once (`:10452`) and after the PATCH writes `sync_status='synced'` with a plain `UPDATE … WHERE id=?` (`:10823`). A desktop save made while Sync runs is marked dirty, then cleared by the stamp, and is not pushed until something else re-dirties the row. Local `updated_at` cannot detect this: it has one-second resolution and sync-owned writes bump it too. The same write order exists in the pull (`:12380`, `:12544`, `:12584`), keep-cloud (`:5139`), merge (`:5218`) and the plan (`:6465`). The pull also applies cloud-only fields with an unconditional local write (`:12439`), through `ObservationDB.update_observation`, the same writer the UI uses (it marks the row dirty, `database/models.py:2431`): sync-owned writes and user edits cannot be told apart today. | I3, I6 | Open → B | `test_a_desktop_edit_made_while_the_push_runs_is_still_pushed`, `…_converges` |
| D4 | **The pull's change check ignored altitude and accuracy.** `_remote_snapshot_has_meaningful_changes` (`:3756`) looped over `_SNAPSHOT_OBS_FIELDS` and identity only. A cloud-only altitude or accuracy change beside a desktop coordinate move read as "no remote change" and the fresh snapshot was stored: the bundle conflict disappeared. | I1, I5 | **Fixed in #115** (`a0f82a1`) | `test_a_cloud_altitude_change_beside_a_desktop_move_stays_a_bundle_conflict` here; parametrised regression tests in #115 |
| D5 | **#113: `finalize_sync_candidates` cleared the review marker after an automatic plan** (`:4809`). `resolve_conflict_plan` sets the marker when an unsettled two-sided field remains (`:6460`); for a field outside the dialog list the branch cleared it without reporting anything. | I3, I4 | **Fixed in #113** (`ae74cf1`; the clear helper is deleted) | moved to `test_cloud_conflict_plan_undecided_fields.py` in #113 |
| D6 | **Blocking conflicts on fields the dialog cannot show.** The push gate and pull classify all 48 snapshot fields plus the bundle and identity (`_analyze_observation_field_changes`); `get_conflict_detail` builds dialog rows only from `_CONFLICT_COMPARE_FIELDS` (17 fields plus identity, `conflict_detail.py:82`). A two-sided edit to any of the 31 standalone fields outside that list (§4), for example `habitat_host_genus`, blocks the push with no way to resolve it in the dialog. | I4 | Open → C | `test_every_blocking_field_conflict_can_be_resolved_in_the_dialog` |
| D9 | **The pull's missing-media retry stamped pending work synced.** The retry branch decided dirty/synced from the media alone, so a field conflict the merge had just found, or a pending desktop edit with no cloud change, was stamped synced when the missing file came back. The Observations-tab refresh downloads missing media and reaches it. | I3 | **Fixed in #115** (`61ccc23`) | `tests/test_cloud_pull_media_retry_keeps_conflict.py` in #115 |
| D10 | **The pull compared the cloud provenance pair only with the local pair.** A desktop move attributed `manual`, beside a web re-attribution of the old point to `manual`, left the pairs equal; the pull stored the cloud pair as seen and the location conflict disappeared. | I1, I5 | **Fixed in #115** (`e8230e6`) | `test_a_pull_keeps_a_cloud_pair_change_beside_a_desktop_move_in_conflict` in #115 |

D9 and D10 came from the Codex challenge of the D4 fix.

### Confirmed by inspection or partial reproduction

- **W1. The web saves are whole-form, unconditional PATCHes.** `_save`
  (`find_detail.js:4612`, update `:4752`) sends `location`, `habitat`,
  `notes`, `uncertain`, `visibility`, `is_draft`, `location_precision`, and
  `ai_selected_*` and `red_list_*` copied from `currentObs`, the row as loaded
  when the page opened. `_persistDetailAiSelection` (`:1575`, retries
  `:1586`, `:1599`) PATCHes `ai_selected_*` and `red_list_*` after an AI
  comparison. Both filter only on `id` and `user_id`. A desktop push that
  lands while the page is open is reverted by the next web save; the desktop
  then adopts the reversion as a cloud-only change, so the desktop edit is
  lost on both sides. The name is not part of this echo: a picked taxon goes
  through `set_observation_identification_v2`, and the name columns are then
  removed from the PATCH (`:1545`, `:4726`). Only a typed free-text name
  without an identity is written by the PATCH (`:4672`).
- **W2. Identity writes are not atomic on the desktop.** An ordinary push
  writes the name in the PATCH, then the identity in a second call
  (`identity_push.py:74`, `:193`). A crash, refusal or concurrent web
  identification between the two leaves a mixed bundle. The web already
  writes name and identity atomically.
- **W3. The identity and location RPCs take no precondition.**
  `set_observation_identification_v2`
  (`20260922140000_atomic_observation_identification.sql:43`),
  `set_observation_selected_taxon_v2` (`20260922130000:42`) and
  `set_observation_location` (`20261012105630:67`) accept no expected
  version, and do not return the written observation.
- **D7. The pull's dirty stamp erases a review marker.**
  `_set_observation_sync_state(dirty=True)` clears every error column
  (`clear_sync_error_state=True`), including `conflict_review_pending`. With
  the D5 test's values, push marks the row, the pull applies the cloud-only
  habitat, finds the host-genus conflict and stamps the row dirty without the
  marker; the finalizer then sees nothing to report. The kept baseline still
  blocks an overwrite. Found by the Codex challenge of D5. Status: by
  inspection. Fixed structurally in B2 (review is a state of its own, not an
  error column a dirty write clears).
- **D8. An automatic plan advances the baseline of an already-baselined,
  undecided image.** #113 withholds only undecided images without a
  baseline row. Reproduced (scratch probe, not committed): local and web
  image notes both changed, plus a cloud-only habitat edit; finalize runs the
  automatic plan, the image baseline becomes the web note, the row is stamped
  synced with no marker. A later push did not overwrite the web note in the
  fake cloud, so the data-loss consequence is not reproduced. Found by the
  Codex challenge of D5. **It behaves the same on `main`**, so it predates
  #113. It is pinned by the strict xfail
  `test_an_automatic_plan_never_baselines_an_undecided_image_conflict`, with a
  passing bound test that a later push does not overwrite the web note.
  Removed structurally in C2 (no automatic execution beside manual work).
- **P1. Privacy narrowing waits behind an ordinary field-conflict review.**
  `_push_narrower_visibility_while_blocked` runs only on the no-baseline
  identity path (Case F). With a two-sided `notes` conflict under review, the
  desktop's public→private change does not reach the cloud, so the
  observation stays public until the user resolves the conflict. Reproduced:
  the strict xfail in `test_cloud_sync_privacy_narrowing_under_review.py`.
  **Fixed 2026-12-17 (branch `claude/d3-privacy-ordering`, on top of
  #125).** Owner approval, 2026-12-17: "Resolve the media-first privacy
  exposure and P1 privacy narrowing behind unrelated conflicts. I approve
  the change in ordering needed to ensure privacy narrowing takes
  precedence." The push's privacy exception now runs in every review state
  (the preflight's field or media conflict, the save classifier's unit
  conflict, unread review and no-baseline review, and Case F) through
  `_narrow_visibility_under_review`: a versioned save of `visibility` alone
  at the version that classification read, deciding and baselining no
  other unit; an outstanding attempt, a 429 and the owner's save pause go
  first. The xfail is flipped; see the D3 entry for the tests and the Codex
  challenge.

### Suspected (mechanism identified, not yet reproduced)

- **S1. Pull and keep-cloud have the D3 race.** They read `local_obs` before
  applying remote fields and media, then stamp synced; a UI save in between
  is cleared.
- **S2. Child-row triggers move the parent's `updated_at`.**
  `touch_observation_updated_at_from_image` and `…_from_measurement`
  (`20260719120000`) bump `observations.updated_at` on child writes. Any
  compare-and-set on `updated_at` would get false conflicts. (One reason to
  skip the `updated_at` interim, §7.)
- **S3. `''` against `NULL` text.** The generic path keeps `''`
  (`values.py:269`); a blank from one client against `NULL` from another may
  read as a change.
- **S4. Download from Cloud discards a pending local media change.** In the
  pull's merge branch `effective_media_changed` is `False` when
  `sync_images=False`, and the media signature is refreshed, so a local image
  metadata edit can be stamped synced and acknowledged without being pushed
  (Codex challenge of D4). Removed structurally by B2.
- **S5. Fast convergence admits blocked rows.** The cheap-convergence branch
  tests `local_status != 'dirty'` (`:12026`), so a `blocked` row with pending
  work can be stamped synced (Codex challenge of D4). Removed by B2.
- **S6. A same-key adoption can commit the link before a baseline.** If the
  finalizer's first plan-state fetch fails after `cloud_id` is committed, the
  next push sees a linked, dirty row without a snapshot and skips the
  three-way preflight (Codex challenge of D5). Removed by B2's single
  transactional commit (link and baseline together).

### Intentional asymmetries (keep, encode in the field registry, §9 C1)

- `region_id` is preserve-only as a value: snapshotted, pulled and
  classified, never sent as a value (`:2360`, `:8281`). It is cleared to NULL
  beside a coordinate move (geography shaping, `:2358`); in D that clearing
  belongs to the location operation.
- `visibility` (cloud) maps to `sharing_scope` (local), with a fallback from
  `location_public`.
- `gps_altitude` and `gps_accuracy` exist only in the cloud. They are
  baselined and count as bundle changes, but are never a local change. A
  desktop-attributed location sends both as NULL, as the web's manual picker
  does.
- `location_source` and `location_status` are never a local change by
  themselves; they are adopted from the cloud and written only beside
  coordinates the desktop changed.
- A two-sided `is_draft` resolves to Draft automatically.
- `taxon_identity` is a virtual field with the release-refusal rules of #112.

### Architectural causes

1. **No version token on observations.** Every reader and writer uses
   last-writer-wins: the desktop PATCH (D1), the desktop baseline read (D2),
   and the web saves (W1).
2. **The baseline comes from a later read, not from what was written.** D2,
   D8. The existing RPCs return no written row, so there is no authoritative
   acknowledgement to baseline from.
3. **Local dirtiness is a flag, not a generation, and sync-owned writes look
   like user edits.** D3, D7, D9, S1, S4, S5.
4. **Several hand-kept field lists.** `_SNAPSHOT_OBS_FIELDS`,
   `_CONFLICT_COMPARE_FIELDS`, `_OBS_PUSH_COLS`, the pull-apply kwargs, the
   pull change check and the conflict-plan bundle keys drift apart (D4, D6,
   D10).
5. **Partial execution is normal.** One observation's sync is several
   requests (location RPC, PATCH, identity RPC, final read) and several local
   commits (fields, baseline in `settings`, status), each with its own
   connection. Every interleaving needs its own retry rule.

## 3. Writer audits

### Baseline writers

All go through `_store_cloud_observation_snapshot` (`baseline.py:273`), a
key/value row in the `settings` table of the same SQLite file, written on its
own connection and commit; the adoption commit writes it in the same
transaction as the link (`:2496`).

| Writer (caller) | Source of `remote` | Verdict |
|---|---|---|
| `push_all` post-push, `_store_post_push_snapshot` (`:11329`) | Fresh GET after writes | **Violates I1 (D2)** |
| `push_all` identity review (`:11317`) | Fresh GET without identity | **Violates I1 (D2)** for non-identity fields |
| `push_all` linked without a write, `adopted_base` (`:11335`) | The row judged at adoption | OK |
| `_commit_linked_observation` (`:2496`) | The fetched row, same transaction as the link | OK |
| `resolve_conflict_keep_local` (`:5078`) | Fresh GET | **Violates I1 (D2)** |
| keep-local and merge linked without a write (`:5080`, `:5251`) | The judged row | OK |
| keep-cloud (`:5141`) | The row it applied | OK |
| merge (`:5249`) | Fresh GET | **Violates I1 (D2)** |
| `resolve_conflict_plan` final read (`:6446`) | Fresh GET, undecided fields withheld (#113) | **Violates I1 (D2)** for decided fields; D8 for baselined images |
| `pull_all` per row (`:12643`) | The list row that was classified | OK (D4, D10 fixed in #115) |
| `pull_all` fast converge (`:12072`) | The list row; child baselines carried over | OK for clean rows; S5 |
| create local from remote (`:12839`) | The list row | OK |
| media materializer, snapshot source (`:13569`) | The stored section, kept verbatim (#113) | OK |
| media materializer, live-GET fallback (`:13300` → `:13569`) | Fresh GET, fields not applied locally | **Violates I1 (D2)** |
| unlink one row (`:3406`) | Clears | OK |
| account reset (`database/models.py:744`) | Deletes snapshot settings by prefix | OK |

### Sync-status writers

| Writer | Guard | Verdict |
|---|---|---|
| `push_all` after the PATCH (`:10823`) | none | **Violates I3 (D3)** |
| keep-local, keep-cloud and merge (`:4984`, `:5139`, `:5218`) | none | **Violates I3** |
| `resolve_conflict_plan` (`:6465`) | none | **Violates I3** |
| `pull_all` (`:12068`, `:12380`, `:12544`, `:12584`, `:12637`) | `local_obs` read before the apply | **Violates I3 (S1)**; retry stamp fixed in #115 (D9) |
| `pull_all` dirty stamp | clears the review marker | **D7** |
| create local from remote (`:12835`), import dialog link (`ui/observations_tab.py:12515`), pull-created link (`:12785`) | new rows | OK |
| `_clear_observation_dirty_if_no_real_changes` (`:2657`) | re-reads the local row inside | narrow window |
| `_commit_linked_observation` (`:2496`) | in the link transaction | same fix |
| unlink to NULL (`:3384`); account reset to `dirty` (`database/models.py:723`) | — | B2 must keep an in-flight commit from restoring an unlinked `cloud_id` |
| privacy `blocked` (`:3821`); image-plan retryable `dirty` (`:3874`) | — | add work |
| raw calibration rescale (`database/models.py:6333`) | raw `UPDATE … sync_status='dirty'`, bypasses `mark_observation_sync_dirty` | B2 must count it as a local edit |
| identity-audit tool, optional `dirty` (`database/audit_observation_identity.py:1622`) | — | adds work |
| bundle and portable imports (`utils/db_share.py:1113`, `utils/archive/portable_import.py:2799`) | new rows, `local` | OK |
| `mark_observation_sync_dirty` (`database/models.py:677`) | clears the review and error columns too | B2: review is its own state |

## 4. Field-coverage matrix (observation level)

Generated from the live constants (`_SNAPSHOT_OBS_FIELDS`, `_OBS_PUSH_COLS`,
`_remote_observation_update_kwargs` plus `_remote_observation_extra_values`,
the location bundle constants, `_CONFLICT_COMPARE_FIELDS`). The web column
comes from `find_detail.js` (`_save`, `_persistDetailAiSelection`) and the
identity and location RPCs.

Columns: **Snap** in the baseline; **Push** sent by the desktop; **Pull**
applied locally; **Check** in the pull's change check; **3-way** in
`_analyze_observation_field_changes`; **Dialog** a dialog row; **Web** written
by the web.

| Field | Snap | Push | Pull | Check | 3-way | Dialog | Web | Notes |
|---|---|---|---|---|---|---|---|---|
| `date` | Y | Y | Y | Y | Y | Y | · | |
| `genus`, `species`, `common_name` | Y | Y | Y | Y | Y | Y | PATCH and RPC | Identification bundle; W1, W2 |
| `species_guess` | Y | Y | Y | Y | Y | Y | · | Derived (§5) |
| `taxon_identity` (virtual) | extra key | RPC | Y | Y | Y | Y | RPC | Identity tuple |
| `uncertain` | Y | Y | Y | Y | Y | **·** | Y | **D6** |
| `unspontaneous`, `determination_method`, `interesting_comment` | Y | Y | Y | Y | Y | **·** | · | **D6** |
| `location` | Y | Y | Y | Y | Y | Y | Y | |
| `gps_latitude`, `gps_longitude` | Y | Y | Y | Y | Y | Y | RPC | Location bundle |
| `location_source`, `location_status` | extra key | with coordinates | Y | Y (#115) | Y (bundle) | · | RPC | Never a local change on their own |
| `gps_altitude`, `gps_accuracy` | extra key | NULL with coordinates | · | Y (#115) | Y (bundle) | · | RPC | Cloud-only bundle members |
| `location_public`, `location_precision` | Y | Y | Y | Y | Y | Y | `location_precision` | |
| `is_draft` | Y | Y | Y | Y | Y | auto | Y | Two-sided resolves to Draft |
| `visibility` (local `sharing_scope`) | Y | Y (renamed) | Y | Y | Y | Y | Y | |
| `ai_selected_*` (5 fields) | Y | Y | Y | Y | Y | **·** | Y (echo) | Merge-protected; **D6**, W1 |
| `red_list_category`, `red_list_categories_json` | Y | Y | Y | Y | Y | **·** | Y (echo) | Merge-protected; **D6**, W1 |
| `habitat` | Y | Y | Y | Y | Y | Y | Y | |
| `habitat_nin2_path`, `habitat_substrate_path`, `habitat_host_*` (3), `*_note` (3) | Y | Y | Y | Y | Y | **·** | · | **D6** |
| `notes`, `open_comment` | Y | Y | Y | Y | Y | Y | `notes` | |
| `publish_target` | Y | Y | Y | Y | Y | Y | · | |
| `artsdata_id`, `artportalen_id`, `inaturalist_id`, `mushroomobserver_id` | Y | Y | Y | Y | Y | **·** | · | **D6** |
| `spore_statistics` | Y | Y | Y | Y | Y | Y | · | Derived from measurements |
| `auto_threshold`, `source_type`, `citation`, `data_provider`, `author` | Y | Y | Y | Y | Y | **·** | · | **D6** |
| `spore_data_visibility`, `country_code` | Y | Y | Y | Y | Y | **·** | · | **D6** |
| `region_id` | Y | NULL beside a move, never a value | Y | Y | Y | · | · | Intentional |
| `captured_at`, `observation_identifications` | · | · | · | · | · | · | · | Intentionally unsupported (`push_payloads.py:55`) |

Derived sets: classifier minus dialog, 35 keys (31 standalone fields plus 4
location bundle keys folded into the coordinate rows); dialog minus
classifier, none; push minus snapshot, none; snapshot minus push,
`region_id`, plus `visibility` sent as `sharing_scope`; pull minus snapshot,
the provenance pair.

C1 replaces these lists with one registry; this table becomes its generated
documentation and the behaviour test of §8.

## 5. `species_guess` semantics

**Finding: the desktop derives `species_guess`; it is not an independent user
value.**

- **Desktop UI:** `get_data` sets the guess to `"genus species"` or `None`
  (`ui/observation_details_dialog.py:4234`, `:4333`); there is no input
  field for it.
- **Desktop writers:** `create_observation` and `update_observation`
  re-derive it from genus and species unless it is passed explicitly
  (`database/models.py:1996`, `:2411`).
- **Pull and initial import:** `resolve_observation_taxon_fields`
  (`utils/taxon_text.py:95`): with genus and species the guess is
  `"genus species"`; with genus only, `None`; with neither, a parseable guess
  is promoted into genus and species. A pulled row never keeps an independent
  guess beside a name.
- **Web:** `set_observation_identification_v2` does not write it, and the
  earlier check found no `species_guess` in `src/` (to be re-confirmed in C3).
- **Comparison:** `_observation_compare_payload` and
  `_baseline_observation_compare_payload` already treat a guess equal to the
  derived name as "no guess". #113 added `species_guess_explicit` to keep that
  meaning across snapshots, for a state no current producer creates.

**Decision (owner):** derived compatibility text. A stored guess is meaningful
only as a legacy fallback when genus and species are both empty.

**Before simplifying (C3, amendment 4):**

1. Audit historical producers and consumers: importers (bundle, portable,
   CSV/legacy), iNaturalist upload, the Artsobservasjoner fallback, gallery
   export, and taxonomy reconciliation evidence.
2. Inventory non-derived stored values with read-only data: the owner's local
   database (a read-only script the owner runs) and, if needed, a read-only
   production query (allowed under AGENTS.md "Production access").
3. Preserve guess-only legacy observations (no genus, no species, a guess).
4. No bulk normalisation or deletion of historical data.

Then: take `species_guess` out of three-way classification and the dialog,
derive it on write (desktop, and server-side in D's save RPC so no client sends
it independently), and delete `species_guess_explicit` and its snapshot key.

## 6. Atomic identification

The web writes name and identity in one `set_observation_identification_v2`
call (`taxonomy-v2.js:449`), from the detail form and the AI path alike; the
desktop uses two calls (W2).

**Decision (owner, 2026-12-14): atomic identification is delivered in
Milestone D, as the identity part of `save_observation` (§7, D0 §3.2).** No
interim desktop protocol is built. A C-stage switch to
`set_observation_identification_v2(p_write_name=true)` would have been a second
protocol that D replaces, with no precondition and no authoritative result.

The rules that stay, wherever the call is made: only a proven identity is
sent (`TaxonIdentity.is_proven_sporely`); a release refusal (`22023`) refuses
the whole call, name included, and keeps #112's refusal record; explicit
clear stays explicit.

## 7. Target architecture (Milestone D design)

### 7.1 Principles

1. **One authoritative write per observation per sync.** All of one
   observation's field, identity and location changes go to the server in one
   call, in one transaction, with one version check. Partial execution of an
   observation's fields disappears.
2. **The baseline is only ever a row that was classified, or a row a write
   returned, after its cloud-only values were applied locally.** No read after
   a write is baselined. A returned row also holds cloud-only changes and
   server-canonical values. The desktop applies them and stores the baseline
   in the same guarded local transaction that acknowledges the write. This
   holds for `no_change` too.
3. **The server owns the version.** A content-scoped `row_version`, bumped by
   a trigger that every writer passes through, internal ones included.
4. **The desktop owns a local edit generation.** "Synced" means "the server
   acknowledged the local state up to generation N, and every kind of pending
   work up to it was settled". It never means "the flag is clear".
5. **One field registry** defines what each field is; every list derives from
   it, on both sides of the wire.
6. **No automatic writes beside manual work.** While an observation has a
   manual conflict, nothing for it is written in either direction until the
   user decides; the decision then goes out as one write covering every
   difference.
   - **Exception:** a strictly narrower visibility still goes through, as
     today's `_push_narrower_visibility_while_blocked` (`:1060`) does. In D it
     is a versioned save of `visibility` alone, so making an observation more
     private is never held back by a review.
   - The review state survives restart. It reopens even when both versions are
     unchanged, it includes every automatic decision, and it clears as soon as
     a classification finds no disagreement. So a row cannot stay stuck.
   - One-sided web edits do not reach the desktop while the review is open.
     That delay is the accepted cost.

### 7.2 Server (sporely-web migrations)

**Three column sets (C1 exports them).** Version scope and write permission are
different questions:

- **Versioned columns.** Every physical column whose change must invalidate a
  desktop baseline. This includes the cloud-only bundle members (`gps_altitude`,
  `gps_accuracy`, the provenance pair) and `region_id`, though the desktop never
  writes them as values.
- **Scalar inputs.** The columns `p_changes` may set.
- **Bundle inputs.** What only the identity and location operations may set:
  genus, species and common name with the identity tuple; and the coordinates,
  altitude, accuracy and pair, plus the `region_id` clearing that a move
  implies.

**Version column and trigger.**

- `observations.row_version bigint NOT NULL DEFAULT 1`.
- One `BEFORE INSERT OR UPDATE … FOR EACH ROW` trigger. On INSERT it sets
  `NEW.row_version := 1`. On UPDATE it sets
  `NEW.row_version := OLD.row_version + 1` when any versioned column of the
  final `NEW` `IS DISTINCT FROM` its old value, else `OLD.row_version`. A value
  a client sends is always overwritten.
- `updated_at`, `media_version`, `image_key`, `thumb_key` and the other
  server-owned columns are not versioned. So the child-touch triggers (S2) and
  media bumps never move the version, and neither does the ban cascade, which
  changes only `media_version` (`20260804120000:609`).
- **Ordering.** Postgres fires BEFORE ROW triggers of the same event in name
  order. Three existing triggers rewrite `NEW`:
  - `trg_observations_updated_at`;
  - `trg_observation_media_version_bump_own`;
  - `trg_location_provenance_invalidate`, which nulls the pair when any bundle
    member changes.

  The new trigger is named `zzx_observations_row_version`. It sorts after those
  triggers, and before `zzy_media_key_retirement_guard` and
  `zzz_sync_identity_guard_obs`, which existing pgTAP tests require to come last
  (D0 §2). Neither of those two rewrites versioned content.
- **Replica mode.** The trigger is `ENABLE ALWAYS`, as the media-key guard is
  (`20261126120000:718`), so it also fires in replica mode. Explicitly disabling
  it requires a repair step that bumps the affected rows. That is a migration
  review rule.
- **The location bundle.** The invalidation trigger nulls the pair whenever a
  coordinate changes, so the save keeps a supplied pair by doing two UPDATEs in
  one call, as `set_observation_location` does today. There is no privileged
  setting. The operations and their effects are specified in D0 §5.
- **The taxon rate guard.** Naming a taxon column in `SET` arms a statement
  guard. Its row guard can return NULL, which suppresses the whole UPDATE
  (`20260830193144:229`). So the RPC builds its UPDATE from the changed columns
  only; a notes-only save never names a taxon column. Zero `RETURNING` rows
  becomes a `{status: 'rate_limited'}` answer that keeps today's retry
  behaviour, never a silent success.

**One save RPC.** The normative signature, answers, errors and
acknowledgement rules are in the D0 contract
(`2026-12-14-d0-save-observation-contract.md`). Where this section differs
from it, the contract wins; the summary below is orientation only.

- **Authorization first.** The function is `SECURITY DEFINER`, with
  `search_path = ''`, granted to `authenticated` only.
  - It locks the row `FOR UPDATE` by both `id` and a non-null
    `user_id = auth.uid()` before it returns anything, a conflict answer
    included. So it never reveals another user's row.
  - A NULL expected version is rejected.
  - `p_changes` may hold scalar inputs only. Identity, name, location,
    ownership and server-owned columns in it are rejected, not dropped.
- **Version check.** A different `row_version` returns
  `{status: 'conflict', row}` and writes nothing.
- **Identity** reuses the internals of `set_observation_identification_v2`:
  - **Releases.** The selected-taxon guard trusts the definer role. The RPC
    checks active-release membership itself; proof stays a client rule
    (`TaxonIdentity.is_proven_sporely`).
  - **Two different `22023` errors.** "Absent from the release" becomes
    `{status: 'refused', reason: 'release'}`. "Invalid unresolved identity
    carrying a concept" becomes an input error, so it is never settled as a
    known refusal.
  - **Inputs that must stay distinct:** an explicit clear, an omitted
    identity, a provider-history-only selection, and the complete external
    tuple with its raw value.
  - **After a genuine refusal,** nothing is written. The client keeps the tuple
    and #112's refusal record. It re-sends the save without the identity, so
    unrelated fields still sync while the identity waits for review.
- **Location** applies the pair CHECKs and the single-statement bundle above.
- **No change.** Equal values return `{status: 'no_change', row}` without an
  UPDATE, which keeps the no-op-write rule.
- **Success** returns `{status: 'updated', row}`. The row is the `RETURNING *`
  result after all triggers: the **authoritative acknowledgement** of
  amendment 2.
- **Existing guards** still run, because the UPDATE passes the same triggers:
  - `aaa_sync_client_write_block` and `trg_000_sync_brake`;
  - the non-public quota (it locks, counts and raises, `20260626110000:115`);
  - the banned-writer guard, which checks `auth.uid()` even under a definer
    (`20261125233000:42`);
  - the media and identity guards.

  pgTAP tests cover each distinct outcome.
- The status vocabulary is the reference library's
  (`private.reference_result`, `20260828143513`).
- **Creation** stays a direct INSERT; its representation is the
  acknowledgement, and `sync_key` adoption makes it idempotent.
  - The selected-taxon guard rejects a proven identity on INSERT, so both
    clients keep a post-create identity step. In D it becomes a versioned
    `save_observation` call with the identity only.
  - `species_guess` is derived on creation as well as on update.

**Deletion is its own owner-gated design, not a D1 item** (D0 §9: claim,
then media cleanup, then finish). Both clients remove
storage before the parent DELETE; the desktop also deletes image rows first
(`:9543`, web `find_detail.js:4824`). A version check at today's DELETE would
come after irreversible media work. The tombstone also records only the owner
and the cloud id (`observation_delete.py:45`). A deletion design must:
- record the intent;
- claim the reviewed version before any media is removed;
- close direct DELETE;
- retry cleanup.

**How unconditional legacy writes are closed (amendment 6).** Until
enforcement, protection is one-sided. Every legacy write bumps `row_version`,
so the desktop and an updated web never overwrite it. A legacy writer can still
overwrite them, though. B1 shrinks that window first; enforcement (D5,
owner-gated) closes it.

- `authenticated` holds a **table-level** `UPDATE`
  (`20260803120000_lock_down_observation_sync_tables.sql:169`). Revoking single
  columns leaves that privilege in force. So D5 revokes table `UPDATE`, grants
  `UPDATE (image_key, thumb_key)`, and verifies the effective privileges under
  the application role.
- The 11 direct update sites in the web `src/`:

| Flow | Sites | D disposition |
|---|---|---|
| Detail form save and AI-history save, with their column-missing retries | `find_detail.js:1575`, `:1586`, `:1599`, `:4752`, `:4766` | Move to `save_observation` (D2) |
| Missing-location-RPC fallback | `location-provenance.js:258` | Delete (D2): the RPC exists in production |
| Cover fill, replacement and single-column retries | `images.js:1678`, `:1690`, `:1703`, `:1721` | Keep the cover-column grant. Only the fill branch is NULL-conditioned. |
| Cover replacement or clearing after an image delete | `find_detail.js:2432` | Keep the cover-column grant |

- **The offline queue** calls the identity RPCs (`sync-queue.js:824`, `:878`).
  Revocation waits until a queued capture completes after the upgrade,
  including a lost response.
- **Installed app builds.** Capacitor packages `dist`
  (`capacitor.config.json:4`), so deploying the website does not upgrade
  installed apps. Revocation waits until installed clients are upgraded too.
- **Older desktop versions:** the revoke, plus the `aaa_sync_client_write_block`
  version list.
- **The old RPC signatures** (`set_observation_identification_v2`,
  `set_observation_selected_taxon_v2`, `set_observation_location`) are revoked
  from `authenticated` at enforcement. Their logic stays as internal helpers of
  the save RPC.
- **Internal definer triggers** (`touch_observation_updated_at_from_*`, the ban
  cascade) write only non-versioned columns.
- **Data-only migrations** keep the triggers enabled, so the version moves and
  clients reclassify.

### 7.3 Desktop

**Push, per observation.**

1. Read the remote row, including `row_version`.
2. Classify local, baseline and remote with the one classifier.
3. If there is a manual conflict, write nothing (except the visibility
   exception) and go to review.
4. Otherwise record a **pending attempt** in the local sync table: the expected
   version and the complete canonical payload, bundles included. Then send one
   `save_observation` call.
   - `updated` or `no_change`: in one guarded local transaction, apply the
     returned row's cloud-only and canonical values, store it as the baseline,
     acknowledge the generation, and clear the attempt.
   - `conflict`: reclassify once against the returned row, otherwise review.
   - `refused`: keep the local state and report.
   - `rate_limited`: retry later.

**Lost response (I6).** Every save carries a client-generated mutation id
with a server receipt (D0 §6). A retry with the same id gets a `replay`
envelope: the original status, the acknowledged image, and the current row.
An expired or uncertain-age attempt is resolved read-only and never re-sent.

**Acknowledgement when the local check fails.** It is applied by
reconciliation unit (a scalar field, the location bundle, the geography, the
identity, the AI selection, the assessment), never field by field within a
unit (D0 §7). This lands in D3; B2 does no acknowledgement retention (owner
decision a).

**Pull.** A candidate is a row whose `row_version` differs from the baseline's,
plus the existing child-change cursor. This replaces the `updated_at >
synced_at` prune and the observation-level change predicates.
- Children keep their own baselines, `withhold_image_ids`, the partial-media
  retry and the periodic safety scan until D6. The measurement cursor reads
  `measured_at`, and a hard-deleted child leaves no cursor entry
  (`20260824120000:35`).
- Download from Cloud makes zero save or delete calls, `no_change` ones
  included.

**Conflict resolution.** One executor. Media operations run first and keep
their retries across a parent conflict. Then one `save_observation` call
carries every field decision, the automatic ones included. Keep-local,
keep-cloud and merge become presets of it.
Exception (owner decision 2026-12-17): a strictly narrower visibility
is saved first, alone, and media runs only once it landed (D3 entry, §9).

### 7.4 Why not an `updated_at` compare-and-set first

The earlier plan proposed it as Stage 5. It is dropped:
- It would be a second desktop protocol to keep and later remove.
- Child touches give it false conflicts (S2), and so does the desktop's own
  location RPC.
- It is not strict, because `now()` can collide.
- It cannot cover the RPCs or give an authoritative acknowledgement.

The owner being the only desktop user removes the reason to ship an interim
first.

## 8. Deletion inventory

What the target architecture removes, rather than only adds. Symbols are on
#113's head; "Milestone" is where the deletion lands.

This is an implementation deliverable. `tests/test_sync_deletion_inventory.py`
checks every whole-symbol deletion against the code:
- a `pending` symbol must still exist;
- the PR that lands its replacement marks it `removed`, and from then on any
  reference fails CI.

Partial deletions (the observation half of a function that keeps a child-row
role until D6) are checked by hand against this table in that PR's review. Observation-level
mechanisms go in D3. Their **child-level** counterparts (image and measurement
baselines, `withhold_image_ids` in the ordinary pull, the partial-media retry,
the optional-column groups of the shared readers) stay until D6.

| # | Mechanism | Symbols / sites | Replaced by | Milestone |
|---|---|---|---|---|
| 1 | Dirty/synced as a stored flag with unconditional stamps | stored `dirty`/`synced` values; the unconditional forms of `_stamp_observation_synced`, `_set_observation_sync_state`; the pull's `remaining_local_changes` and retry stamp decisions | the edit generation, with child-pending, review and blocked as separately selectable states; one transactional `commit_sync_result` | B2 |
| 2 | "No real changes" heuristics | `_clear_observation_dirty_if_no_real_changes`; the cheap-convergence stamp | an unchanged row classifies to nothing to send and is acknowledged up to the generation read | B2 |
| 3 | Review marker as an error column any dirty write clears | `conflict_review_pending` in `sync_blocked_reason`; the clearing in `mark_observation_sync_dirty` and `clear_sync_error_state` | a review state of its own (§7.1.6) | B2 |
| 4 | Observation baselines in `settings`, on separate connections | `_store_cloud_observation_snapshot`, `_load_…`, `_clear_…` over `settings`; the prefix deletes in `reset_cloud_sync_state` | an `observation_sync_baseline` table written only inside `commit_sync_result` | B2 |
| 5 | Legacy lost-link recovery | `legacy_recovery_pending` columns, `_clear_legacy_recovery_marker`, the one-time recovery path | one local repair script the owner runs once | B3 |
| 6 | Pre-migration fallbacks (observation groups) | the observation groups of `_read_with_optional_columns`, `_observation_identity_columns_unsupported`, `_observation_location_provenance_unsupported`, `_sync_key_column_unsupported`, `_MISSING_*_COLUMN_PATTERN`, the insert retry without the pair; web: column-missing retries (`find_detail.js:4766`, `:1586`, `:1599`) and the location fallback | the production schema is required. The shared reader stays for child groups. | B3 (desktop), D2 (web) |
| 7 | Hand-kept field lists | `_SNAPSHOT_OBS_FIELDS`, `_CONFLICT_COMPARE_FIELDS`, `_OBS_PUSH_COLS`, the pull-apply kwarg lists, the conflict-plan bundle keys | the field registry and its three exported sets | C1 |
| 8 | Separate conflict executors | `resolve_conflict_keep_local`, `resolve_conflict_keep_cloud`, `resolve_conflict_merge` and their fresh GETs | presets of the one D3 executor | D3 |
| 9 | Automatic execution beside manual work, and observation-field withholding | the `has_automatic` run beside `has_manual` in `finalize_sync_candidates`; `withhold_observation_fields`, `_unsettled_observation_fields_after_plan`, the Step 10 `_linked_no_baseline_image_conflicts` set | rule 7.1.6 | C2 (rule), D3 (code) |
| 10 | Independent `species_guess` | `species_guess_explicit` (`EXPLICIT_GUESS_SNAPSHOT_KEY`), the guess rows in the classifier and dialog | derived on create and update | C3 |
| 11 | Merge protection for AI and red-list fields | `_merge_cloud_selected_ai_fields`, `_adopt_merge_filled_ai_fields_locally` | minimal payloads, plus applying the returned row's cloud-only values in the acknowledging transaction (§7.1.2) | D3 |
| 12 | Fresh-GET observation baselines | the observation part of `_store_post_push_snapshot` (it also adopts cloud-only image edits: that part stays until D6), the `remote=None` GET mode of `_store_remote_snapshot` for observations, the plan's final read, the materializer's live-GET fallback | the returned row of the save, or the classified list row | D3 |
| 13 | Observation change predicates and timestamp prune | the observation part of `_remote_snapshot_has_meaningful_changes` (including #115's additions), the fast-converge field loop, the `updated_at > synced_at` prune | a `row_version` comparison | D3 |
| 14 | Two-call identity push | the name PATCH plus the second identity call in `identity_push.py`; its retry reclassification; the identity-clear verification GET (`identity_push.py:367`) | the identity part of `save_observation`; `RETURNING` proves the update | D3 |
| 15 | Location RPC before the PATCH | the `set_observation_location` call in the push, the retry acceptance of "aware push effects", the missing-RPC fallback to a coordinate PATCH | the location part of `save_observation` | D3 |
| 16 | Partial-plan bookkeeping for observation fields | the observation-field part of `PartialConflictPlanError` | an atomic save; media keeps it | D3 |
| 17 | Web whole-form echo | `_save` (`find_detail.js:4752`), `_persistDetailAiSelection` (`:1575`) | the B1 minimal diff, then `save_observation` | B1, D2 |
| 18 | Unconditional content writes for `authenticated` | the table-level `UPDATE` grant; the old RPC signatures | the save RPC, plus a cover-column grant | D5 (owner-gated) |

**Kept:**
- `sync_key` identity and adoption;
- tombstones;
- the child-change cursor and the child baselines (until D6);
- the three-way classifier core (`_analyze_observation_field_changes`);
- the bundle rules;
- the taxonomy identity proof and release-refusal rules;
- the visibility-narrowing exception;
- RLS;
- `aaa_sync_client_write_block`;
- `trg_000_sync_brake`.

## 9. Milestones

Each work package is one reviewable PR. Codex `challenge` runs on every
package marked **(challenge)**. Each sync-behaviour change updates
`docs/supabase-sync-contract.md` in both repositories in the same work item.

### A. Immediate fixes (merged 2026-12-14)

| Package | Change | PR |
|---|---|---|
| A1 (challenge) | D5: drop the marker clear; delete the dead helper | #113, merged as `792aeb5` |
| A2 (challenge) | D4, D10 (the change check sees altitude, accuracy and the recorded pair) and D9 (the retry keeps pending work dirty) | #115, merged as `cedaeb4` |

### B. Local integrity and lost-edit protection

B4's fake-cloud hooks come first, so B2 is written against its races.

| Package | Change | Fixes | Migration | Coordination |
|---|---|---|---|---|
| B4 | **Test infrastructure.** See below. | I6 coverage | none in production | Docker locally (heavy step; confirm when starting) |
| B1 | **Web minimal PATCH.** See below. | W1 (most of the window) | none | sporely-web PR; contract text in both repos |
| B2 (challenge) | **Edit generation and one transactional sync commit.** See below. | D3, D7, S1, S4, S5, S6 | **SQLite schema (approved)**, explicit backfill, local repair script | desktop only |
| B3 | **Delete compatibility code:** deletion items 5 and 6 (desktop), after the owner runs the repair script | — | none | desktop only |

**B4: test infrastructure.**
- Extend the interleaving fake with:
  - lost responses (apply, then raise), including a lost response followed by
    a web revert;
  - partial execution and retry;
  - a reset or unlink during a POST;
  - media skipped before the sync started;
  - rate suppression;
  - mixed local-only and cloud-only edits;
  - concurrent local saves during a pull.
- Each race gets a safety and a convergence test (§10).
- Set up an isolated Supabase stack (the `supabase` CLI's local stack;
  sporely-web has `supabase/config.toml` and `supabase/tests`) for D1.

**B1: web minimal PATCH.**
- `_save` and `_persistDetailAiSelection` send only the scalar fields whose
  value differs from the version the user actually edited.
- They never echo `ai_selected_*` or `red_list_*` unless the AI flow changed
  them.
- Identification and location stay complete operations through their RPCs: a
  sparse diff cannot express a bundle.
- The scalar diff becomes D's `p_changes`.
- Tests in sporely-web.

**B2: edit generation and one transactional sync commit.**
- New columns `observations.edit_seq INTEGER NOT NULL DEFAULT 0` and
  `synced_edit_seq INTEGER`. The backfill is explicit: an existing dirty row
  gets `edit_seq = 1, synced_edit_seq = 0`, because `edit_seq > NULL` never
  selects a row.
- **What bumps `edit_seq`.** Locally initiated content changes, in the same
  transaction as the change:
  - edits through the model writers;
  - child image and measurement adds, edits and deletes, including the raw SQL
    paths: the measurement category (`ui/main_window.py:12643`), dimensions
    (`:13900`) and calibration clearing (`database/models.py:6081`);
  - the raw calibration rescale (`:6333`);
  - imports that change existing rows;
  - the identity-audit tool.
- **Pending child work** is a separate flag, not an edit. The pending-image
  scan (`pending_images.py:463`) re-flags existing work and must not create a
  user edit.
- **Separately selectable states:** quota-blocked, review and child-pending.
  The UI selectors (`ui/main_window.py:5599`) are updated to match.
- **Acknowledgement advances only for work actually settled.** If a Download
  from Cloud skipped child media, that media stays pending even though
  `edit_seq` did not change (S4).
- **Sync-owned writes never bump `edit_seq`.** These are the pull's field
  apply, media materialization, link repair and baseline writes. They stop
  going through `ObservationDB.update_observation`'s dirty path.
  - Each is conditional on the `edit_seq` it classified, the `cloud_id` it
    synced and the current link generation.
  - Each runs inside `commit_sync_result`, together with the baseline row and
    the status.
  - A sync-owned apply whose condition fails is skipped and the row is
    reclassified next time.
  - B2 applies no acknowledgement retention (owner decision a). It settles a
    row only when the row's generation did not move during the push; a row
    edited during a push stays pending. Until D3 that can show a spurious
    conflict, but it never loses data. D3 adds unit-by-unit acknowledgement
    (D0 §7.3).
- **Link installation.**
  - Guarded by the link generation, the local `sync_key` and an expected
    unlinked state. A POST that finishes after a reset or unlink cannot put a
    link back.
  - A concurrent content edit may still let the link install. The newer
    generation then stays pending.
  - The reviewed same-key adoption path commits link and baseline together, as
    ordinary adoption already does (S6, `:4830`).
  - The import dialog's synced stamp and its separate image-link transaction
    (`ui/observations_tab.py:12515`) move into one commit.
- **Unlinking and account reset** bump the link generation, and clear the
  link, `synced_edit_seq` and the baseline row in one transaction.
- Deletes items 1 to 4.

**B2 status (2026-12-16, sporely-py, PR pending; desktop only).**
Implemented to the later owner-decided text: the intent specification
(rev 5.2, its §9) and D0 §7.0 and §11, not this table's `edit_seq` /
`synced_edit_seq` columns. Differences from the table above:
- **Per-unit intents instead of `synced_edit_seq`.** `observations` gains
  `sync_edit_seq` (the revision every user edit increments), `sync_held`,
  `sync_child_pending` and `sync_link_generation`; new tables
  `observation_sync_intents`, `observation_sync_reviews` and
  `observation_sync_baselines`. Pending is a live intent, a hold, a review
  or child-pending; `sync_status` stays as a column the UI and selection
  read, but it is derived in the same transaction as its inputs and no
  longer stamped.
- **No pre-send record.** The owner's later decision (§9 "Order", intent
  spec §9 decisions 1 and 2) leaves today's push unchanged before D3 and
  builds no settlement deadline, so D0 §7.0's pre-send record would have
  nothing to settle it. The lost-answer races stay strict xfails for D3.
- **Stale push results are not committed at all** (intent spec §2
  "Revision"): a user edit during a push refuses the push's baseline and
  settle, so a later edit of the same unit can show the accepted spurious
  conflict until D3. Today's re-read baselines (D2) stay until D3.
- **Migration candidates are not put under review.** The classifier does
  not read intents until C2, so a review without a classifier conflict
  could not be resolved in the dialog (I4). Legacy dirty rows are held and
  child-pending (the next sync classifies them three-way); the repair script
  records their candidate intents. Clean rows whose local value differs from
  the baseline are found and fixed by the repair script, not the migration.
- **`shown` values.** The user writer accepts what the editor showed and
  applies the stale-editor rule (a unit written from a value the row no
  longer holds goes to review, not read). No editor passes `shown` yet; the
  editors' wiring is C1/C2's UI.

What landed: `database/observation_sync_state.py` (schema, migration,
intents, reviews, baselines, derived status, shared selectors);
`utils/cloud_sync_impl/sync_commit.py` (`commit_sync_result`,
`install_link`, `SyncGuard`); the push, pull, fast converge,
create-from-remote, materializer, keep-local, keep-cloud, merge, plan and
import-dialog commits through it; sync-owned writes off the user path
(`apply_sync_owned_observation_values`, `sync_owned=` image writes,
child-pending markers); the raw child writers counted as user edits;
unlink and reset through `forget_cloud_binding`; the UI selectors;
deletion items 1–4 (inventory entries `removed`); the repair script
`tools/sync_b2_repair.py`. Fixed races (strict xfails removed): D3 (push),
S1 (pull, both forms), S4 (refresh push and media-skipping pull), the failed
image write after the PATCH, the reset and unlink during a POST, and D7
(`test_an_ordinary_edit_never_dismisses_a_review`). S5 and S6 are fixed
structurally (the cheap stamp only for clean rows, guarded; link and
baseline in one commit) and covered by the B2 state tests. Still strict
xfails, for D3: D1, D2, the lost answer and revert, the transport retry, the
acknowledgement example (§7.3), and the plan's final read; for C1/C2: D6, D8,
the lossless date and the assessment context.

Codex challenge (`gpt-6.2-astra`, 2026-12-16) of the first B2 commits: 16
findings, all checked against the code and confirmed; 14 fixed in full and
2 in part, with regression tests in `tests/test_cloud_sync_b2_state.py`:
- the user writer read its row before taking the write lock (now
  `BEGIN IMMEDIATE` first);
- an account reset during a running sync (a database-wide binding
  generation, checked by every sync commit; a row a pull created for the
  old account is removed again);
- sync child writes after a refused parent (in part: the image metadata and
  delete writes, image and measurement link stamps and adopted image edits
  check the observation's guard in their own transaction; a download that
  creates a new local image row, and the explicit resolutions' child writes,
  do not yet);
- two sync results from one read (the guard carries the baseline revision);
- the create and import paths acknowledging later edits (the insertion
  revision is carried; the import settles media only when every image is
  linked);
- Keep Cloud applying a stale dialog's cloud row (the cloud id must match
  the binding; an unlinked row adopts only its own keyed copy);
- the reviewed same-key adoption link without a baseline (S6: link and
  judged baseline commit together, and a plan that fails before writing
  undoes the link);
- pulls retiring unsent intents (a settle keeps local-only units; a
  no-baseline pull never overwrites a unit with a live intent);
- the refresh push's signature over a skipped image edit, and a signature
  acknowledged beside a refused commit;
- child work settled by the mode rather than the work (child-pending is a
  counter; merge never settles child work);
- calibration clearing not counted as an edit;
- the migration's partial-run, the repair dry run that wrote, legacy review
  markers lost on upgrade, and a compound edit's dependent context.
- a stale plan (in part): a plan whose commit is refused now reports
  `settled: False`; carrying the dialog's review generation into the plan is
  C2's (the review model).

Verification and review: see the PR. The owner runs the repair script once
(dry run first) after installing the build.

### C. Unified field reconciliation

The RPC outcomes and the three registry sets are fixed in D0, before C1.

| Package | Change | Fixes | Migration | Coordination |
|---|---|---|---|---|
| C1 | **Field registry.** See below. | cause 4 | none | the registry export is a contract artifact in both repos |
| C2 (challenge) | **One classifier and the review model.** See below. | D6, D8, I4 | none | dialog layout screenshots for the owner |
| C3 | **`species_guess`:** the §5 audit (read-only), then derived semantics (deletion item 10) | #113 guess limits | none, beyond a local repair script if the audit finds values to preserve | contract text in both repos |

**C1: field registry.**
- One module, `utils/cloud_sync_impl/reconciliation/fields.py`. For each field
  it defines:
  - cloud column and local column;
  - **ownership**: synced, preserve-only, derived, cloud-only bundle member,
    server-owned or local-only;
  - normalisation;
  - comparison;
  - application;
  - presentation;
  - bundle membership;
  - executor writability.
- It exports the versioned, scalar-input and bundle-input sets.
- Every list in deletion item 7 derives from it.
- **The coverage test checks behaviour, not list equality.** For every field it
  builds a two-sided edit and runs the real classifier, the dialog and the plan
  executor. Then it asserts:
  - a synced field resolves either way and converges;
  - a preserve-only field is never sent as a value;
  - a derived field follows its source;
  - a bundle member moves with its bundle;
  - no preserve-only or derived field is writable through the executor.

**C1 status (2026-12-16): implemented, PR open, not merged.**
- `utils/cloud_sync_impl/reconciliation/fields.py` holds one entry per cloud
  column (the 73 of D1), plus the virtual `taxon_identity`, and
  `LOCAL_ONLY_COLUMNS` for every local column without a cloud field. Each
  entry carries the C1 attributes above; `ownership`/`push`/`apply`/
  `executor_writable` describe today's desktop, `disposition`/`unit` the D0
  target.
- Deletion item 7 landed: the snapshot list, the push column list and the
  dialog field list are gone (inventory entries `removed`); the pull's two
  kwarg builders iterate the registry (identical output on 20,000 random
  rows), and the conflict plan's bundle keys are the registry's point
  bundle; the location-bundle tuples of `location_provenance` derive from
  it too. Every derived list equals the list it replaced, in order.
- One behaviour change: `resolve_conflict_plan` refuses a `field` item the
  registry does not mark executor-writable, before any write
  (`_validate_plan_field_items`, ahead of the sync-key adoption link). Before,
  an item for `region_id`, a
  provenance member, a cloud-only or server column would have been PATCHed
  as a value. No released producer creates one.
- Exports checked against D0 §1 and the D1 migration (sporely-web PR #96,
  `private.observation_column_dispositions()`): **no disagreement**, all 73
  rows equal. Production (read-only `information_schema`, 2026-12-16) has
  the same columns minus `row_version`. The export is printed in the shared
  contract ("Observation field registry") and a test keeps it equal.
- Coverage test `tests/test_observation_field_registry.py` (behavioural,
  real classifier, dialog and executor on the fake cloud). It passes for
  every synced field (classifier, executor either way, convergence), the
  preserve-only `region_id`, the executor refusal of 26 non-decision fields
  (before any write), the pulled-name guess derivation, spore statistics
  recomputed from the measurements, and the location bundle (one choice
  brings coordinates, pair, altitude and accuracy; a split choice is refused
  with nothing written). Strict xfails pin the remaining gaps, each checked
  with `--runxfail` to fail at its invariant:
  - 30 synced fields with no dialog row (D6, C2);
  - `species_guess` and `spore_statistics` still decidable as fields
    (C3, C2);
  - a plan's name choice does not re-derive the guess: the cloud choice
    keeps the old local guess (the pull's `allow_nulls` skips
    `update_observation`'s derivation, `database/models.py:2412`), and the
    local choice leaves the web's stale guess in the cloud (C3);
  - the name, AI selection and assessment can be split between the sides
    by a plan (D3; D0 §14.1 item 1).
- Codex review (`gpt-6.2-sol`) of the branch: no legitimate plan from the
  dialog, the automatic planner or a retry is refused. Fixed: the refusal
  ran after the sync-key adoption link, so a refused plan could still link
  an unlinked row (now validated first, with a regression test); the
  registry called the owner, `sync_key` and cover-key columns never written
  by the desktop (now `push='record'`); the point members had a second
  source in `location_provenance` (now derived). Several tests could pass
  vacuously (a failed push counted as quiet, the D0 check rebuilt its
  expectations from the export, the bundle checks skipped absent keys);
  they now assert the push succeeded, compare against D0 written out by
  hand, and require every bundle key.
- Not in C1: D0 §14.1's per-unit edit intent (items 1, 2, 5, 6) and the
  geography-with-point classification (D0 §5.3) stay with B2's intent store
  and D3.
- sporely-web needs the same contract section (identical copy) and, when
  D1 is next touched, a pgTAP check of `observation_column_dispositions()`
  against the contract's JSON block.

**C2: one classifier and the review model.**
- `get_conflict_detail` builds rows and automatic decisions from the classifier
  over the registry, so every blocking field is decidable.
- The review state follows §7.1.6. No automatic plan runs beside manual work,
  except the visibility narrowing.
- Field-specific policies stay: Draft auto-resolution, derived spore
  statistics, the grouped location, and preserve-only `region_id`.
- The executor replacement waits for D3, so C2 does not consolidate callers
  onto an executor D3 rewrites.

### D. Server-enforced concurrency protection

| Package | Change | Fixes | Migration | Coordination |
|---|---|---|---|---|
| D0 | This design (§7), with the RPC outcome vocabulary and the three column sets fixed, before B2 and C1 | — | — | — |
| D1 (challenge) | Supabase, in the **isolated stack only**: `row_version`, the `ENABLE ALWAYS` version trigger, `save_observation`. pgTAP tests for trigger ordering, the column sets, the location final state, the rate guard, conflict, no-op, refusal (both `22023` cases), owner checks, quota and ban outcomes. | W3, S2, the server half of D1 and D2 | **Supabase migration** (not deployed) | additive |
| D2 (challenge) | Web: `_save`, the AI path, identification and location use `save_observation`; conflict UX re-reads and shows the other edit; deletion items 6 (web) and 17 | W1 | none | after D1, against the isolated stack |
| D3 (challenge) | Desktop: one save per observation with a persisted attempt; baselines from returned rows applied in the acknowledging transaction; `row_version` candidate selection; one executor; the owner-wide `save_budget` pause (a bulk sync of more than 600 edits converges without a tight loop, D0 §3.4); deletion items 8, 9 (code) and 11 to 16 | D1, D2, W2 | baseline table gains `row_version` and the attempt record (local) | after D1 |
| D4 | **Production rollout (owner-gated):** backup, migration, web deploy, desktop release, in that order, each verified | — | production migration | separate approval per operation |
| D5 | **Enforcement (owner-gated):** revoke table `UPDATE`, grant the cover columns, verify effective privileges, revoke the old RPC signatures, update the old-client block list; deletion item 18 | legacy bypass | production permission change | after D4, and after queued captures and installed app builds are upgraded |
| D6 | The same pattern for `observation_images`, then `spore_measurements`; then the child-level deletions | — | Supabase migrations | same order as D1 to D5 |

**D5 prerequisite: desktop client activity (2026-12-18).** D5 waits until
installed app builds are upgraded. To see which desktop versions are still in
use, the desktop reports `record_client_activity` with `client='desktop_app'`
and its app version (`utils/client_activity.py`, a separate PR off `main`,
outside the D4a release candidate; no schema or admin change). Before D5,
confirm from `client_activity_daily` that no desktop below the D4 release has
reported recently. Only builds that carry this reporter appear there, so a
desktop older than it is visible only by its absence; weigh that before
concluding. When the S2 write boundary (`sync_writer`) lands, the call needs
its own inventoried path (`account.client_activity`, POST
`rest/v1/rpc/record_client_activity`).

**Order (owner decision, 2026-12-14: D before B2's push changes).** The intent
specification (#119) showed that every pre-D3 push mechanism needs an interim
guarantee. Those are a conditional PATCH, a settlement deadline, and a rule for
compound saves that land partly. The owner chose to build the server side first
instead of any interim:

1. **Done or in review:**
   - A (merged);
   - B1 (sporely-web #94);
   - B4 (#116, and sporely-web #95, the isolated database-test runner);
   - the intent specification (#119).
2. **D0's server items for D1 (D0 §14.2), then D1:** `row_version`, the version
   trigger, `save_observation` with receipts, and their pgTAP tests, all on
   the isolated stack only (sporely-web #95's `npm run test:db`). Codex
   challenges the D1 migration and its tests.
3. **B2, local parts only:** the per-unit intent store, one transactional
   sync commit, the review state, and migration. These follow the intent
   specification once its oracle passes. B2 does not change how the push
   writes to the cloud.
4. **C1:** the field registry.
5. **D2 and D3:** the web, then the desktop, move to `save_observation`. D3
   implements the pushing half of the intent rules on the server's receipts.
6. **D4 and D5:** production rollout and enforcement, owner-gated as before.
7. **C2, C3, D6:** as specified.

This removes intent spec §9 decisions 1 and 2. Before D3, today's push stays
as it is: no interim precondition and no settlement deadline. The races it
leaves open (D1, D2, the lost answer and the revert) stay pinned by their
strict xfails until D3. Decision 3 (comparing the base by value) remains open;
the recommendation is to accept it.

**D3 status (2026-12-16, sporely-py #125; desktop only, unreleased).**
D3 is staged; stage 1 and stage 2 (the executor) are both in #125.
**Owner decision (2026-12-17): keep #125 open; do not merge D3 to `main`
before D4.** Stage 1 and stage 2 land together just before D4, so `main`
stays releasable for the desktop meanwhile. Stage 2 is built on the same
branch as new commits on #125.
- **Stage 1 (push and pull on `save_observation`), landed in the PR:**
  - the wire (`utils/cloud_sync_impl/observation_save.py`): send-once
    `save_observation_rpc` / `settle_save_attempt_rpc`, never retried or
    slept on by the shared HTTP helper; both blocked in Download from Cloud;
  - the scheduler (`utils/cloud_sync_impl/observation_save_push.py`): the
    field classifier lifted to D0 units (a unit changed on both sides is a
    review), the request builder (`p_changes`, the identity operations with
    the explicit-clear rule and the refused-name rule, `set_point` /
    `annotate_point`), the attempt record, delivery (3 resends, then the
    sync stops and the next sync settles), the per-observation 429 wait and
    the owner-wide `save_budget` pause, `conflict` reclassified once, the
    §7.3 unit-by-unit acknowledgement in one `commit_sync_result`
    transaction, replay and receipt handling (§3.6 rules 1–3);
  - local schema: `observation_sync_baselines.row_version` and `.attempt`
    (one attempt per observation; a linked row without a baseline gets an
    empty carrier row); attempts count as pending; `commit_sync_result`
    refuses every other baseline writer while an attempt is outstanding
    (§7.2 serialisation) and consumes the attempt exactly once
    (`acknowledge_attempt`);
  - creation: the INSERT's returned row is the first baseline; phase 1
    omits identity and assessment when phase 2 runs; phase 2 is a versioned
    save at version 1; adoption recognises an interrupted phase 1. The
    frozen create marker of D0 §10 was not built in stage 1 (see
    "Creation marker" below);
  - pull: candidates by `row_version` (deletion item 13 done: the
    `updated_at > synced_at` prune, the cheap convergence and the
    observation part of `_remote_snapshot_has_meaningful_changes`);
    deletion item 12's push part done (no read-back baseline after the
    push: the acknowledged row).
  - Flipped from strict xfails to passing: D1 (both), D2 (snapshot read,
    fast-pull prune, the unseen web edit, convergence), the lost answer and
    revert (both), the web edit after a lost answer, the transport retry
    (both), the §7.3 acknowledgement example (8), the plan-patch
    convergence; the B2 bounds that pinned the pre-D3 spurious review now
    assert the D3 result.
- **Stage 2 (the executor), landed in the PR (2026-12-17):**
  - one executor, `resolve_conflict(client, local_id, preset)` (`keep_local`,
    `keep_cloud`, `merge`, `plan`; `resolve_conflict_plan` is the plan
    preset): media first, then one `save_observation` (`save_resolution`)
    with every field choice; cloud choices applied from the acknowledged row
    in the transaction that consumes the attempt and ends the review;
    `conflict` → `ResolutionConflictError` (nothing more written, review
    open); explicit-clear rule and unread-review block bypassed; a plan unit
    chosen from both sides refused before any write; an automatic choice
    never decides a unit changed on both sides; a recomputed
    `spore_statistics` is a local choice of the same save;
  - the narrowing under review is `save_visibility_narrowing`, a versioned
    save of `visibility` alone (D0 §8);
  - deletion items 8, 9 (code; the unit acknowledgement keeps a unit's
    previous baseline through `keep_previous_observation_keys`), 11, 12 (the
    plan's final read, the materializer's live observation read), 14
    (`identity_push.py` deleted), 15 and 16 (observation fields) removed;
    `push_observation` only creates. The B2-era inventory symbols and the
    identity/location client methods are flipped to `removed`;
  - strict xfails flipped: the plan's final read (D2), the split-unit
    bundles (D0 §14.1 item 1: identity, AI selection, assessment), the
    local-name guess (the server derives it), the Case F narrowing beside a
    concurrent edit (now stops, D0 §8). C2/C3 xfails untouched (P1, the
    cloud-name guess, D6, D8);
  - found by the test migration (three subagents) and fixed: a locally
    edited guess overwritten by the cloud identity; a cleared local
    identity keeping its refusal record; the provider-tuple enrichment of a
    same-concept row never sent; an unknown local country at an unmoved
    point clearing the cloud country (a stage-1 regression of the old PATCH
    rule); a case-only name edit clearing the Red List.
- **Stage 2 Codex challenge (`gpt-6.2-astra`, 2026-12-17): 15 findings,**
  each checked against the code. Fixed with regression tests:
  - (1) an automatic choice deciding a unit on an unknown base (a stale
    `public` published): with an unknown base every difference is now a
    conflict only a user choice decides;
  - (3) the resolution's guard read after the media step: the start state is
    captured before it, a local edit during the resolution refuses it, and
    an outstanding save refuses before any media write;
  - (4) acknowledgement settling child work recorded after the read: the
    child counter read before the media step is persisted and used;
  - (5) a preset sending an assessment for the cloud's taxon (or a country
    for the cloud's point): the dependency rule is re-applied after choices;
  - (6) a same-concept web provider tuple replaced and the Red List cleared
    by a desktop name edit: the cloud tuple and assessment are restated;
  - (7) narrowing without a recorded visibility edit, and again after a
    later web widening: an intent is required, and a landed narrowing ends
    its edit;
  - (8) a narrowing resumed after a 429 bypassing its stop, and the crash
    window: the stop is recorded in the transaction that ends the attempt,
    on every answer path;
  - (10) a resolution finished by a later settle losing its media decisions:
    the review, accepted asymmetry, undecided images, guess choice and child
    counter are persisted with the attempt;
  - (11) the dialog removing a pending or refused resolution as "Applied";
  - (12) the gate's automatic plan failing on a unit whose fields moved on
    different sides: such a unit is left out and stays in review;
  - (13) a guess-only choice discarded: it is applied (cloud) or kept
    (local) and ends the review;
  - (14) the refusal record kept when nothing was sent: cleared in the
    acknowledgement itself;
  - (15) a receipt without its image reviewing a unit the cloud holds as
    sent: agreed units take the sent value as base (version left unknown so
    the next pull reads the whole row), later local edits stay pending.
  - Not changed: (2) media-first can upload a photo under the old audience
    when the resolution narrows the visibility and the save then fails;
    audit §7.3 orders media first, so ordering uploads after a narrowing
    is an owner decision (follow-up); (9) narrowing behind an ordinary
    field review is P1, the C2 rule (strict xfail kept).
- **Creation marker (D0 §10), branch `claude/d3-create-marker` (2026-12-17,
  on top of #125; desktop only, unreleased):** the frozen create marker
  (`observation_sync_create_markers`, its own table: it exists before the
  cloud row) holds the exact INSERT payload and, for a two-phase create, the
  phase-2 request with its mutation id, persisted before the INSERT. The
  INSERT is sent once (`_post('observations')` bypasses the shared helper's
  transport retry; redirects are not followed). An ambiguous answer, or a
  restart with the marker outstanding, looks the row up by `sync_key` and
  judges it against the marker (`classify_found_row`): one phase as sent is
  adopted settled; two phases at version 1 are adopted and phase 2 runs with
  the frozen id; phase-2 values present settle the id and the row settle
  returns is rechecked and adopted; anything else is review (a local row that
  now equals the found row converges). Nothing found is **create uncertain**
  (blocked, `create_uncertain`; Sync log "Upload again"); a failed lookup
  decides nothing. `install_link` ends the marker and stores phase 2 as the
  row's attempt in one transaction; an unsent phase 2 is dropped when its
  units changed locally, or when the row moved (an unread identity review if
  the units are empty above version 1). A `23505` and rows from older builds
  keep the pre-marker adoption. Tests: `tests/test_cloud_sync_create_marker.py`
  (34); the stage-1 tests that pinned the POST retry now pin one POST. No
  strict xfail covered this. **Codex challenge (`gpt-6.2-astra`): 14
  findings**, each checked against the code. Fixed with regression tests: (1)
  phase-1 units changed and changed back above version 1 sent the identity
  automatically (now an unread identity review); (2) two senders could both
  freeze a marker (insert-if-absent, replace only by its sender); (3) a
  phase-2 receipt under a newer adopted baseline looped forever (the settled
  row is rechecked and adopted); (4) a marker frozen under another account
  was judged and recreatable (refused); (9) adoption consumed a later
  location-precision confirmation; (10) the unsent-phase-2 discard did not
  recheck in its transaction; (11) both sides making the same edit stayed in
  a review the dialog could not show (converges); (12) redirects; (13) an
  incomplete marker could authorize adoption. Not changed: (5) a failed
  keep-cloud resolution that reverts its link loses the marker (pre-existing
  revert path; the next create meets `23505` unless the cloud copy was
  deleted meanwhile; follow-up); (6) deleting an unlinked row whose INSERT
  landed leaves the cloud copy (pre-existing, deletion design D0 §9); (7)
  identity outcome attribution and the refusal record's release id
  (pre-existing, already deferred above); (8) downgrade (owner: no
  compatibility); (14) Upload again acts on every uncertain row listed in
  the Sync log (a bulk decision on the listed set; per-row choice is a
  follow-up if wanted). The wire check on the isolated stack belongs to the
  release-candidate step.
- **Privacy ordering and P1 (2026-12-17, branch `claude/d3-privacy-ordering`,
  cut from #125's head `16c1f55`; not merged).** Owner approval, 2026-12-17:
  "Resolve the media-first privacy exposure and P1 privacy narrowing behind
  unrelated conflicts. I approve the change in ordering needed to ensure
  privacy narrowing takes precedence." This answers stage 2 challenge items
  (2) and (9) above.
  - **New resolution order** (the contract's "Privacy narrowing comes
    first" paragraph): when the resolution sends a strictly narrower
    visibility, (1) `save_observation` of `visibility` alone at the
    resolution's read (`narrow_resolution_visibility`), acknowledged for
    that unit only; (2) the media step; (3) one save of every other choice
    at the version the narrowing returned. Media runs only after `updated`
    / `no_change` (and a replay whose current row did not move); conflict,
    quota, 429, the save pause and an unknown outcome stop before media.
    A widening, or the cloud's visibility chosen, keeps media → one save.
    The audit §7.3 "media first" rule is amended accordingly.
  - **P1** as recorded in the finding (§2).
  - Tests: `tests/test_cloud_sync_resolution_narrowing_order.py` (order on
    success; no media on conflict, quota, `taxon_rate` and `save_budget`
    429, outage; a lost answer settled by the next sync; a media failure
    after the narrowing; widening order; keep-cloud; the plan preset and its
    conflict; refused-identity round) and
    `tests/test_cloud_sync_privacy_narrowing_under_review.py` (P1 flipped
    under a two-sided `notes` conflict, the review left open and nothing
    baselined; the save classifier's unread review; a later web widening
    not narrowed again; a lost answer settled, never resent; a `taxon_rate`
    429 waiting for its time; the save pause).
  - **Codex challenge (`gpt-6.2-astra`, 2026-12-17): 9 findings**, each
    checked against the code. Fixed with regression tests: (1) a replayed
    narrowing whose current row was widened again let media follow (now a
    conflict before media); (2) the measurement and spore-summary repair
    passes wrote children of an observation whose narrowing had not landed
    (now held, `child_writes_held_for_privacy`); (3) the gate's automatic
    plan restarted a stopped narrowing, and a plan leaving a narrower
    visibility undecided uploaded media (both refused before any write);
    (4) a local edit during the resolution's cloud read was missed (the
    start guard is checked against the row read, and again after the
    narrowing); (5) the no-baseline adoption of a compatible identity
    copied the cloud's visibility over a local narrowing (visibility is no
    longer adopted there; pre-existing); (6, first path) a later review of
    the visibility unit erased the narrowing's stop record (now kept); (7) a
    partial plan's retry read its own narrowing as drift (a
    `narrow_visibility` operation is verified); (9) a narrowing held by the
    save pause was reported as an error instead of the pause.
  - Not changed (follow-up, owner or C2 decision): (6, other paths) a
    landed narrowing writes no baseline, so after the review ends without
    deciding the visibility, a later web widening reads as unchanged
    against the old base and the desktop's private is sent again; and a
    narrowing found already converged leaves its intent live. The D0 §8
    reading ("a later widening is a new cloud change, classified normally")
    needs a visibility-unit baseline (row version left unknown, as §3.6
    rule 3) or a persisted convergence record: a persistence change, left
    for the owner. (8) A failed child read (image metadata) before the
    preflight stops the observation before its narrowing in that sync
    (availability; the next sync retries). Also reported by Codex, outside privacy and
    not reproduced here: the same no-baseline adoption overwrites other
    local edits (for example notes) with the cloud's; recorded for C2. Child writes stay held while a
    landed narrowing's review is open (until the resolution baselines it).
- **Contract review of the release candidate (2026-12-17, branch
  `claude/d4-rc-contract-fixes`, cut from the desktop release candidate
  `2a384f1`; web branch of the same name from `6f9dee8`; not merged).** A
  read-only Codex review (`gpt-6.2-astra`) compared the reconciled
  `docs/supabase-sync-contract.md` with the code and the D1 SQL and listed
  30 discrepancies (rule 28, creation and acknowledgement, location
  provenance and privacy ordering, other D4 text). Each was checked against
  the code. Code defects, fixed with regression tests: the create-marker
  convergence fallback and the keyed adoption compared only the selected
  ID, so two different unresolved identities converged and phase 2 was
  dropped (the comparator now follows the classifier: the same selected
  concept, or without one the same state and provider tuple; a cloud row
  holding its own unresolved identity is no interrupted identity step); a country-only
  edit on a cloud row without a point sent a no-point `set_point` with a
  null pair and erased a recorded `none`/`denied` or `none`/`skipped` (it
  restates the cloud's pair); the gate's automatic plan passed
  `explicit=True` and so bypassed the explicit-clear rule (only a user's
  identity choice does now). The `taxon_rate` 429 of a narrowing under
  review is not reachable (the taxon-rate trigger fires only on an UPDATE
  of the taxon columns); a gateway 429 is reported as a pending narrowing,
  which is accurate. Every other discrepancy was text: the contract now
  states what the release candidate does, the `D3 create marker` and
  `privacy ordering` paragraphs are merged into the D3 section without
  their delimiters, and texts about released clients are labelled. **Codex
  challenge of the fixes (`gpt-6.2-astra`): 8 findings**, each reproduced
  or checked. Fixed with regression tests: (2) a never-updated row with its
  own unresolved identity read as an interrupted identity step; (3) the
  joined identity key (colon ambiguity, `raw_external_id`); (4) a chosen
  assessment travelled alone when the plan left its identity undecided
  (withheld), onto the cloud's other taxon; (5) a cloud-selected
  unverified ID or a Sporely-namespace tuple compared as asserted; (6) a
  read without identity columns (fails closed now); (8) a sent country
  change kept the old region locally (the server's cleared region is now a
  default of the save). Not changed: (1) after the clear rule withholds an
  identity its baseline follows the cloud (D3 design, "a pre-identity
  snapshot reconciles once and is then recorded"), so a later sync may
  send the rename as a deliberate clear; the automatic plan now behaves as
  the ordinary push does; (7) a read without location provenance columns
  happens only against a server that lacks them, never against D1. Open,
  not regressions of the release candidate: the stored `spore_statistics`
  is sent without proof that it was recomputed (C2); a one-phase INSERT
  sends the stored local `species_guess`, not the derived value (C3); the
  identity operation sends `raw_external_id` filled with the external id
  when none is stored, which D0 §4.5 forbids (owner decision: fix in the
  builder, or amend D0). **Second challenge of the fixes: 8 findings.**
  Fixed with regression tests: (1) a taxon sent by a later plan cleared a
  local assessment the earlier plan had held (under an automatic choice
  the taxon and its undecided local assessment now stay in review
  together; a user's choice decides as D0 §4.4 says); (2) the column
  comparator refused a v0.9.25 row whose legacy RPC stored the Sporely
  tuple beside the concept, so legacy recovery would create a duplicate,
  and (3) refused rows differing only in `raw_external_id`, which the
  review shows no difference for (the comparator now follows the
  classifier: the concept decides beside a concept, and the raw value
  never decides; this also answers (7)); (6) an interrupted phase 1 or
  identity step accepted a read without the identity columns; (8) a
  missing facade re-export. Open: (4) a receipt without its image drops a
  resolution's held review until the next classification reopens it
  (verified: no overwrite; the fix `5159a2e` was reverted after the third
  challenge showed it marked an unread review read again); (5) after a
  receipt without its image a country change can leave the old region
  locally (display only; the region is never sent). **Third challenge
  (narrow, regressions of the second-round fixes): 2 findings, both
  reproduced and fixed:** the review fix above (reverted), and holding the
  taxon with its undecided assessment left a dialog choice unappliable (the
  dialog has no assessment row). Carrying the local dependent with a user's
  choice instead (`9a36237`) drew a fourth, narrow challenge: 3 findings,
  all reproduced (a refused taxon, an unchanged wire identity and a
  same-point coordinate choice each sent a dependent nobody chose), so the
  rule now applies only to the automatic plan (`fix(D3): only an automatic
  choice holds ...`). Open (D6, C2): the dialog has no assessment row, so
  a user who chooses a local taxon cannot keep a local assessment change
  apart from it.
- **Codex challenge of the release candidate (2026-12-17, branch
  `claude/d4-rc-dependency-fixes` from `4d1ca09`; not merged).** Nine
  findings and a P3, each reproduced with a failing test first. Checked
  against `2a384f1`: 1 to 5 (dependents) and 6 (a create review's undone
  link deleted the marker; every dialog resolution of a create review
  failed as drift on the local link) are pre-existing; 7 and 9 became
  reachable through the comparator fixes `92db3fe`/`8dac55d` (the parent
  converged the two identities instead); 8 (v0.9.25 legacy duplicate) is
  a regression of them. Fixed: a dependent travels with the side of its
  dependency (`ba7a0cc`); the create review keeps its marker and its
  identity choice (`4cb9b7c`); legacy recovery compares with what v0.9.25
  sent (`d7c4ad2`); the identity key escapes its columns (`682832c`); the
  P3 region after a receipt without its image (`b16f728`). Three Codex
  re-challenges (`gpt-6.2-astra`) followed. Round 1 (16 findings) and
  round 2 (17 findings) were each verified with failing tests and fixed in
  `9d3aefa` and `1985f85` (the ordinary push and the pull follow the
  dependent rules; the 23505 and stale-push paths keep the marker; an
  unread adoption review; a resolution is settled only with no review
  left; see the commit messages), except: an assessment edited after a
  standing release refusal (D0 §4.3 semantics), the cloud `region_id` as
  no unit member (C1), a local unresolved tuple against a cloud row
  without identity (classifier policy, nothing lost), a refused identity
  settled by #112's record (by design). **Round 3 was not clean; per the
  task limit it was not fixed.** Open, verified by reading only: P1, a
  second full pull overwrites the baseline the first kept
  (`baseline_kept_fields` acts only in the remote-changed branch); a
  shared-same assessment is baselined by an unrelated save while the taxa
  conflict; the pull applies a cloud species beside a local genus (field
  pull of one unit, pre-existing); a shared category with a cloud-only
  per-country value reads as a cloud-only assessment
  (`_own_unit_decision`), so a local taxon choice clears the local
  assessment; a receipt recovery whose dependent stays in a read review
  lets the next push reverse a later web edit; an assessment default lands
  on a taxon edited during the save (only an `apply_remote` dependent is
  checked); the automatic plan's cloud taxon leaves a cloud-only
  assessment behind; an automatic media-only plan links an adoption row
  and ends its review; preflight marks the unread adoption review read;
  an edit during link installation skips the unread review; the unread
  review blocks sends but not cloud applies; a marker frozen between the
  plan's marker read and its link is not restored; the undo's binding
  check is not in its transaction; two overlapping plans share the
  adoption-link tracking. P2: a same-taxon rename beside an assessment
  conflict leaves no chooser; the comparator rejects a local Sporely
  namespace tuple the classifier reads as the cloud's concept; Keep cloud
  reports settled after a concurrent local identity edit; a 23505 lookup
  failure sends an older build's keyed upload through the marker
  comparison (review instead of adoption). Owner decisions: dialog rows for
  the assessment, the country and the other non-dialog fields (citation
  and so on): without them a pure assessment or country conflict, and a
  create-adoption difference in a non-dialog field, cannot be decided
  (held unreviewable, or pushed as a local change after the resolution).
  Fake-cloud and in-memory evidence only.
- **Owner decision (2026-12-17): dialog rows; adoption reviews stay out
  of automatic paths** (same branch, from `9245646`). The conflict detail
  gets rows for every classified field outside the per-field list (the
  assessment with the taxon, the country with the point, the AI
  selection, citation and the rest; `6e00a78`); the dialog shows a
  dependent row following its taxon or point choice until chosen apart,
  with translated labels (`3c43a03`). Audit D6 closes (30 registry xfails
  and the interleaving xfail pass). The push, the pull's apply, the
  child repairs, the tombstones and the gate never touch an unlinked or
  adoption-linked row under review; only the user's resolution ends it;
  the link keeps the create marker until then (`d8dcd85`). Every round-3
  finding has a test that failed at `9245646` (D1 to D8, A1 to A10; D6
  and A10 tests were rewritten until they reproduced) and is fixed in
  `6e00a78`/`d8dcd85`. Codex re-challenges: round 4 (17 findings) fixed
  in `bcd315d`, round 5 (21 findings and a P3) fixed in `16117dd`, each
  with tests that failed before (16 of 17 and 17 of 19; the receipt
  inputs of round-5 items 9 to 11, the adoption media item 15 and the
  provenance row item 17b were fixed by reading). **Round 6 was not
  clean; per the task limit it was not fixed.** Open (verified by Codex,
  not by a test here): P1, a pull without a baseline stores the cloud
  value as the baseline of a reviewed field it kept, so the next push
  overwrites it (and applies a cloud point while holding the country);
  a pull with a baseline applies a remote-only unit under an unread
  stale-editor review; the no-baseline compatible-identity adoption in
  the push applies cloud fields over an unread review; a receipt without
  its image replaces the resolution's decisions with `send`, losing a
  restated cloud assessment and an adoption plan's unsent choice; an
  unread dependent's review is marked read by an unsettled resolution;
  an unlinked adoption converges on observation fields while a paired
  image caption still differs. P2: unlinked-review tombstones and a
  marker-less new observation under a stale-editor review; adoption
  reviews with only an image caption or statistics difference are
  skipped by the dialog; the convergence acknowledgement ignores a cloud
  region and a photo arriving meanwhile; a refused identity retires an
  edit made during the resolution; a replay with a newer cloud edit
  settles; Keep cloud with differing guesses (the guess is derived from
  the names until C3); a location-precision mismatch makes an adoption
  chooser unusable; the cleared note with a local Sporely-namespace tuple
  of the cloud concept. Several are pre-existing paths of D2/B2 (the
  stale-editor review, the no-baseline pull, replays) that the new
  isolation rule now exposes. Fake-cloud and in-memory evidence only.
- **The review rule** (owner decision 2026-12-17; same branch, from
  `39c8108`). No automatic path (pull apply, push, preflight, the gate's
  automatic plan, child and image repairs, tombstones, receipt recovery,
  replays) applies a value to, sends or re-baselines a unit under any
  open review, and only the acknowledgement of the user's resolution ends
  one (`535ffb8`). It is enforced in the places every observation write
  goes through: `commit_sync_result` (outside `resolution_scope` it keeps
  reviewed units at their old baseline, writes no intent for them and
  ends no review), `record_save_attempt` (refuses a save that would send
  a reviewed unit, counting server side effects) and
  `_apply_remote_observation_fields` (drops reviewed fields). Children do
  not go through those writers, so they have one shared gate
  (`children_locked` / `child_writes_reviewed`) called by each child
  writer: image pull and push, measurement push, mosaic backfill, the
  materializer, the EXIF backfill, the publish-exclusion repair and the
  tombstones; the create INSERT bypasses `record_save_attempt` and the
  stale-editor review covers its pre-link window. The owner accepted an
  automatic acknowledgement only for fully identical copies (every sent
  field, provenance, children, statistics, stored precision; the cloud
  region is taken). Round 6 (the task's list): every P1/P2 got a test
  that failed at `39c8108` and is fixed in `535ffb8`/`3750285`, except
  items 4 and 11 (fixed by reading; the item-4 test passed before) and
  items 7b and 12 (not changed: a never-uploaded row gets no
  stale-editor review, and Keep cloud with differing guesses waits for
  the guess derivation of C3). Dialog rows are compact and the
  point chooser is named "Location (coordinates)" (`8c7d526`). Codex
  rounds: 7 (13 P1, 3 P2) fixed in `f92c80d`, 13 of 14 tests failed
  before; 8 (13 P1, 4 P2) fixed in `8407936`/`71d9d7e`, 13 of 14 tests
  failed at `f92c80d` (the precision drift test passed before; items 6,
  8 EXIF and 11 fixed by reading; an INSERT of an unlinked row with an
  old review overwrites no cloud value and is left as is). **Round 9
  (the last allowed) was not clean: 9 P1, 6 P2, 1 P3.** Its three
  regressions of round 8 (a refused narrowing raised `NameError`; a
  push refused by the rule could not start the privacy narrowing; a
  review opened after the comparison ended when the plan chose its
  unit) are fixed in `96ecb1e` with tests that failed at `bae8c15`.
  Open (verified by Codex, not by a test here): P1, the no-baseline
  identity adoption replaces a pending common-name edit; the gate
  recomputes statistics under a `*` review; a queued tombstone with a
  stale local parent deletes a photo of a reviewed row; the first
  delivery (and the frozen INSERT) sends a unit reviewed after the
  attempt was recorded; an automatic image plan built before a review
  pushes a caption; a resolution's blanket scope applies values of a
  review opened while it runs (the pre-baseline image adoption, a
  notes review opened during the RPC), and its review set is computed
  before the commit transaction; a receipt replay under an enclosing
  resolution scope clears an unrelated review. P2: identical-copy
  acknowledgement misses a provider tuple, an accepted local-only photo
  and observation drift during its second child read; a reviewed
  precision fails plan validation (guarded fingerprint) and Keep cloud
  settles without applying it; a provenance-only `*` review has no
  chooser; a read review with a cloud-only change is never reported. The
  findings are the same class as rounds 7 and 8 (automatic writes and
  review ends outside the central checks, now mostly races between a
  review being opened and an already-running save, plan or resolution),
  narrowed from whole write paths to timing windows and identical-copy
  edge cases. Fake-cloud and in-memory evidence only.
- **The review generation** (rounds 10 to 12; same branch, from
  `a0a350f`). The timing-window class is closed structurally inside the
  approved rule, without a schema change: a resolution captures, per
  observation, the reviews it shows (unit and read state; the dialog's
  plan, the units its comparison showed) and every commit compares the
  row's reviews with that capture in its own transaction
  (`sync_commit.resolution_scope`, `fresh_review_units`). A fresh review
  (opened since, or turned unread) holds its unit for the resolution
  too, and only the reviews shown end. The send re-checks just before
  it leaves: the first delivery of a save is discarded, the frozen
  INSERT ends its marker, and each child write of a plan stops. Automatic
  steps inside a resolution (receipt recovery, the tombstone queue) run
  outside its scope, and it shows none of another row's reviews. Every
  linked row under review is reported after a push, so the gate's chooser
  or identical-copy acknowledgement can end it. Round 9: every open P1
  and P2 got a test that failed at `a0a350f` (14), fixed in `8aec97c`.
  Codex round 10 (10 P1, 4 P2) fixed in `070cac2` (7 tests failed
  before); round 11 (9 P1, 2 P2) fixed in `67a2627` (6 tests failed
  before); round 12 (14 P1, 2 P2): its regressions of rounds 10 and 11
  fixed in `f42e56d` (7 of 8 tests failed before). **Round 12 was not
  clean.** Open (verified by Codex, not by a test here): the photo
  metadata resolution path (a photo-A choice also pushes reviewed photo
  B's metadata; the observation-wide anchor pass uploads a kept-local
  measured photo's row; choosing a cloud clear of mount medium leaves
  the local value; the image-order policy restore raises `TypeError`;
  the gate's automatic photo merge applies a whole cloud photo before a
  local caption upload); the dialog compares no `measure_color` and reads
  text captions as numbers (now stuck, no longer settled as identical);
  a receipt recovery or edit that turns a shown review unread between
  the comparison and Apply (the plan carries unit names only); a late
  settle that rereads children; a caption edit between plan validation
  and the cloud-image apply. Not changed by decision: the desktop's
  identification clear on a no-baseline row reads as unknown names
  (Stage C, round 2 item 1; an owner question). Fake-cloud and
  in-memory evidence only.
- **The executor redesign** (from 2026-12-17; branch
  `claude/desktop-sync-redesign`, design
  `docs/plans/active/2026-12-17-desktop-sync-executor-redesign.md`). The
  owner stopped the review-and-patch cycle after round 12 and approved a
  redesign around a few invariants, each enforced in one place, deleting
  redundant paths instead of adding guards. Done 2026-12-18: S0 (Codex
  checks of the design: the parent `updated_at` bracket rejected as a
  coherent read; D6's version half with a one-snapshot child inventory on
  the isolated stack, sporely-web draft PR #101, pgTAP and a released-client
  wire check with a control run), S1 (one comparator, five deleted; Codex
  review fixed: a photo is one decision shown whole, drift is exact), S2
  (one write boundary: every cloud write is one `send_once` under a ticket,
  no transport retry for writes; the incident recovery tool and the direct
  R2 upload deleted), S3 (review ids, per-row child review units,
  `child_sync_baselines`), S4a (one decision per linked photo: no
  automatic photo merge, a photo changed on both sides is one review of
  that photo; version-conditional photo writes under persisted operation
  records with lost-answer settlement; the S4 tables). Next: S4b
  (measurements, creates and tombstones on operation records, pending jobs
  and the widening hold, the observation-wide passes and the collective
  child gate removed). Each stage's deletion proof is in the design's §7
  stage record.
- Fake-cloud tests are not evidence of the database guarantees. The wire
  was checked against the real D1 SQL on the isolated DB-test stack
  (2026-12-16): reads carry `row_version`; `updated`, `replay` with the
  acknowledged image, `conflict`, `no_change`, an identity `clear` with a
  `set_point` (server-derived `species_guess`), settle `receipt`, settle
  `abandoned` then a late delivery answered by replay, `mutation_id_reused`,
  and a preserve-only key refused. No production access.
- Codex challenge (`gpt-6.2-astra`, 2026-12-16): 17 findings, each checked
  against the code. Fixed with regression tests: an unknown base sent stale
  values (now every difference is reviewed); a pull applied cloud values
  while an attempt was outstanding (`commit_sync_result` now refuses any
  non-acknowledging apply); a resend after an unlink or a newer edit during
  backoff (delivery stops; the next sync settles); a push resolving an
  unread (stale-editor) review; a country or assessment sent beside a cloud
  change of its point or taxon (conflict); an identity operation dropping a
  cloud concept without the explicit-clear proof, or a local Sporely tuple
  of the cloud's own concept (restated as `set_sporely`); server-default
  companions (cleared assessment, country after a move) not applied
  locally; an answer without its row read back (now an unknown outcome);
  an interrupted external-tuple phase 1 settled; phase 2 ignoring the
  budget pause; an older read lowering the acknowledged version; media
  retries starved by the version rule; settle `mutation_id_reused` looping.
  The test migration also found blank text sent over a cloud NULL and a
  name-only follow-up clearing the refusal record (fixed). Not changed:
  the name sent after a refused identity where the cloud has no concept
  (deliberate, as web D2 `55267b9`); the create marker of D0 §10, the
  POST's transport retry and the refusal record's release id (pre-existing,
  follow-up); pair-only edits and the lossless date (pre-existing, C1/C2);
  downgrade to a B2 build (owner: no compatibility).

**Compatibility:**
- the B1 scalar diff becomes `p_changes`;
- the B2 intent store and `commit_sync_result` are where D3 records attempts
  and applies receipts;
- C1's sets feed D1's trigger and allow-list. D1 starts from the D0 §1 sets
  and checks them against C1's export once C1 lands.

## 10. Verification and open decisions

**Regression suite.** `tests/test_cloud_sync_interleavings.py` holds 12
strict xfails and 2 passing bound tests (D5 moved to #113):
- safety tests for D1, D2 (three), D3, the plan read (E), D4 and D6;
- convergence tests for D1, D2, D3 and E.

A safety test accepts a refusal that keeps both edits (amendment 7). A
convergence test runs ordinary syncs until they are quiet and requires both
sides to hold both edits, with the row synced. Each xfail was run with
`--runxfail` and fails at its invariant assertion, not in setup.

The fake cloud has no identity, location or save RPC semantics. B4 adds the
races listed there, and D1 adds database tests on a real isolated
Supabase/PostgreSQL stack. Fake-cloud tests alone are not evidence of the
database guarantees (amendment 8).

**Reviews so far.**
- Codex (`gpt-6.2-sol`) reviewed the first version of this audit and the tests
  and confirmed D1 to D6. Its corrections are folded in.
- Codex challenge (`gpt-6.2-astra`) of A1: keep the deletion, no stuck-review
  loop. Its findings about older code became D7, D8 and S6.
- Codex challenge of A2: no echo loop or steady-state churn. Its findings
  became D9 and D10 (fixed in #115), S4 and S5.
- Codex plan review (`gpt-6.2-astra`) of this revision. Its findings were
  checked against both repositories and folded in:
  - apply the returned row's cloud-only values in the acknowledging
    transaction;
  - keep the visibility-narrowing exception;
  - the location-invalidation and taxon rate-guard interactions;
  - separate versioned, scalar and bundle sets, including the `region_id`
    clearing;
  - the definer RPC's authorization contract and the two `22023` cases;
  - a persisted attempt for lost responses;
  - guarded link installation;
  - the missing raw child writers and the dirty backfill;
  - the table-level grant, the 11 web update sites, the queue and installed
    app builds;
  - the parent/child boundary in the deletion list;
  - deletion as its own design;
  - B4 before B2;
  - the executor replacement moved to D3.

  It also corrected the web half of W1 and W2: the web already writes the name
  atomically.

**Regression additions (second round).**
- D8: strict xfail plus a bound test.
- Privacy narrowing under review: a concurrent edit to another field during
  the Case F narrowing; P1 as a strict xfail; the safety bound for a
  concurrent visibility change.
- The deletion inventory test.
- On the Milestone A integration branch, D4's interleaving test passes and
  keeps running as a regression test.

**Owner decisions.**
- Settled on 2026-12-14: identification in D, the deletion design, Docker,
  and local migrations.
- Still open:
  1. Fix P1 now (extend the narrowing exception to every review state, ahead
     of D), or leave it to D3.
  2. The D0 contract (mutation ids, the acknowledgement rules), after its
     Codex challenge.
  3. Production steps D4 and D5: separately, each with a backup and a
     coordinated deployment plan.
