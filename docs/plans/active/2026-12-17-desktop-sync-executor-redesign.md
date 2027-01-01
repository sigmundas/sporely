# Desktop sync executor redesign (2026-12-17)

**Done: R0–R5 are implemented and in production, and desktop 1.1.0 was
published on 2026-12-25 (§11.9). Desktop 1.1.1 followed on 2026-12-26 with
the first follow-up, and desktop 1.2.0 on 2026-12-27 with the rest.** S0–S3 and S4a were implemented, S4b
partly (stage record, §7); S4b's remainder (S4c), S5 and S6 are replaced. **Re-scoped 2026-12-20: the owner approved §11 (R0–R5, replacing
S4c–S6); see §11.7.** Branch `claude/desktop-sync-redesign`,
cut from `8609c75` (head of `claude/d4-rc-dependency-fixes`, the D3 desktop
release candidate). That branch and its regression tests are preserved
unchanged; this redesign starts from them.

**Why.** The owner stopped the review-and-patch cycle on the D3 desktop
release candidate on 2026-12-17. Twelve Codex rounds each found 10–17 P1s
(audit `2026-12-14-sync-integrity-audit.md`, D3 entries, "The review
generation" and earlier). The findings moved from whole write paths
(rounds 1–8) to timing windows (rounds 9–11) to photo scoping (round 12),
but never ran out. This document explains why, and replaces the guard-based
design with a small set of invariants, each enforced in one place.

**Binding owner decisions (2026-12-17).**
- Automatic photo merging is removed. A manual resolution writes only the
  explicitly selected photo and the explicitly selected fields.
- The review rule stands: no automatic path applies, sends or re-baselines a
  unit with an open review; only an acknowledged user resolution ends a
  review. Identical-copy auto-acknowledgement is accepted.
- The legacy identification clear (a no-baseline linked row: blank names
  read as unknown, the cloud identity adopted) stays unchanged.
- The dialog rows stay: the assessment with the taxon, the country with the
  point, and the other synced fields.
- Prefer deleting redundant paths over adding guards. No C2/C3 work.
- D4a (server and web) goes to production with v1.0.1 desktop compatibility;
  D5 waits.

Contents: §1 why the findings do not stop; §2 invariants; §3 architecture;
§4 deletions and merges; §5 tests; §6 D6 assessment; §7 stages and release
conditions; §8 Codex challenge rounds; §9 open owner decisions.

## 1. Why the current design keeps producing findings

### 1.1 The write paths

Every row below writes cloud state, local content, a baseline or review
state for an observation or one of its children. "Check" is where the review
rule is enforced today. Symbols are at `8609c75`.

| # | Path | Entry (file: symbol) | Writes | Check today | Invariant it can violate (§2) |
|---|---|---|---|---|---|
| W1 | Pull apply | `cloud_sync.py: pull_all` → `commit_sync_result(apply=_apply_remote_observation_fields)`; `_apply_remote_images_to_local`; `_import_remote_measurements_for_observation` | local fields, photos, measurements, baselines | `commit_sync_result` and `_apply_remote_observation_fields` (fields); `children_locked` in `image_pull.py:754`, `measurements.py:126` (children) | V3 (children checked on a separate connection before the write), V6 |
| W2 | Push (linked) | `_push_all_once` → `save_linked_observation` → `send_save` → `_dispatch` | `save_observation`, attempt record | `record_save_attempt`, `sends_reviewed_unit` before each delivery | V1, V3 |
| W3 | First delivery | `observation_save_push._dispatch` (first send after the attempt was recorded) | `save_observation` | re-check added in round 10 (`sends_reviewed_unit`) | V3 (check and send in different transactions) |
| W4 | Frozen INSERT | `observation_create.post_observation_once`, `freeze_create_marker`; `cloud_sync._install_create_link` | POST observations, marker, link | marker ended if a review opened (round 10) | V7, V3 |
| W5 | Receipt recovery and replay | `observation_save_push.resolve_outstanding`, `settle`, `_acknowledge_without_image`, `acknowledge` | baselines, local apply, review end | `resolution_scope(shown=attempt_shown_reviews(...))` | V4 (review identity is a name plus a read bit; a re-recorded review looks "shown") |
| W6 | Gate automatic pass | `finalize_sync_candidates` → `_build_plan_from_automatic_decisions` → `resolve_conflict_plan(automatic_plan=True)` | everything the plan executor writes | `outside_resolution_scope`, `_unread_review_open`, `_review_units_of` | V1, V5 (the automatic pass is the manual executor with a flag) |
| W7 | Identical-copy acknowledgement | `_copies_identical`, `_unlinked_copies_identical`, `_acknowledge_identical_copies` | review end, baseline | its own field list and tolerances | V6 (a fifth comparator; round 12 items 6, 7, 15, 16) |
| W8 | Plan executor, field step | `_resolve_conflict_plan_linked` → `save_resolution`, `narrow_resolution_visibility` | `save_observation`, local apply | `resolution_scope(known_units=...)`, `fresh_review_units` | V4 |
| W9 | Plan executor, photo metadata | same → `_apply_remote_images_to_local` (cloud choice), `_push_images_for_observation` (local choice) under `local_metadata_chosen` | whole photo rows, both directions | `children_locked` before each child write | V4, V5 (round 12 items 1, 2, 12, 13) |
| W10 | Plan executor, anchor pass | `_push_images_for_observation` → `_ensure_metadata_anchors_for_public_spore_observation` (`anchors.py:786`) | cloud rows for every eligible microscope photo | none specific | V5 (round 12 item 3) |
| W11 | Plan executor, metadata-only pass | `_push_images_for_observation` → `_reconcile_metadata_only_linked_images` (`image_push.py:675`) over every linked photo | PATCH of every linked photo | `include_image_ids` only limits WebP preparation | V5 (round 12 item 2) |
| W12 | Plan executor, order and presentation | `_restore_local_presentation`, `_assign_downloaded_image_order` | local photo order, rotation | none | V2, V5 (round 12 item 5) |
| W13 | Plan executor, statistics and mosaic | Step 8 (`_format_recomputed_spore_statistics`), Step 9b (`_push_spore_mosaic_for_observation`) | local statistics, cloud mosaic | `_statistics_reviewed_now`, executor re-check | V5 (round 12 item 14) |
| W14 | Partial-plan retry | `PartialConflictPlanError`, `_verify_completed_ops_and_rebase`, `_reconcile_verification_pending_op` (`conflict_plan.py`) | baseline rebasing | its own fingerprints | V6, V2 |
| W15 | Child repairs | `measurement_reconcile.py:223`, `spore_summary_sync`, publish-exclusion repair | measurements, summaries | `child_writes_held_for_privacy` | V3, V8 |
| W16 | Tombstones | `_push_pending_image_tombstones` (global queue; also called from inside `_push_images_for_observation` in a resolution, wrapped in `outside_resolution_scope`) | cloud DELETE / soft delete, local rows | parent lookup, `children_locked` | V5 (a global queue drained by a per-observation step) |
| W17 | EXIF, mosaic, media backfills | `_backfill_missing_exif_on_cloud_images` (`exif.py`), `spore_mosaic.py:1116`, `materialize_cloud_media_for_observation` | cloud photo rows, local media | `child_writes_reviewed`, `children_locked` | V3 |
| W18 | Adoption link | `_link_sync_key_adoption_conflict`, `_install_adoption_link`, `_link_reviewed_child_key_pairs` | local link, baseline, review | `resolution_scope` | V4 |
| W19 | Privacy narrowing | `save_visibility_narrowing` (push), `_narrow_visibility_under_review`, `narrow_resolution_visibility` (resolution) | `save_observation` of `visibility` | narrowing records in review reasons | V8 (two implementations) |
| W20 | Parent cover keys | `SporelyCloudClient._set_observation_media_keys`, `_restore_missing_observation_media_keys` (from photo uploads) | `observations.image_key/thumb_key` | none (server-owned, not versioned) | V1 |
| W21 | Writes outside the sync modules | `spore_summary_sync.py:500–525` (`client._patch/_post/_delete`), `cloud_media_recovery.py` (one-off incident tool: metadata, uploads, its own SQLite links), `calibrations.py:112` (local `executemany` on image links), `database/models.py:1073` (publish-exclusion repair SQL), `ui/observations_tab.py:13122` (`delete_cloud_observation`), the remote-deletion dialog (`observations_tab.py:4081`) | cloud and local | ad hoc | V1, V2 |
| W22 | Dialog side effects | `ui/cloud_conflict_dialog.py: _confirm_publish_for_plan` records a location-precision confirmation in settings before the resolution runs | local settings | none | V4 |
| W23 | Transport retries | `_request_with_transient_retry` resends PATCH and DELETE (`_patch`, `_patch_with_precondition`) below the caller | cloud | send-once only for `save_observation` and the INSERT | V1 (an unknown outcome the caller never sees) |

### 1.2 Root causes

Each round's findings are new instances of the same nine design properties.

1. **Ambient authority.** The right to decide a reviewed unit is a context
   variable (`sync_commit.resolution_scope`, `local_metadata_chosen` in
   `image_push.py:545`) that every nested call inherits. A shared helper
   called inside a resolution acts with the resolution's authority unless it
   opts out (`outside_resolution_scope`). Default-allow: each new nested call
   is a new finding (rounds 10 item 9, 11 item 1, 12 items 1 and 11).
2. **Observation-wide passes reused as resolution steps.** A resolution of
   one photo calls `_push_images_for_observation`, which first runs the
   anchor pass, the global tombstone queue and the metadata-only pass over
   every linked photo; `include_image_ids` only limits WebP preparation
   (W10, W11, W16). Statistics, mosaic and presentation restore are
   observation-wide too (W12, W13).
3. **Coarse child units.** Child reviews are `images` and `measurements`, one
   unit each for all photos (`observation_sync_state.CHILD_REVIEW_UNITS`),
   and photo baselines are a list inside the observation snapshot
   (`_baseline_images_by_cloud_id`, `protected_baseline` keeps or replaces the
   whole list). A per-photo selection cannot be expressed in the review store
   or the baseline, so "only the selected photo" cannot be checked.
4. **Decisions by name, not by value.** A plan names a unit and a side. What
   the user saw is reconstructed from read bits and timestamps
   (`fresh_review_units`, `_is_fresh`, `attempt_shown_reviews`' `recorded_at`
   fallback). Anything that re-records a review between the comparison and
   Apply looks "shown" (round 12 items 9, 10).
5. **Five comparators.** The push classifier (`classify_units`), the dialog
   (`get_conflict_detail`, `_review_image_values_match`), the identical-copy
   check (`_copies_identical`), the plan fingerprints
   (`_conflict_plan_*_fingerprint`) and the photo three-way
   (`_IMAGE_THREE_WAY_FIELDS`, `_no_baseline_image_values_equivalent`) each
   decide "differs" with their own field lists and tolerances. Each
   disagreement is a stuck review or a silent settle (round 12 items 6, 7,
   15, 16).
6. **Opt-in guards, check-then-act.** The review rule is enforced by about
   fifteen call sites. `children_locked` opens its own connection and the
   write follows later, so a review opened in between is missed (round 12
   item 13). Every new path or reordering needs a new guard.
7. **One executor, two authorities.** The gate's automatic pass runs the
   manual executor with `automatic_plan=True` (W6). Every executor step must
   then behave correctly under both authorities.
8. **Local writes before the cloud decides.** The plan applies cloud photo
   values locally before the final save; a refused save then finds the local
   value already lost (round 12 item 13). The partial-plan retry machinery
   (W14, about 900 lines) exists to recover from this ordering.
9. **Photo writes without a precondition.** A photo PATCH is read, three-way
   compared, then sent unconditionally (`push_image_metadata`,
   `keep_remote_fields`). The window between read and write is unprotected,
   and `_remote_only_image_edits` / `_adopt_remote_image_edits_before_baseline`
   merge a photo changed on both sides automatically.

The fixes so far added a guard at each site a finding named. Causes 1–7 make
the number of sites grow with every fix, which is why the cycle does not
converge.

## 2. Invariants

Terms.
- A **unit key** is `(observation_id, unit)`. `unit` is a D0 observation
  unit (C1 registry `UNIT_COLUMNS` plus the scalar fields), `*` (the whole
  row), `photo:<cloud id>` or `measurement:<cloud id>` for a child row that
  has a cloud row, and `photo:local:<local id>` / `measurement:local:<local
  id>` for one that does not. Pairing (the local `cloud_id` link, then
  `sync_key`) is unchanged; the key never relies on `sync_key`, which legacy
  cloud rows may lack. The collective `images` and `measurements` units stay
  valid as locks on every child row of their kind (existing reviews keep
  them; new reviews are per row). When a link is installed, the committer
  re-keys `photo:local:<id>` to `photo:<cloud id>` in the same transaction,
  keeping the review's id.
- A **review** has a non-reusable id (a database-wide counter, never reset);
  re-recording a review with a new reason, a flipped read bit or new values
  gives it a new id. A review covering several rows (`*`, a collective child
  unit) is never partly ended: a resolution's commit **refines** it into one
  review per remaining difference, from a coherent read (below), or leaves
  it as it is.
- A **coherent read** of an observation and its children is one database
  snapshot: the read-only RPC `get_observation_child_inventory(observation
  id)` (S0, in the D6 version-half migration) returns the whole parent row
  and every photo row (tombstones included) and every measurement of those
  photos, with their `row_version`s, from one SQL statement; it returns NULL,
  never an empty inventory, when the parent is missing or not the caller's,
  and `complete: false` with no child rows when any child belongs to another
  user (legacy rows; RLS would otherwise hide them). A decision that needs a
  coherent read takes the parent's values from the same answer, never from a
  separate read of the row.
  Several PostgREST GETs are several snapshots, so a paged or batched read is
  never coherent, whatever brackets it (S0 round 1, §8: the parent
  `updated_at` bracket was rejected because the child-touch triggers write
  transaction-start `now()`, which two transactions can share, are not
  `ENABLE ALWAYS`, and the dialog's photo reader is not even paginated).
  `Converge`, refinement and every job that needs a complete input set
  require a coherent read; under A' (no server change) they are held.
- An **authority** says why a write may happen: `Automatic` (ordinary sync
  and its jobs), `Narrowing` (a recorded user edit that narrows disclosure),
  `Resolution` (a user's dialog or preset decisions, §3.2), `Converge`
  (identical copies, proven by a coherent read), `DeleteIntent` (an
  account-bound tombstone of a deleted observation; it is exempt from the
  review lock only because its local row is gone, so a photo tombstone of a
  live observation is `Automatic` and waits for its reviews, as today). An
  outstanding operation keeps the authority it was authorized under when it
  is settled after a restart.
- An **operation record** is persisted in the authorization transaction for
  every cloud write: the observation attempt (D3, unchanged) and, per child
  row, at most one child operation (expected version, sent fields, the
  pre-write values, authority, token id). It is consumed only by the commit
  that acknowledges or abandons it. Every writer of that row, including the
  legacy resolver until it is replaced, refuses to start while one is
  outstanding.
- An **uncertain outcome** is an unknown answer that the evidence cannot
  settle: a child INSERT whose `sync_key` lookup finds nothing (it may have
  landed and been deleted), or an unversioned write (option A') whose row
  shows the old value. It is never resent automatically; the row is held
  and reported, as `create uncertain` is for observations.
- A **pending job** is a persisted record `(observation, job kind, input
  digest)` for automatic work that is owed but not done: a mosaic or
  summary whose inputs changed, a repair, a statistics refresh. The
  committer writes it in the same transaction as the change that makes the
  work owed (an acknowledged child write, a resolution's commit, a job
  skipped because an input is locked), and deletes it only in the commit
  that acknowledges the job's output for the current input digest; when the
  inputs became empty, that output is an acknowledged removal of the old
  one, and a mosaic output is acknowledged only when every older mosaic of
  the observation that shows a removed input is retired from delivery. A
  pending job survives restarts, unlinking and failed runs, and is bound to
  its target (account, cloud observation id, link generation): work on
  another target never discharges it. Job state starts **owed**: the S3
  migration, the first discovery of a linked observation and every relink
  record the disclosure-relevant jobs as pending unless an acknowledged
  output for the current inputs is recorded, so a widening can never pass
  because no record exists yet. Owner decision 2026-12-18.

| # | Invariant | Enforced at (one place) | Mechanical check |
|---|---|---|---|
| V1 | **One cloud writer.** Every mutating request for an observation or its children (REST POST, PATCH, DELETE, the `save_observation` and `settle_save_attempt` RPCs, storage or Worker uploads) goes through one `send_once(ticket)` at the HTTP layer. A `WriteTicket` is minted only by `sync_writer` and binds the account, method, target and predicate, payload digest (for an upload, the digest of the staged bytes as well as the object key), operation record and delivery number; `send_once` refuses a request that differs from its ticket. No redirects; no transport retry; the only automatic resend is after a 401 that the contract treats as definite non-execution. Account-level tables with their own contracts (profiles, calibrations, reference library, sharing) mint their own tickets and are listed by name. | `send_once` (replacing `_request_with_transient_retry` for writes and the direct session calls in `observation_create.post_observation_once` and `observation_save.py`) | runtime tests: a missing ticket and a wrong-but-valid ticket (other row, other payload) both raise; the allow-list is a reviewed constant |
| V2 | **One local committer.** Every sync-driven local write (applied cloud values, baselines, reviews, attempts, markers, links, accepted asymmetry, location-precision confirmations, statistics written by a resolution) happens inside `commit_sync_result`, in one SQLite `IMMEDIATE` transaction that rechecks the row's guard (edit sequence, link generation, baseline revision) and the ids of the reviews on the units it touches. Recording a review takes the same write lock. A local file replacement (materialized bytes, EXIF rewrite) never overwrites a working file in place: the old file's generation (size, modification time and digest) is captured before staging, the new bytes go to a new path, the commit records the pending install with that generation, and a second commit points the row at the new path only if the old file still has it. The old file is never deleted automatically: after a successful switch it stays as a recoverable file (a late edit by an external editor after the last check is kept there), and a moved generation keeps both files and is reported. At startup a pending install is finished under the same check, otherwise dropped with both files kept. | `sync_commit.commit_sync_result` | AST test over `utils/cloud_sync*`, `spore_summary_sync.py`, `calibrations.py`, the publish-exclusion repair and `ui/cloud_conflict_dialog.py`: no model mutator, raw `UPDATE`/`INSERT`/`DELETE` on sync tables, or settings write for sync state outside `sync_commit.py` |
| V3 | **Review lock.** An `Automatic` operation never sends, applies or baselines a unit with an open review, and an automatic job never runs when any of its input or output units has one. `*` locks every unit of the row; a collective child unit locks every child of its kind. An operation authorized before a review opened may complete (its identical resends included), but its acknowledgement neither baselines the later-reviewed unit nor ends that review. | `review_lock(cursor, unit_keys, authority)`, called by the writer in the authorization transaction and by the committer in the commit transaction | property test of `review_lock` over random unit sets, review sets and authorities |
| V4 | **A resolution writes exactly its selection, pinned twice.** Before sending, each decision group (identity with assessment, point with geography, one child row, a statistics recompute with every contributing measurement, each other unit) is authorized only if the current local and cloud values and the review ids equal what the token recorded as shown; a stale member stales its whole group, and nothing of a stale group is written. A child row is pinned by the `row_version` shown, which is also the version its write expects, so an unseen change to another field of the photo fails the write. A cloud-side choice needs no write: it takes effect at the resolution's successful read, which must show the version the token shown; the commit applies that read and baselines it at that version, and any later cloud change is classified by the next sync. After the answer, the commit accepts only the operation's own expected effect (the sent values in the acknowledged row) and ends only the reviews whose ids the token holds. The write set is the decisions' fields plus the dependent outcomes the token pinned; side effects (precision confirmation, keep-only asymmetry, a statistics recompute) are in the token and committed with the acknowledgement. | `review_lock` (authorization) and the committer (acknowledgement) | the planner is pure: test that a resolution plan's write set equals its decisions plus their pinned dependents, for every preset and dialog choice |
| V5 | **Rows, not passes.** Children are reconciled one row at a time (`reconcile_child`). Observation-wide jobs (anchors and anchor retirement, EXIF, mosaic, statistics, spore summaries, cover keys, materializer, repairs) take no authority argument: they are `Automatic`, declare their input and output units, need a coherent read of their inputs, and are called only by `executor.run_sync`. Owed work is a pending job (§2) written by the committer, never inferred again from a counter; a resolution that leaves job work behind therefore leaves its pending jobs, and the next sync is not pruned while any exists. A job's output acknowledgement names the input digest it was computed from; it ends the pending job only if that digest is still the current one. | `executor.py` (callers), the committer (records) | AST test: jobs are called only from `run_sync`; type: no job accepts a `Resolution`; test: a pending job survives a restart and a failed run |
| V6 | **One comparator; acknowledged baselines.** `compare.same(unit, field, a, b)` decides equality for the classifier, the dialog, drift and staleness checks and `Converge`. A baseline is only (a) the fields an acknowledged write sent, taken from its returned row, (b) a returned observation row as D3 acknowledges it today, or (c) a classified read of a unit with no open review. | `compare.py`, the committer | AST test: no other module defines sync field equality; table test of every registry field |
| V7 | **Create once.** An observation INSERT is frozen in its marker before it is sent, sent once, and settled by a `sync_key` lookup judged against the marker (D0 §10, unchanged). | `sync_writer.create` | existing create-marker tests; V1 ticket |
| V8 | **Privacy first, widening last.** A `Narrowing` (local audience, Public GPS or spore-data visibility strictly narrower than the cloud's, from a per-field recorded user edit or a decision choosing it) is sent alone before any other write of that observation, in every review state. It applies no cloud value, ends no review and leaves review ids unchanged. Until it is acknowledged the writer refuses every other content operation of the observation, children included; settling an outstanding attempt (which sends no new content) is allowed. A conflict, refusal or quota answer stops the intent; a later user decision for the cloud's value of that same field supersedes it, in a commit made before any media operation of that resolution (other fields' intents stay). A save that widens is sent only when every pending removal and disclosure-relevant child operation of the observation (photo tombstones, keep-local exclusions) is acknowledged **and the observation has no disclosure-relevant pending job** (a mosaic, a spore summary or a repair; §2 "pending job"); otherwise the widening is held, the rest of the save goes, and the row stays pending until a later sync completes the job and then sends the widening. A widening is any save after which the observation's effective disclosure to others is strictly wider than at the cloud's acknowledged value: a wider audience, Public GPS or spore-data visibility, **or publishing a draft** (`is_draft` true to false, which makes an already public audience effective). The guarantee is relative to this desktop's last coherent read and its own recorded work: a child change by another client between this desktop's mosaic acknowledgement and its widening is not seen (as another client's widening is not), until server-side conditioning on the input generation (D6's enforcement half). V8 orders this desktop's writes; it cannot stop another client widening in between (§6). | the writer: `sync_writer.authorize` reads the pending-job and child-operation records in the authorization transaction; no other module checks them | test: any operation of an observation with an unacknowledged narrowing raises before I/O; a widening with a pending mosaic job is held (the rest of the save goes) and is sent by the sync that acknowledges the mosaic; a job skipped for a lock keeps its record; an emptied input set needs an acknowledged removal; order tests of the existing narrowing suites |

Left to the planner as pure rules, unchanged: the D0 unit rules, the
dependent rules, the identity proof and explicit-clear rule, the legacy
identification clear, `sync_key` identity, and the location-precision guard.

## 3. Architecture

### 3.1 Components

| Component | Role | Replaces |
|---|---|---|
| `compare.py` | `project(row, context)` then `same()`; `diff(unit, local, base, cloud, context) -> UnitDiff(local_changed, cloud_changed, fields)` for observation units and child rows. The context carries what changes the right answer today: row kind, metadata-only anchor or byte-backed, storage intent, baseline present (a local `captured_at` against a cloud NULL is a fill for a no-baseline anchor and a difference for a byte-backed photo, `image_payloads.py:172`) | the comparators of §1.2 item 5 |
| `planner.py` (pure) | `plan_sync(snapshot) -> Plan`, `plan_resolution(snapshot, token) -> Plan`. A `Plan` is a list of operations `(kind, unit keys, fields, values, expected effect, authority)` with `kind ∈ {narrow, save, child_patch, child_create, upload, download, apply, converge, review, hold, delete, job}` | `classify_units`, `hold_dependencies_of_local_dependents`, `_apply_dependent_rules`, `resolution_classification`, `_build_plan_operations`, `_build_plan_from_automatic_decisions` |
| `sync_writer.py` | the only ticket mint (V1); `review_lock` (V3, V4); narrowing order (V8); authorization transaction, then send-once; resend decisions | the guards at W2–W4, W8–W11, W15–W17, W20, W23 |
| `sync_commit.py` | the only local committer (V2); per-unit and per-child baselines; review ends by id | `resolution_scope`, `outside_resolution_scope`, `fresh_review_units`, `_note_own_reviews`, `children_locked` |
| `executor.py` | `run_sync(obs)` and `run_resolution(token)`: read, plan, write, commit; jobs only in `run_sync` | `_push_all_once`' per-observation body, `_resolve_conflict_plan_linked`, `_resolve_conflict_preset`, `finalize_sync_candidates`' automatic branch |
| `jobs.py` | the automatic jobs with declared inputs and outputs | the observation-wide preambles of `_push_images_for_observation`, the repair passes |

The byte pipeline is not redesigned: WebP preparation, the per-image
storage intent, stable upload keys, anchor promotion's reservation and
rollback, upload completeness and original recovery keep their phases. What
changes is who calls them (one photo at a time) and that the metadata row
write that attaches bytes is a writer operation like any other. One
behaviour changes: after a definite upload failure the photo row the push
created is no longer hard-deleted (a measurement another client attached
meanwhile would go with it through the foreign-key cascade); it stays, held
by its operation record, and the next sync resumes the upload.

**Local state** (covered by the owner's approval of local migrations, audit
§0 second round):
- `child_sync_baselines(kind, cloud_id, observation_id, snapshot, row_version, stored_at)`:
  one baseline per linked photo and measurement, written only by the
  committer; the `images` and `measurements` lists leave the observation
  snapshot. Cleared with the binding (`forget_cloud_binding`), stripped by
  portable export, never imported.
- `observation_sync_reviews` gains a non-reusable `review_id` and accepts
  the child unit keys above. Existing rows keep their units; nothing is
  converted offline.

### 3.2 The Resolution token

```
Resolution(observation_id, link_generation, binding, decisions, side_effects)
Decision(group, unit_keys, fields, side ∈ {local, cloud, upload, download,
         delete, keep_local_only, keep_cloud_only, recompute},
         review_ids, shown_local, shown_cloud, pinned_dependents)
```

The token is persisted when the user presses Apply (before any write), in
its own record that the observation attempt and every child operation
reference; the commit that ends its last decision deletes it. The dialog
builds it from the rows the user decided; its photo rows keep
their one side selector per photo, so the selected fields of a photo are
the differences the dialog showed for it. The presets (Keep local, Keep
cloud, Merge) build it from the rows shown with a side filled in. It replaces
`shown_reviews`, `explicit_resolution` and the plan dict, so a later settle
judges with the same token. It is passed as a value; there is no ambient scope.

A `*` review (the adoption review) or a collective child review is
refined, never partly ended, and only in the resolution's final commit:
per-row commits before it record which rows of the review were decided
without re-issuing its id (so the token's other choices stay valid); the
final commit replaces the review with one review per remaining difference
from a coherent read, or keeps it if the read was not coherent.

### 3.3 Data flows

**(a) Ordinary sync, per observation** (`executor.run_sync`):
1. Read the cloud row and the child rows (the D3 candidate rules and the
   child-change cursor are unchanged). A step that needs a complete input
   set (`Converge`, a job) uses a coherent read (§2).
2. Settle an outstanding attempt (`resolve_outstanding`, unchanged
   contract); its commit uses the token stored with it, or `Automatic`.
   Then read again if it moved the row.
3. `plan_sync`: a one-sided unit change becomes `save` or `apply`; a unit
   changed on both sides becomes `review`; a child row with changes on both
   sides, in any fields, becomes one `review` of that row (no automatic
   photo merge). Locked units are `hold`, and so is the partner of a
   dependency pair whose other member is locked. (Today this takes two
   passes: `save_linked_observation` sends nothing when a reviewed unit has
   a pending decision, and the gate's automatic plan sends the rest.)
4. `narrow` first (V8).
5. Child operations, one row at a time, each with its operation record and
   committed alone: version-conditional PATCH or create (§6), byte upload
   and attach, download (a new photo gets its noncolliding position in the
   row insert, as `_assign_downloaded_image_order` does today), apply, and
   the photo's queued tombstone (a child operation of its row, `Automatic`
   and so held by the photo's reviews, no longer a global queue).
6. One `save_observation` for the `save` units (unchanged D3 wire, attempt
   and unit-by-unit acknowledgement). A widening in it is held while any
   child operation of step 5 is outstanding, locked or failed, or any
   disclosure-relevant pending job exists (V8); the rest of the save goes.
7. Jobs, each from a coherent read and each skipped while any of its inputs
   or outputs is locked; a skipped or failed job keeps its pending record.
   The sync that acknowledges the last disclosure-relevant pending job
   sends a held widening in its own `save_observation` (step 6 again, as a
   second save of that sync).
8. Download from Cloud keeps today's scope (new observations, bytes,
   calibrations, reference data) and runs only reads and `apply`; an
   outstanding attempt stays untouched until a sync settles it. The
   pull-only client guard stays as a second line.

**(b) Create** (D0 §10, unchanged): `plan_sync` on an unlinked row gives a
`create`; `sync_writer.create` freezes the marker, sends the INSERT once,
and the committer installs the link and hands phase 2 over as the attempt in
one transaction. The adoption review and `create uncertain` are unchanged.
Round 10's "re-check just before the send" becomes the writer's
`review_lock` in the transaction that marks the marker `sending`.

**(c) Manual resolution** (`executor.run_resolution(token)`):
1. Read the cloud row and the decided child rows; for a `*` or collective
   review, or a statistics recompute, a coherent read of the children.
2. `plan_resolution`: authorization pin per group (V4). Stale groups are
   left in review; the dialog reports them.
3. `narrow` first when the local side narrows, whether or not a decision
   chose it: a recorded narrowing edit is its own authority (V8), unless a
   decision of this token for the cloud's value of that same field passed
   step 2's authorization, which supersedes and ends that field's intent in
   a commit before any media operation (a stale choice for that field, still
   in the token, leaves the intent and its hold in place). If the narrowing
   does not land, nothing else is written.
4. Each decided child row: a cloud side applies the shown fields locally
   when step 1's read still shows the version the token shown (no cloud
   write; the read is the point the choice takes effect); a local side is one PATCH of the shown fields expecting the
   shown version; upload, download, delete and keep-only act on that row
   only. Each is committed alone and ends that row's own review; a row that
   was decided under a collective or `*` review is recorded as decided
   under the review's unchanged id (no refinement here). Under A', a
   measurement has no version: a cloud side applies only if step 1's read
   still shows the token's shown values, otherwise that group is stale.
5. A chosen statistics recompute (`side=recompute`) is computed here,
   after the child operations and before the save: from one coherent read,
   whose measurement membership (ids and versions) must equal the token's
   shown membership adjusted only by this token's acknowledged child
   operations, otherwise the recompute group is stale. Then one
   `save_observation` with the local-side observation decisions and the
   recomputed statistics; cloud-side decisions are applied from the
   acknowledged row in the acknowledging commit (current D3 rule). A widening goes here, held as in
   (a) step 6 while a decided child group of this token is stale or
   failed.
6. The final commit refines each collective or `*` review it touched,
   from one coherent read made after the child operations, into one review
   per remaining difference, or keeps it if the read fails (§3.2).
7. No job runs. The mosaic, summaries and repairs are left as pending
   jobs for the next sync (§9 item 2, accepted 2026-12-18; contract
   change).

Nothing is written locally before the cloud write it depends on is
acknowledged, so a failure leaves some groups committed and the rest in
review, and the dialog shows what is left. The partial-plan retry machinery
has no work to do.

**(d) Privacy narrowing.** The planner emits `narrow` whenever the local
audience, Public GPS or spore-data visibility is strictly narrower than the
cloud's and a per-field recorded user edit or a decision chose it, in every
review state (P1). Under a review of the visibility unit the narrowing
lands but leaves the review and its baseline; the commit records the landed
value as the field's acknowledged cloud value (a per-field record beside the
intent), so a later widening reads as a new cloud change. Location precision keeps its guard; its confirmation
moves into the token (W22).

**Deletion** keeps its current design until the D0 §9 deletion design:
the account-bound tombstone is a `DeleteIntent` authority that outlives the
local row; the writer checks binding and cloud id, not local review state,
and the existing rule that voids an intent whose local delete never
completed stays (`observation_delete.py:124`). The remote-deletion prompt
pins `(local id, cloud id, link generation, edit sequence, review ids)` when
it is built, and the committer refuses any change.

## 4. Deletions and merges

Line counts are function bodies at `8609c75`; replacements are estimates.

| Delete or merge | Symbols | Lines now | Replaced by (est.) |
|---|---|---|---|
| Plan executor | `_resolve_conflict_plan_linked`, `_resolve_conflict_plan`, `_resolve_conflict_preset`, `resolve_conflict` | 1,173 | `executor.run_resolution` and preset builders: ~300 |
| Partial-plan retry | `PartialConflictPlanError` (plan part), `_verify_completed_ops_and_rebase`, `_reconcile_verification_pending_op`, `_validate_prior_op_expected_after`, `_require_full_material_expected`, `_stable_op_key`, `_op_already_completed`, `_plan_dispatch_keys`, `_plan_item_matches_completed_op`, the material expected/intended helpers | ~900 | none (byte phases keep their own recovery) |
| Plan fingerprints and drift | `_conflict_plan_*_fingerprint`, `build_conflict_plan_baseline`, `_verify_plan_baseline`, `_validate_plan_baseline_shape`, `_as_reviewed_local_rows` | ~330 | the authorization pin: ~80 |
| Gate automatic pass | `_build_plan_from_automatic_decisions`, the automatic branch of `finalize_sync_candidates` | ~150 | none |
| Identical-copy checks | `_copies_identical`, `_unlinked_copies_identical`, `_acknowledge_identical_copies` | ~120 | `Converge` over `compare.diff`: ~60 |
| Ambient scope | `resolution_scope`, `outside_resolution_scope`, `_Scope`, `_shown_for`, `shown_reviews`, `fresh_review_units`, `automatic_review_units`, `_note_own_reviews`, `attempt_shown_reviews`, `_attempt_fresh_units`, `children_locked`, `child_review_holds`, `local_metadata_chosen` | ~260 | `review_lock`: ~80 |
| Photo merge and protection | `_remote_only_image_edits`, `_adopt_remote_image_edits_before_baseline`, `_image_patch_three_way`, `_image_fields_to_keep_at_cloud`, `keep_remote_fields`, `_reconcile_metadata_only_linked_images` | ~350 | `reconcile_child`: ~200 |
| Observation-wide preamble | the anchor, tombstone and metadata passes inside `_push_images_for_observation` | ~150 of 831 | `jobs.py`: ~150 |
| Presentation restore | `_restore_local_presentation`; `_assign_downloaded_image_order` moves into the downloaded row's insert | 128 | ~30: a cloud apply writes only the shown fields, so existing order and rotation are never overwritten; a new photo still gets a noncolliding position |
| Resolution duplicates in the save path | `resolution_classification`, `_resolution_state`, `narrow_resolution_visibility` (merged into one narrowing), `_narrow_resolution_first`, `_narrow_visibility_under_review`, `_reviews_recorded_since`, `_open_review_units` | ~400 | ~100 |
| Scattered guards | the `children_locked` and `child_writes_held_for_privacy` call sites, `_statistics_reviewed_now`, the gate's `_unread_review_open`/`_adoption_review_open` checks | ~150 | the writer |
| Dialog comparisons | the comparison half of `get_conflict_detail` | ~300 of 1,003 | `compare.py`: ~250 |
| Dependent rules | `hold_dependencies_of_local_dependents`, `_apply_dependent_rules`, `dependency_replaces_dependent`, `_replacing_fields` | ~200 | moved into the planner: ~150 |
| Incident tool | `utils/cloud_media_recovery.py` (one-off, observation 704) | ~400 | none, if the owner agrees (§9) |

**Totals (estimate):** about 4,900 lines removed and 1,600 added (planner
~450, writer and ticket ~350, comparator ~250, executor ~300, jobs ~150,
local schema ~100). Net about −3,300 lines in `utils/`. `_push_all_once`
(1,337) and `pull_all` (872) keep their read, cursor and loop logic; the
per-observation bodies move to the executor.

**Kept:** the D3 wire (`observation_save.py`), attempts and acknowledgement
(`acknowledge`, `settle`, `handle_answer`), the create marker, `sync_key`
identity and adoption, the child-change cursor, the identity proof and
explicit-clear rule, the legacy identification clear, the byte pipeline,
accepted asymmetry (`baseline.py`), `cloud_image_bytes_desired`, the
pull-only guard, the deletion inventory test.

## 5. Regression tests

The tests on `claude/d4-rc-dependency-fixes` stay there. On this branch an
outcome test (through `push_all`, `pull_all`, `sync_all`, `resolve_conflict*`
or the dialog detail) stays green through every stage. A test is rewritten
only where it pins an internal the redesign deletes.

| Suite | Tests | Disposition |
|---|---|---|
| `test_cloud_sync_interleavings.py` | 16 | acceptance, unchanged |
| `test_observation_save_wire.py`, `test_observation_save_scheduler.py` | 26 | acceptance, unchanged |
| `test_cloud_sync_create_marker.py` | 77 | acceptance; the adoption-resolution tests pass a token instead of entering `resolution_scope` |
| `test_cloud_sync_resolution_narrowing_order.py`, `test_cloud_sync_privacy_narrowing_under_review.py` | 26 | acceptance (V8); order assertions change only where §3.3(c) puts children before the save, which is today's order; the 2 tests using `prior_result` drop the retry step |
| `test_d3_review_rule.py` | 77 | acceptance for every outcome test; `r10_9`, `r11_1`, `r12_1` pin jobs running inside a resolution and become "a resolution runs no job" |
| `test_d3_conflict_executor.py` | 69 | acceptance; the automatic-plan tests are rewritten against ordinary sync, which takes over the one-sided work |
| `test_cloud_conflict_plan_execution.py` | 104 | about 30 pin the partial-plan retry (`PartialConflictPlanError`, `prior_result`, `verification_pending`) and become obsolete with it; byte-recovery outcomes among them (for example the recovery regression near line 2283) are kept as outcome tests of the byte pipeline; the rest take a token |
| `test_cloud_push_preserves_remote_metadata.py` | 34 | rewritten where a photo changed on both sides in different fields is now a review, not a merge (owner decision); "a one-sided cloud edit is never overwritten" stays |
| `test_cloud_conflict_dialog*.py` | — | acceptance; rows unchanged |

New tests: the V1 ticket test, the V2 and V5 AST tests, the V6 table test, a
property test of `review_lock`, a two-photo resolution for each side (round
12 items 1–3, 12), value-pinned groups (round 12 items 9, 10, 13; round 1
of §8 items 6, 11), a stale-review-id test (§8 round 1 item 10), and the
child CAS cases of §6.

## 6. D6 assessment: server-side concurrency for images

**What D6 is.** Audit §9 D: "the same pattern for `observation_images`, then
`spore_measurements`; then the child-level deletions", after D5. No D6
design exists in sporely-web; its contract mentions D6 only as "until D6".
Today `authenticated` holds table `INSERT, UPDATE, DELETE` on
`observation_images` (`20260803120000:174`); `updated_at` is
trigger-bumped on every update, the media triggers rewrite `NEW`
(`20260804120000`); web and Android write images directly at about 20 sites
(`images.js`, `find_detail.js`, `sync-queue.js`, `publish-notice.js`).

**What the desktop needs per child row.** A write that lands only if the
row is still the one the decision was made on (all its synced fields, its
parent and its live status, not only the written fields: otherwise a
concurrent edit of another field is merged, which the owner removed), and
an answer to a lost response that tells "not landed" apart from "landed and
reverted" (otherwise a resend overwrites a deliberate revert). It does not
need multi-row atomicity.

| Option | Server, web, Android cost | Guarantee | Desktop paths it removes | v1.0.1 and released web |
|---|---|---|---|---|
| 0. Today: unconditional PATCH (transport-retried) | none | none | — | — |
| A. Value-conditional PATCH on the written fields (desktop only) | none | written fields only; a concurrent edit of another field is merged; a revert cannot be told from "not landed"; predicate encoding fails for rounded `float8`, tolerance-compared geometry and normalized sample fields (`image_payloads.py:127`, `reconciliation/measurements.py:120`) | the photo three-way protection | unaffected |
| A'. `updated_at=eq.<read>` plus `deleted_at=is.null` and the parent (desktop only) | none | photos: whole row, except a `now()` collision; media-worker key writes give false conflicts (safe: reread); an unknown answer whose row shows the old value is an uncertain outcome (it may be a revert). Measurements have no `updated_at` (only `measured_at`, which edits need not move), so they get no precondition | as A | unaffected; an interim protocol D6 would later replace (the owner dropped the observation equivalent, audit §7.4) |
| **B. `row_version` on `observation_images` and `spore_measurements`**: column, `ENABLE ALWAYS` content-scoped trigger named `zzx_…` as in D1 (after the `NEW` rewriters, before `zzy_media_key_retirement_guard` and `zzz_sync_identity_guard_*`, the `AFTER` final-state guard unchanged); versioned: `deleted_at` (delete and restore), the parent, every synced scientific field, `metadata_purpose`, and for measurements `measured_at` and the geometry; not versioned: `updated_at`, `media_version` (ban cascade), storage keys, purge and retirement columns; version-conditional PATCH `id=eq.X&user_id=eq.U&row_version=eq.N` | one additive migration and pgTAP (trigger order, the versioned set, Worker key writes and retirement leaving the version alone); no web or Android change | whole row, strict; "version unchanged" proves not landed; returned row is the baseline; legacy clients still overwrite afterwards (until a D6 enforcement) | as A, plus the post-push photo read-back (`_store_post_push_snapshot` image part), the predicate encoding problem, and the photo baselines' timestamp heuristics | additive; old clients ignore the column |
| C. `save_observation_image` RPC with receipts | migration, RPC, receipts, purge; web and Android moved before enforcement | as B, plus server receipts and an enforceable path | as B; receipts add little over B because "version unchanged" already decides the lost answer for a single-row write | additive until enforcement; enforcement needs installed-app upgrades |

**Lost answer with B.** The child operation record (§2) holds the
expected version `N` and the sent fields; it survives a crash. The writer
rereads: version still `N` → resend with the same ticket and expected
version (if the first delivery lands late, the resend fails on the version
and the next reread decides); version moved and the row holds the sent
values with nothing else changed against the read → acknowledged; anything
else (a revert included) → review for `Automatic`, a stale group for a
`Resolution`. The record, not the local diff, decides, so a restart never
resends a value the cloud has since reverted.

**Coherent reads need the server too.** Option B pins a row the desktop
has read; it says nothing about a row the desktop did not see (an insert, a
hard delete, a measurement moved between two batches). The S0 migration
therefore also adds the read-only RPC `get_observation_child_inventory`
(§2 "coherent read"): one SQL statement, one snapshot, the whole parent row
with its children; it runs as its owner (`SECURITY DEFINER`, empty
`search_path`, `authenticated` only) so that it can see a legacy child owned
by someone else and refuse (`complete: false`, no rows) instead of returning
a set RLS has silently shortened; NULL for a missing or foreign parent. It changes no
table, trigger or grant of D4a, and `observations` gains no column, so
D1's version trigger, dispositions and install fingerprint are untouched.
The alternative, a monotonic parent counter bumped by the touch triggers
(Codex S0 round 1, finding 3), was not taken: it adds a column to
`observations` that D1's trigger, dispositions, receipts and the desktop
registry would all have to learn, and still needs the bracket and retries.

**Media operations are not content writes.** Storage-key reservation and
rollback (`anchors.py:60`, `:105`), Worker key writes, key retirement and
purge keep their existing media preconditions; the content version neither
authorizes nor blocks them, and a reservation never deletes objects it has
not confirmed it owns (the existing anchor rule).

**Measurements under a deleted photo.** The measurement's version does not
pin its parent photo's live state, and the RLS policy allows a write under
an owned tombstoned parent (`20260925160000`). A desktop measurement write
racing a web photo deletion therefore lands on a hidden row; the next read
sees the tombstone and the existing tombstone rules apply. This exposes and
loses nothing, so the design accepts it rather than adding a cross-row
server check.

**Assessment.** Most findings come from scoping and authority (§1.2 items
1–7), which a server change does not touch; S1–S5 are needed either way.
But a whole-row, revert-safe child write cannot be built on the desktop
alone without an interim protocol (A') or a known merge hole (A). Option B
is the smallest server change that gives it: one additive migration, no RPC,
no receipts, no grant change, no web or Android change, and it is exactly
the version half of D6, so nothing is thrown away later.

**Recommendation.** Bring forward only D6's version half for both child
tables (option B), as its own owner-gated migration after D4a and before
the desktop release. Keep D6's write-path and enforcement half (an RPC or
revocation of direct child writes, web and Android migration) after D5.
Nothing is added to D4a. If the owner declines a server change before the
desktop release, use A' for photos and accept the interim protocol;
measurement edits then keep today's unconditional write, and an unknown
answer for one is an uncertain outcome (held and reported, never resent;
§9 item 1).

**Byte inputs.** A mosaic's inputs are measurement rows and photo rows
(storage key and `media_version`); a same-key replacement of a photo's bytes
leaves no SQL trace (storage keys are stable per photo,
`_stable_storage_key_digest(user, observation, photo)`, so a re-upload by
any client, this desktop's resume included, reuses the key), so a mosaic
built from it is the desktop's best knowledge, not a proof. The limit is
stated, not guarded; pinning an object digest in the row is D6's later
half.

**Remaining risk until enforcement** (both options): the released web,
Android and v1.0.1 desktop write child rows unconditionally. They can
overwrite a desktop write after it lands, or widen an observation after the
desktop's narrowing and before its photo lands (V8 covers only this
desktop's order). The desktop sees such a write only when it reads the row:
the child-change cursor (photo `updated_at`, measurement `measured_at`) and
the periodic safety scan bound that; a measurement edit that keeps
`measured_at`, or a hard delete, is found only by the safety scan (audit
§7.3, unchanged by this design).

### 6.1 Inventory RPC: column exposure and privileges (owner review, 2026-12-18)

Owner refinement 1: before production, review every column
`get_observation_child_inventory` returns, to whom, against RLS and the
public and community projections. Reviewed against the full migration chain
on `claude/d6-child-row-version` (which includes D4a) and on the isolated
stack.

| Question | Finding |
|---|---|
| Who can call it | `authenticated` only; `PUBLIC`, `anon` and `service_role` revoked (pgTAP: refused with 42501). |
| Whose rows | Only the caller's own observation (`o.user_id = auth.uid()`); a missing, foreign or erasing parent returns `NULL`, the same value for each, so it is no existence oracle. Another user's **public** observation also returns `NULL`: audience, friendship and following never admit a non-owner (pgTAP). |
| Columns | `to_jsonb` of whole rows of `observations` (73 columns), `observation_images` (57) and `spore_measurements` (22). `authenticated` holds table-level `SELECT` on all three (`20260803120000`), with no column grants and no later revocation, so every column is already readable by the owner directly: `private_comment`, exact GPS when the location is hidden, `notes`, `ai_state_json`, original storage paths, measurement media keys, purge bookkeeping. The community, friend and follow views and `get_public_observation_images` are non-owner projections and are not involved. |
| Rows | The owner read policies are unconditional (`auth.uid() = user_id`; measurements deliberately not coupled to the photo's `deleted_at`, so owners can clean up under tombstones); no `RESTRICTIVE` policy exists on the three tables. Tombstoned and purged photos and their measurements are returned, as a direct owner read returns them. |
| Other users' legacy children | Refused: `complete: false`, `reason: foreign_child`, no child arrays. Nothing of the other user's rows is returned. The refusal discloses one bit (some child of the caller's own observation is not the caller's; no id, kind, count or value), documented in the migration comment. |
| Erasure | `NULL` while the caller's account is being erased (`private.save_writer_account_deleting`), stricter than a direct read. |
| Banned or blocked users | A banned owner keeps the own-row read RLS gives (the ban governs writes); a block gives neither party access to the other's observations. |
| Definer pitfalls | Owned by `postgres`, `SECURITY DEFINER`, empty `search_path`, every relation and function schema-qualified, static SQL, `STABLE`, exact floats. |

**Gate, not documentation.** The definer function is safe only while it
returns exactly what the caller reads directly. pgTAP
(`child_row_version_test.sql`, 84/84, commit `784da58` on
`claude/d6-child-row-version`) now fails if a migration narrows that read:
`authenticated` must hold table-level `SELECT` on all three tables (a
column-grant replacement fails it), no `RESTRICTIVE` policy may exist, the
only read policies must be the three owner policies verbatim; and the whole
payload (parent, photos with a purged tombstone, measurements) must equal
the caller's own direct `to_jsonb` reads. A migration that trips it must
narrow the inventory in the same migration.

Codex security challenge (gpt-6.2-astra, high): **no P1 or P2; no row or
column over-exposure.** P3s: the one-bit `foreign_child` disclosure
(documented); payload checks compared keys only (now whole-payload
equality, a purged tombstone and a public non-owner parent added); the PR
workflow runs Node tests only, so this gate runs only with `npm run
test:db` (open: a database CI job is a repository infrastructure decision
for the owner).

## 7. Stages

Vertical slices: each stage moves whole paths (their readers, writers,
committers and recovery together) and leaves every outcome test green.
Existing guards stay until the stage that replaces their path. Each stage:
commits on this branch, a Codex review, the full suite.

| Stage | Change | Acceptance |
|---|---|---|
| S0 (server, isolated stack only; option B approved 2026-12-18) | first, a narrow Codex check of the round-3 answers (§8); then the child `row_version` migration with the inventory RPC, and pgTAP, in sporely-web; the wire check against it (released v1.0.1 desktop and released web unchanged; conditional PATCH, zero rows, lost answer, soft-deleted row, RLS zero rows; the inventory under a concurrent move) | Codex check clean or answered; pgTAP green; wire check recorded |
| S1 | `compare.py`; every comparator delegates to it; where two comparators disagreed, a test fixes the intended answer | V6 AST and table tests; round 12 items 6, 7, 15, 16 |
| S2 | the ticket boundary (V1) with a temporary `legacy_ticket(path)` for every current path in §1.1 (the list is the measured inventory; later stages delete entries); child writes send-once; the incident recovery tool deleted (§9 item 4) | a mutating request without a ticket, or with a wrong one, raises; the inventory equals §1.1 |
| S3 | review ids, per-row child units and link re-keying, `child_sync_baselines`; every reader migrated in the same stage (dialog, gate, publish-exclusion SQL in `database/models.py`, binding reset, portable export and import). An outstanding D3 resolution attempt from the old build is settled as `Automatic`: its reviews stay open and the user decides again (its stored unit names are never turned into authority over new review ids) | migration round trip on a copy of a real profile shape, including an outstanding resolution; `test_d3_review_rule.py` green |
| S4 | `reconcile_child`, child operation records and `jobs.py` for ordinary sync; version-conditional child writes (B, or A'); tombstones as child operations; automatic photo merge and the observation-wide passes deleted from the push; each moved path takes its commit into the committer in the same stage, and only then loses its `children_locked` call and `legacy_ticket` entry. Split (2026-12-18, AGENTS.md "propose stages"): **S4a** the S4 schema, the writer's child authorization and the committer's per-row acknowledgement, per-photo reconciliation with version-conditional PATCH, lost-answer settlement and per-photo reviews, automatic photo merge deleted; **S4b** measurements and creates on operation records, tombstones as child operations, `jobs.py` with pending jobs and the widening hold, the observation-wide passes (anchors, global tombstone queue) out of the push, the `children_locked` / `child_writes_held_for_privacy` call sites and the child `legacy_ticket` entries removed, child conflicts no longer blocking the observation save. S4b landed partly (2026-12-19); its tombstones, anchor pass and remaining child legacy entries are **S4c** (stage record) | child CAS and lost-answer cases (revert after a crash); `test_cloud_push_preserves_remote_metadata.py` rewritten; fast-path, steady-state and media policy suites |
| S5 | the token, `plan_resolution`, `run_resolution`, the narrowing authority and its supersession, refinement of `*` and collective reviews; dialog side effects into the token; plan executor, retry machinery, ambient scope, `local_metadata_chosen`, presentation restore and the gate's automatic plan deleted | V5 AST test (the manual executor's mosaic call goes here); round 12 items 1–5, 9–14; `test_d3_conflict_executor.py`, narrowing suites, create-marker suite; deletion inventory updated |
| S6 | committer exclusivity (V2), remaining guards and `legacy_ticket` entries removed, contract text in both repositories | V2 AST test; full suite; Codex challenge of the whole redesign |

### Stage record

Each stage eliminates the paths it replaces (owner rule 2026-12-18): the
symbols removed, the diff stat, a search showing no caller remains, and any
check added outside the chokepoint.

**S0 (2026-12-18, done).** Codex S0 rounds 1 and 2 (§8): the parent
`updated_at` bracket was rejected; a coherent read is the one-snapshot RPC.
sporely-web `claude/d6-child-row-version` (from `claude/d4-release-candidate`;
draft PR #101, do not merge): migration `20261218120000_child_row_version.sql`
(child `row_version`, `get_observation_child_inventory`), pgTAP
`child_row_version_test.sql` 72/72, `save_observation_test.sql` 429/429 with
the reviewed trigger fingerprint updated, the `--sql-only` suite otherwise
unchanged. Codex review of the migration: 1 P1 (an unqualified `jsonb` cast
in a definer function), 5 P2, 2 P3, all fixed in the branch's second commit.
Wire check on the isolated stack (production guard on three layers, self-
tested; a control run without the migration): released desktop v1.0.1 pull,
photo edit and quiet sync, released web child PATCHes and the D2 web save
behave identically with and without the migration (the one difference
v1.0.1 reports, "skipped cloud measurement ... because the local copy
changed" after a web measurement edit, is pre-existing: the control run
shows it too); version-conditional PATCH, stale version, lost answer
(dropped response; the late resend after a web revert updates nothing),
tombstone, RLS, the inventory (foreign parent NULL, anon refused) and the
inventory under a measurement moved back and forth (every snapshot holds it
exactly once) pass. Deletions: none (server addition).

**S1 (2026-12-18, done; commits `55b68aa`, `c1c5fa1`).** One comparator,
`utils/cloud_sync_impl/reconciliation/compare.py` (field rules per kind,
`PhotoContext`, the photo and measurement field lists, `differing`, `diff`,
`rows_same`, and the exact drift rule `unchanged`).
- Removed (no definition or caller left; `git grep -w` finds 0 outside the
  S1 test's removed-name list): `_observation_field_values_match`,
  `_measurement_field_values_match`, `_image_value_equivalent`,
  `_image_field_same`, `_image_payloads_same`, `_cloud_float8_equal`,
  `_no_baseline_image_values_equivalent`, `_review_image_values_match`,
  `_same_child_value`, `_CHILD_COMPARE_SKIPPED`,
  `DIALOG_IMAGE_METADATA_FIELDS`, `_coords_match`, `observation_create._same`,
  the tolerance constants and measurement field lists, the inline `isclose`
  comparators of the anchors and the mosaic tile check, the dialog's
  per-field split of a photo into manual and automatic rows, and the
  accepted-asymmetry fingerprints' own field lists.
- Diff stat `utils/` + `tools/`: 19 files, +653 / −602 (compare.py itself
  is ~300 lines and the facade's re-export block ~40; the comparison logic
  it replaces is gone). Tests: +290 / −20.
- Guards added outside the chokepoint: none. The AST tests forbid
  `math.isclose` and the float8 text form in sync modules outside compare,
  and the removed names everywhere.
- Rewritten tests (each asserted the mechanics of a removed comparator):
  the direct calls of `_observation_field_values_match` (now
  `compare.same_observation`) in five files, `test_r13_7` (now the photo
  rule), `test_r13_1` (the dialog shows a photo whole under both review
  scopes and the device choice takes the photo), the coordinate tolerance
  literals (fixture values only).
- Codex S1 review: 5 P1, 6 P2, 1 P3. Fixed: the dialog's photo split (P1 1),
  drift by tolerance (P1 4), asymmetry fingerprints (P1 5), stuck
  presentation-only reviews (P2 6), altitude and accuracy (P2 8), offsets
  (P2 9), raw push dispatch equality (P2 10), test strength (P2 11),
  integer and crop coercion (P3). Pre-existing and owned by later stages,
  recorded as their acceptance cases: a measurement's parent link compared
  as the remote parent on pull (P1 2, S4 `reconcile_child`); NULL clears
  the legacy executor does not apply (P1 3, S4/S5 acknowledgement of the
  expected effect); the partial-plan retry's nested fingerprints (P2 7,
  deleted in S5).

**S2 (2026-12-18, done; commits `9f8e772`, `661ee2d`, `d35b4af`).** One
write boundary, `utils/cloud_sync_impl/sync_writer.py`: `WriteTicket`,
`send_once`, `LEGACY_PATHS` (31 inventoried paths: 7 observation, 8 photo,
3 measurement, 6 derived and media, 6 account-level, 1 operator tool).
- Removed: `_patch_with_precondition`; every write through the retried
  transport (`_request_with_refresh` now refuses writes: the reservation,
  release and avatar calls, `_post`/`_patch`/`_delete`/`_rpc` writes); the
  direct-session send loops of the frozen INSERT and of
  `save_observation`/`settle_save_attempt` (both now one `send_once`); the
  Worker's direct session writes; the direct-R2 calibration upload with
  admin credentials (`_get_r2`, `_using_default_r2_loader`, the branch);
  `utils/cloud_media_recovery.py`, `scripts/recover_cloud_media.py` and
  their tests (owner decision).
- Diff stat `utils/` + `tools/` + `scripts/`: 16 files, +477 / −739 (the
  recovery tool −512). Tests: +492 / −538 (the recovery tests −326; the
  rest is test doubles accepting the write path).
- `git grep -w`: `_patch_with_precondition`, `_get_r2`,
  `_using_default_r2_loader`, `cloud_media_recovery`, `recover_cloud_media`
  have no caller (the operator tool `tools/repair_supabase_storage_media.py`
  keeps its own admin `_get_r2`, outside the app). The AST test finds no
  `.request(<mutating verb>)`, no `requests.post/put/patch/delete` and no
  mutating `_request_with_refresh` outside `sync_writer` in the sync
  modules.
- Guards added outside the chokepoint: none. The retried transport's
  refusal of writes and the read-only client's `_send_write` refusal are
  the boundary itself (the only two transports a client has).
- Behaviour changes: a write is sent once (a lost answer or a gateway's
  transient answer is a temporary error; the next sync decides); a child
  INSERT without an answer is settled by its `sync_key`; calibration images
  always go through the Worker.
- Rewritten tests (retry mechanics that no longer exist): the 429 write
  retry, "the helper still retries other posts", the races' delivery count,
  the child-timeout resend count.
- Codex S2 review: 7 P1, 6 P2. Fixed (with tests): tickets issued once and
  consumed by their delivery, a copy is not issued, each path bound to its
  methods and resource, the origin in the target, one body only, bytes
  always hashed by the boundary (P2 8, 9); the account checked before every
  delivery and the cached Worker dropped when the account changes (P1 3);
  the retried transport matches the read-RPC route exactly and follows no
  redirect, the Worker's raw transport is GET/HEAD only (P1 2); the
  read-only client and Download from Cloud refuse every write at the same
  sender (the frozen INSERT and the save now go through the client's
  `_send_write`; their Workers refuse uploads and deletes) (P1 4); an
  unreadable `returning` PATCH or POST answer is an unknown outcome, never
  "no rows" (P1 5); an unanswered media write never triggers the photo
  rollback, the original's cleanup or the mosaic's cleanup (P1 6, a
  regression the wrapped error had introduced); no '404' text match on
  failed deletes (P1 7); only an answer that proves nothing is temporary,
  the avatar replacement only after an "exists" refusal (P2 10); the
  stored-credential repair tool (P2 12). Stated, not changed (contract
  "One write boundary"): reference read RPCs that bump server rate counters
  (P1 1: the server's bookkeeping, not data), operator tools with admin
  credentials (P2 13), semantic headers and the reopened upload file
  (P2 8, part) and the mosaic's previous key after a lost row switch
  (P2 11): the last three move to S4's operation records.

**S3 (2026-12-18, done; commit `313dce9`).** Review ids, per-row child
units with link re-keying, `child_sync_baselines` (§10.1).
- Removed (`git grep -w` finds no caller outside the S3 test's pre-S3
  fixture DDL and the pure intent model in `tests/sync_spec`): the
  `review_generation` column and its six readers and writers; the read-bit
  freshness rule (`_is_fresh` now compares review ids, `review_stamps`
  returns ids); the timestamp reconstruction of a resolution's shown
  reviews (`recorded_at <= ?` in `attempt_shown_reviews` and
  `_attempt_fresh_units`); the second read of review ids beside the
  comparison's read states (one `_review_states_and_ids`); the inline child
  arrays of bound baselines; the four collective-only child-review
  predicates (dialog, gate, `_statistics_reviewed_now`, the
  publish-exclusion repair SQL) and `child_writes_reviewed`'s set test, now
  one rule (`covers_children`, `CHILD_REVIEW_SQL`); the unread flip by raw
  `UPDATE … cloud_read = 0` after `record_review`; the calibration linker's
  read of every raw snapshot, unbound seeds included; the raw `DELETE` of
  `_clear_cloud_observation_snapshot`.
- Diff stat `utils/` + `database/`: 10 files, +758 / −127 (the migration,
  the triggers and the child-baseline store are ~450 of it). Tests: +711 /
  −24 (`tests/test_sync_s3_migration.py`, 30 cases).
- Checks added outside a chokepoint: one, stated. The calibration linker
  (W21, a local write outside the committer) now runs in one `BEGIN
  IMMEDIATE` transaction and skips observations whose children are under
  review; S6 moves it into the committer. Child-review re-keying is a schema
  trigger (one place for the 13 link writers), not a guard at each.
- Migration tests (foreign keys on throughout): a checked-in pre-S3 DDL
  fixture shaped like a real profile (linked observations with photo and
  measurement baselines, field, `*`, `images` and `measurements` reviews,
  an outstanding D3 resolution attempt with its media decisions, an unbound
  seed), idempotence, injected failures at two points (startup and
  first-use paths), contested and malformed legacy arrays, the S3 state's
  foreign keys (inserts that must pass and must fail, cascades).
- Codex S3 review, three rounds (gpt-6.2-astra, high). Round 1: 6 P1, 9 P2,
  1 P3; round 2: 6 P1 (four of them round-1 items not fully closed), 7 P2;
  round 3: 2 P1 (both reproduced on HEAD before S3 as well), 5 P2, 1 P3.
  Fixed: the migration bumped the revision an outstanding attempt is
  guarded by; first use could publish new ids beside an old attempt's
  authority (one savepoint; attempts never read from an unconverted store;
  a new store is marked migrated); the dialog's ids captured at Apply
  instead of at its comparison, and on a second read; per-row reviews
  missed by four predicates; `record_review` read before taking the write
  lock; triggers that stranded or deleted reviews on relink, move and
  collision; contested and duplicated child ids; downgraded attempts that
  kept the old resolution's effects (asymmetry, child settle, guess
  choice); a narrowing receipt that rotated the review id; covering
  reviews (`*`, column aliases, child reviews) not reissued by an edit; an
  omitted child part that erased a reviewed row's baseline; a failed scope
  entry that left the observation "already being resolved"; per-child
  table scans in baseline writes; logging.
- Open, owned by later stages (patching them here would add guards to
  paths the design deletes): new child conflicts are still recorded as the
  collective `images`/`measurements` reviews, so per-row reviews arise only
  through re-keying and tests (S4 `reconcile_child` opens one review per
  row); the identical-copies gate opens its own scope with current ids, and
  the D3 acknowledgement's keep-set is still `_reviews_recorded_since` /
  `_open_review_units` by timestamp and name (S5: the token pins ids and
  values); the classifier does not tell a changed reviewed value from an
  identical repeat (S5 value pins); a child edit reissues every
  child-covering review of the observation, not only the edited row's
  (conservative: the user decides again); a collective `images` review
  protects the measurement baselines too (conservative); the
  publish-exclusion repair's selection is not in the write transaction
  (pre-existing; S6); the snapshot builder records no child `row_version`
  (S4, with D6); an unbound seed is still read by `load_baseline` while no
  observation is linked to its cloud id (pre-existing, tests and the repair
  script only); a photo moved through no observation leaves its reviews at
  the old owner (still open, never ended); the first-use migration's report
  is in the marker, logged only by a startup migration. None is a data-loss
  P1 in normal single-desktop use (Codex round 3).

**S4a (2026-12-18, done; commits `3963bb8`, `c620c4f`, `968b0e4`).**
The S4 schema (§10.2), one decision per linked photo, version-conditional
photo writes under persisted operation records, lost-answer settlement.
- Added: `photo_decision.py` (`classify_photo`: none, send, apply,
  review; a photo changed on both sides, in any fields, is one review of
  that photo; `sort_order` presentation), `child_writer.py`
  (`authorize_child`: one IMMEDIATE transaction with the binding, the local
  row's binding, `sync_commit.review_lock`, `privacy_hold` and the
  outstanding-operation refusal, then the record), `reconcile_child.py`
  (`push_linked_photo`, `send_child_patch`, `settle_outstanding`,
  `settle_child_ops`, `reconcile_cloud_photos`), the committer's
  `acknowledge_child_op`, `abandon_child_op`, `hold_child_op_uncertain`,
  `commit_child_apply`, `record_child_review`, and `sync_writer.ChildOp` /
  `child_op_ticket` (a ticket built from the persisted record: its row,
  account filter, precondition and body). The tables
  `observation_sync_tokens` (before) `observation_sync_child_ops`,
  `observation_sync_pending_jobs` (owed-by-default backfill of the mosaic
  and spore summary of every linked observation with a measured microscope
  photo, rebound on every link) and `sync_pending_file_installs`, all in
  one savepoint, stripped by portable export, listed in the archive
  inventory; an outstanding child operation keeps its observation pending.
- Removed (`git grep -w` over `utils database tools ui tests` finds none):
  `_remote_only_image_edits`, `_adopt_remote_image_edits_before_baseline`,
  `_image_patch_three_way`, `_image_fields_to_keep_at_cloud`,
  `keep_remote_fields`, `_reconcile_metadata_only_linked_images` (its
  byte-preparation skip stays as `_push_linked_photos_without_new_bytes`,
  which reconciles each row through the one decision),
  `_image_patch_matches_remote`, `_NOOP_CHECK_UNREAD_KEYS`,
  `_baseline_images_by_cloud_id`, `_ADOPTABLE_IMAGE_FIELDS` and the four
  `_IMAGE_*_FIELDS` lists (now `reconcile_child.PHOTO_*_FIELDS`),
  `ImageBaselineMissingError` (a no-baseline difference is a review of the
  photo), the preflight's own photo three-way, and the `photo.metadata`
  legacy write path (every existing-row photo PATCH is a child operation;
  31 → 30 inventoried paths). The collective `images` review is no longer
  recorded for a photo conflict (per photo; `remote_removed_media` keeps it).
- Diff stat `utils/` + `database/`: 15 files, +2,166 / −610 (the new
  modules ~970, the schema and its helpers ~360). Tests: 18 files,
  +1,147 / −214 (`test_sync_s4_child_ops.py` 29 cases on the shared
  in-memory PostgREST double, now versioning child rows as option B;
  `test_sync_s4_migration.py` 10 cases).
- Checks added outside a chokepoint: none. The legacy resolver settles a
  photo's outstanding operation first and refuses to start while one
  remains (§2 "every writer ... including the legacy resolver until it is
  replaced"); `local_metadata_chosen` and `resolution_photos` carry the
  legacy resolution's photo choices until S5's token (bridge, deleted in S5).
- Behaviour changes: a photo changed on both sides is reviewed, never
  merged (owner decision); child conflicts still block the observation save
  until S4b removes the collective child gate; a photo write needs the
  version or timestamp it read (reads now select `updated_at` and, when the
  server has it, `row_version`); under option A' an unanswered photo write
  whose row shows the old values is uncertain, held and reported, never
  resent; a metadata write never sets `storage_exif_safe` (only with the
  object it attaches) and never restores or re-parents a cloud photo
  (tombstoned or moved rows are left to the pull's rules); a narrower
  Public GPS or spore-data visibility holds automatic child writes like a
  narrower audience (a resolution keeps the audience-only hold until S5).
- Codex S4a review (gpt-6.2-astra, high), three rounds: round 1: 10 P1, 8 P2;
  round 2: 9 P1, 6 P2 (reopened round-1 items and new ones); round 3: 4 P1,
  5 P2. Round 3's P1s were fixed after the round, with regression tests, and
  not re-reviewed by Codex (the three-round limit): a pull (Download from
  Cloud included) applying a photo over an unsettled write; a bulk
  snapshot baselining a cloud value the local photo does not hold (an
  undecided photo of a field-only resolution, a replayed resolution save
  without the apply hook): now one rule in `_store_remote_snapshot`, a
  linked photo whose local row differs from the read keeps its previous
  baseline element; a rejected metadata write of a recovery copy reported as
  synced. Fixed (with tests), rounds 1–2: unconditional PATCHes (reads lacked the pins);
  zero-row and lost-answer resends that could overwrite a revert; reviews
  recorded for any authority; definite refusals abandoned; the privacy hold
  for all three disclosure fields; a moved photo passing the lock (local
  binding checked, persisted for redelivery); a cloud apply overwriting a
  newer edit or a newer baseline; post-push baselines past unapplied cloud
  values; the resolver starting over an outstanding write; resolution
  authority reaching unselected photos (prepass and hook); held photos
  reported as synced; tickets not bound to the persisted record and
  account; a crash leaving an operation outside the pending scan; the
  acknowledged version erased by the bulk snapshot (one projection); the
  pending-job account read from the wrong store (stated limit: bound by
  cloud id and link generation); a stale job acknowledgement; restoring or
  re-parenting a moved photo; bytes uploaded beside an unsettled write;
  `storage_exif_safe` set without evidence; a dropped resolution write
  blocking the resolver; stale preflight baselines after a settle;
  missing-baseline order; cover keys after a reorder.
- Open from Codex round 3 (P2, none a data-loss P1 in single-desktop use
  once the P1s above were fixed): under option A' an anchor promotion's own
  key reservation moves `updated_at`, so its confirmation matches zero rows
  and, unless only unversioned columns moved, reviews the photo (option B,
  approved for production, has no such case); a lost answer of a reorder
  to the front leaves the old cover keys until the next reorder or upload
  (cover keys are an S4b job); the ticket binds the signed-in account by its
  row filter and `send_once` rechecks the account per delivery, but the
  operation record does not persist the account (the link generation moves
  with an account reset). Fixed after round 3: an attachment PATCH filters
  on the storage key it read (keys are unversioned); a failed read of the
  outstanding operations no longer releases the upload hold.
- Open, owned by S4b/S5/S6: owed jobs for an observation first discovered
  by a pull are recorded only by its next link (S4b records them in the
  child import's commit; jobs are not consumed before S4b); measurements,
  creates and tombstones still use their legacy paths and the collective
  `children_locked` gate (S4b); a resolution's Public GPS and spore-data
  narrowings are not sent first (S5); `resolution_scope`,
  `local_metadata_chosen` and `resolution_photos` (S5); the contract text in
  sporely-web (S6, with the rest of the redesign's contract text).

**S4b (2026-12-19, partly done; commits `34ed007`, `a0ed239`, `7e6a04b`,
`ee404e8`, `4055835`, `1850662`).** Measurements and creates on operation
records, jobs with pending state and the widening hold, the collective
child gate lifted. The tombstones, the anchor pass and the remaining child
legacy entries are not done: they move to **S4c** (below).
- Step 1, the S4a round-3 fixes re-reviewed (Codex, astra high, on
  `c620c4f`): 6 P1, 5 P2. Fixed in `34ed007`: the bulk baseline names its
  held rows and the store keeps their current baseline in its own
  transaction (with every row that has an outstanding operation); a failed
  binding read raises; the materializer and the pull's order normalization
  leave a photo with an unsettled write alone; upload facts pinned to the
  key they describe; an anchor promotion's confirmation decided against its
  reservation; a fileless recovery copy reconciled in the prepass; a failed
  outstanding-operation read releases the prepared files. Open, legacy
  resolver (S5 replaces it; both need a web revert during a resolution): a
  field-only resolution ends a shown, undecided photo review (item 3); a
  cloud-chosen photo's replayed save keeps the pre-resolution baseline
  (item 4).
- Added: `measurement_decision.py` (one decision per linked measurement),
  `reconcile_child.push_linked_measurement` / `restore_photo_row` /
  `settle_create`, child creates on records (`child_identity`
  `_authorize_create`, `sync_commit.mark_child_op_sending`: a create is
  `authorized`, then `sending` in its own commit just before its one
  request), `sync_writer._create_ticket`, `disclosure.py` (the disclosure
  rules, `privacy_hold`, `widening_fields`, `widening_hold`; a leaf the
  child writer sits on), `jobs.py` (`run_jobs`, `jobs_held`,
  `input_digest`, `record_jobs_owed`), `sync_commit.children_review_lock` /
  `child_unit_locked`, the held-widening second save
  (`_send_held_widening`).
- Removed (`git grep -w` over `utils database tools ui tests` finds none):
  `children_locked`, `child_review_holds`, `child_writes_held_for_privacy`,
  the push loop's `children_reviewed` gate,
  `_push_summary_for_current_observation` (and its D8 test file),
  `_CREATE_WRITE_PATHS`, `_photos_held_by_local_rows`, `_PreviousElement`,
  the unconditional measurement PATCH of `push_measurement`, the
  measurement repair's blind restore PATCH, the per-sync mosaic and summary
  calls of the push loop; legacy write paths `measurement.update`,
  `photo.create`, `measurement.create`, `photo.measurement_parent_repair`
  (30 → 26).
- Diff stat from `458144f`, `utils/` + `database/`: 20 files, +1,700 /
  −536. Tests: 40 files, +1,121 / −432 (`test_sync_s4b_measurements.py`,
  `test_sync_s4b_creates.py`, `test_sync_s4b_jobs.py`,
  `test_sync_s4b_gate.py`; test doubles accept the new keywords; payload
  tests stub the create record; tests that pinned the collective gate or the
  removed mechanics assert the per-row outcome).
- Checks added outside a chokepoint: the materializer's and the pull's
  per-photo hold over an unsettled write (S4a's rule, extended); a queued
  photo removal pinned to its parent in `soft_delete_image` (the global
  tombstone queue is S4c's). Both go when those paths move to the writer.
- Behaviour changes: a measurement changed on both sides, or one without a
  baseline whose sides differ, is a review of that measurement, never a
  blind overwrite; a one-sided cloud measurement change is applied by the
  pull, never pushed back; without a child `row_version` (option A', no
  `updated_at` on the table) a measurement write is held. A child create
  whose answer is lost and whose key finds nothing is uncertain: held,
  reported and sent again only by "Upload again". Child conflicts no longer
  block the observation's save or its other child rows. The mosaic and
  summaries run only when owed (a media sync visits every observation that
  owes one); a failed job keeps its record instead of dirtying the row. A
  save that widens the disclosure (audience, Public GPS, spore-data
  visibility, publishing a draft) withholds the widening while a disclosure
  job is pending, a child write is outstanding, a photo removal is queued,
  or a measurement or microscope photo is unsent; the rest of the save
  goes, and the sync that sent the children and acknowledged the jobs sends
  the widening in a second save of only those units (else a later media
  sync; the row stays pending and the hold is reported).
- Codex S4b review (astra, high), round 1 on `34ed007..ee404e8`: 19 P1,
  3 P2. Fixed in `1850662` (items 1, 2, 3, 6–11, 14–16, 20–22; item 12 by
  `4055835`); deferred (each named in S4c or S5 below): items 4, 5 (the
  landed-narrowing exemption narrowed to the resolution's authority until
  S5's narrowing record), 13, 17, 18, 19. Round 2 on `ee404e8..1850662`
  (the gate lift and the round-1 fixes): 18 P1, 4 P2. Fixed in `5fdd78d`
  and the next commit: items 4 (an automatic pull applied cloud photo
  values over an unsent desktop photo edit, Download from Cloud included;
  reproduced, pre-existing; now each photo's own decision decides), 8, 15,
  16, 18, 19, 21, 22, and the widening's child-pending criterion replaced
  by the unsent-mosaic-input check. The rest are S4c's or S5's (below).
- Tests: the full suite (`pytest -n auto tests database`, screenshot tests
  excluded) green at every pushed commit.

**S4c (not started; the rest of S4).**
- Tombstones as child operations of their photo (pinned to parent and
  version, `Automatic`, held by the photo's review), drained per
  observation; `_push_pending_image_tombstones` and its two callers (the
  push preflight and the image push's preamble) deleted; legacy paths
  `photo.tombstone`, `measurement.delete_for_photo` (no caller left) and
  `soft_delete_image`.
- The anchor pass out of the image and measurement pushes into a job run by
  the ordinary sync only (`photo.anchor_metadata` as a child operation);
  the remaining byte-pipeline entries `photo.storage_keys`,
  `photo.key_reservation`, `photo.upload_rollback` (a failed upload keeps
  its row for resume, §3.1).
- Codex S4b round 1 deferred items: a landed create consumed before its
  local link (install the judged link, its baseline and its jobs in the
  commit that consumes the record; item 13); jobs computed from the local
  inventory instead of the coherent child-inventory read, and the mosaic
  digest without the source files' generation (item 17); jobs owed by a
  local removal and by an empty discovered observation (item 18); mosaic
  retirement and verification of the delivered output before a job ends
  (an empty input set with an older mosaic delivered stays owed and holds
  widening; item 19).
- Codex S4b round 2 open items owned here (each a path S4c moves to the
  writer or the committer): a reviewed photo's replacement bytes uploaded
  before its metadata decision (the upload needs the photo's
  authorization; item 1); the anchor pass PATCHing, cancelling a tombstone
  or retiring an anchor under a photo review (item 2); a tombstone without
  an expected version, acknowledged after a zero-row answer (item 3); the
  materializer re-applying cached metadata to an existing anchor and
  acknowledging the media signature of a photo it skipped (items 4 part,
  7); file installs not staged (V2 `sync_pending_file_installs`) and the
  removal and EXIF checks outside their write transaction (item 5); the
  pull's order normalization moving a reviewed photo (item 6); the stale
  parent of a pulled or created measurement after a photo move (item 9);
  an anchor failure ignored by the measurement push before a widening
  (item 17); a held photo stalling the observation's measurement push
  (item 20).
- To S5: the widening hold for resolutions and the gate's automatic plan
  (round 1 item 4); the narrowing record that ends the landed-narrowing
  question (round 1 item 5, round 2 item 13); the resolver's mosaic call
  ("a resolution runs no job") and the mosaic backfill through the job
  runner (round 2 item 14); Keep Cloud settling a review with a skipped new
  measurement, key-pair linking under a review, and the automatic plan's
  device choice skipping the spore-data narrowing hold (round 2 items
  10–12).

**Before the desktop release** (after D4a is in production):
1. S0–S6 done; the final Codex challenge's findings are only
   clarifications, or each P1 is answered by the design, not by a new guard.
2. The child migration (option B) deployed to production as its own
   owner-gated operation, with backup and preflight; or option A' chosen.
3. A two-desktop plus web manual check with real accounts (human-gated,
   AGENTS.md tier 3): one photo resolution among several reviewed photos; a
   narrowing under an open review; a create with a lost answer; a web edit of
   another field of a photo during a desktop caption push.
4. The owner's local database migrated by S3's migration on a copy first.

**Before D5:** the redesigned desktop is the released one, v1.0.1 is on the
old-client block list or retired, and the existing D5 preconditions hold
(queued web captures and installed app builds upgraded).

## 8. Codex challenge of the design

`codex exec -m gpt-6.2-astra -c model_reasoning_effort="high" -s read-only`,
asked to attack the invariants for escaping writes, ordering, crash and
retry, old clients and privacy. Each finding was checked against the code
at `8609c75`.

**Round 1: 17 P1, 1 P2.** All accepted except where noted; the design
above is the revised one.

| # | Finding (short) | Checked | Change |
|---|---|---|---|
| 1 | Recording an attempt does not serialize its delivery with a review opened after it | yes (`record_local_edit` opens stale-editor reviews; `_dispatch` sends later) | V3 states what a later review protects: the in-flight operation may complete, its acknowledgement neither baselines nor ends the later review; review recording takes the committer's write lock (V2) |
| 2 | A precondition on the written fields merges a concurrent edit of another field (the removed photo merge); misses soft delete and parent | yes | §6 requires a whole-row precondition; recommendation moved from A to B |
| 3 | A value-conditional resend overwrites a deliberate revert; `_patch_with_precondition` is transport-retried | yes (`_request_with_transient_retry`) | V1: child writes send-once; §6 lost-answer rule needs "version unchanged" (B) |
| 4 | Values are unusable as SQL predicates (rounded `float8`, tolerance geometry, normalized sample fields, URL encoder) | yes (`image_payloads.py:127`) | A rejected; B uses only id, owner and version |
| 5 | Per-row commits cannot commit bytes (anchor reservation, stable keys, working-file replacement, EXIF rewrite) | yes | the byte pipeline keeps its phases (§3.1); local file replacement after the commit (V2) |
| 6 | Acknowledgement needs a different test from authorization; a receipt says nothing about later photo steps; the baseline revision check is needed | yes | V4 pinned twice; V2 guard includes baseline revision; each child step its own operation |
| 7 | A reviewed narrowing has no valid authority (V3 vs V8) | yes | `Narrowing` is its own authority (recorded edit or decision); it ends no review and does not change review ids |
| 8 | Widening before media can publish the old contents; narrowing proves the audience only at its version | yes (contract orders widening after media) | V8: widening last; the old-client widening risk stated in §6 |
| 9 | Location precision confirmed in settings before the resolution runs; `location_public` grouped with `sharing_scope` locally | yes (`_confirm_publish_for_plan`) | confirmation moves into the token (W22); narrowing covers audience and Public GPS |
| 10 | Review generations repeat after delete; `*` cannot be partly acknowledged; identical ack needs a complete fresh inventory | yes (`record_review` restarts at 1) | non-reusable review ids; `*` refinement; `Converge` needs one complete read |
| 11 | A stale decision's effect can still run through its dependency (taxon clears a stale kept assessment) | yes | authorization per decision group; a stale member stales the group |
| 12 | Existing dialog outcomes (one side selector per photo, keep-only asymmetry, statistics recompute, presentation policy) need a durable result | yes | token sides include keep-only and recompute; per-photo selector kept; asymmetry kept |
| 13 | The AST check misses `_patch_with_precondition`, `_rpc`, uploads, the cover PATCH, raw local SQL and the recovery tool | yes | V1 enforced at the request layer with tickets; V2 AST scope widened; W20–W23 added |
| 14 | A job's inputs can be under review while its output is not (mosaic, summaries, anchor retirement) | yes | V5: jobs declare inputs; skipped when any input is locked; deferred work persisted |
| 15 | Deletion needs an authority that outlives the local row; the remote-deletion dialog acts by local id | yes | `DeleteIntent`; the dialog passes cloud id and link generation |
| 16 | Children without a usable `sync_key` (legacy cloud-only, queued tombstones, local-only) | yes (contract §legacy keys) | unit keys by cloud id or local id; collective units kept as locks, no offline conversion; export, import and reset in S3 |
| 17 (P2) | Download from Cloud and the measurement cursor need completion rules | partly: the `measured_at` cursor gap is pre-existing (audit §7.3) | §3.3(a) item 8; cursor left as is (out of scope) |
| 18 | S2–S4 remove protection before the replacement owns both sides | yes | stages are vertical slices; guards stay until their path moves; S0 verifies the server option first |

**Round 2: 10 P1, 4 P2** (against the revision above). All accepted
except item 3, which is accepted as a stated limit.

| # | Finding (short) | Checked | Change |
|---|---|---|---|
| 1 | Without a persisted child operation, a restart resends a value the web has since reverted | yes | child operation records (§2); the lost-answer rule reads the record (§6) |
| 2 | Columns option B leaves unversioned are write targets themselves (storage-key reservation, Worker keys, retirement, purge); versioned set and trigger order unspecified | yes (`anchors.py:60/105`, `20261126120000`) | versioned set and `zzx_` ordering specified; media operations keep their own preconditions |
| 3 | A measurement's version does not pin its parent photo's live state | yes (RLS allows owned tombstoned parents) | accepted as a limit: the write lands on a hidden row, nothing is exposed or lost (§6) |
| 4 | The frozen INSERT and the save/settle RPCs bypass the request layer (401 resend, redirects); a ticket's presence does not bind its scope | yes (`observation_create.py:98`, `observation_save.py:214`) | V1: one `send_once`, tickets bound to target, predicate and payload; wrong-ticket test |
| 5 | The token loses the whole-photo pin: an unseen change of another field passes | yes | V4: a child row is pinned by its shown version, which its write expects; recompute pins every contributing measurement |
| 6 | No refinement of collective child reviews; no alias transfer when a local photo is linked | yes (`child_identity.py:524`) | refinement of `*` and collective reviews; link re-keying keeps the review id; the D3 create exception unchanged |
| 7 | Paginated reads are not a snapshot, so `Converge` and refinement can assemble a state that never existed | yes (`transport.py:25`; today's final revalidation at `cloud_sync.py:6781`) | coherent read: a second `(id, row_version)` read must agree |
| 8 | A stopped narrowing has no way out; it blocks the settle that frees the attempt slot; audience and Public GPS share one intent | yes (`observation_save_push.py:2286`, `:1346`) | supersession by a user decision; settle allowed; per-field intent |
| 9 | Widening before the tombstone job publishes a photo queued for removal | yes | tombstones become child operations of their row; widening held while child work is outstanding |
| 10 | File installs and deletion prompts end their transaction too early | yes (`image_pull.py:664`, `observations_tab.py:4081`, `observation_delete.py:124`) | recoverable file installs keyed by file generation; prompt pins edit sequence and review ids; the void rule kept |
| P2 | A cloud-side choice has no acknowledgement | yes | V4: applied under a version check of the shown row |
| P2 | Detection of released-client child writes is overstated (`measured_at` cursor, hard deletes) | yes (pre-existing) | §6 states the bound: cursor plus safety scan |
| P2 | S4/S5 acceptance points conflict; S3 needs an outstanding-resolution upgrade case | yes (`cloud_sync.py:6871`) | V5 AST test moved to S5; paths keep their guards until their commit moves; old resolutions settle as `Automatic` |
| P2 | New-photo ordering is still needed | yes | moved into the download's row insert |

**Round 3 (the last allowed): 6 P1, 6 P2. Not clean.** Each was checked
against the code and answered in the design above; no fourth round was run,
so these answers have not been challenged. Codex judged the design not yet
ready for S0/S1 because of items 1, 2 and the comparator context; all three
are now specified. A narrow Codex check of the round-3 answers belongs at
the start of S0/S1 (§7).

| # | Finding (short) | Checked | Change |
|---|---|---|---|
| 1 | Two matching `(id, row_version)` inventories can both miss a measurement that moved between photos read in different batches | yes (`pull_measurements_for_images` batches by photo) | coherent read bracketed by the parent's `updated_at`, which the child-touch triggers move on every child write (`20260719120000`) |
| 2 | Under A', and for a child INSERT that landed and was hard-deleted, the evidence cannot tell non-delivery from a revert or deletion | yes | "uncertain outcome": held and reported, never resent; the contradictory measurement fallback removed |
| 3 | The byte pipeline's rollback hard-deletes a photo it created, cascading another client's new measurement | yes (pre-existing; `image_push.py:1386`, the measurement foreign key) | no rollback delete; the row stays held and the upload resumes |
| 4 | V8 misses spore-data visibility; widening after a photo tombstone can serve the removed photo's tile from the old mosaic | yes (`20261012100000`, `20261011100000`) | spore-data visibility is a narrowing field; widening waits for a mosaic whose inputs changed |
| 5 | `DeleteIntent` lets a queued photo tombstone bypass a review | yes (`tombstones.py:232`) | the exemption is only for a deleted observation; photo tombstones are `Automatic` |
| 6 | A working file replaced between the pending-install commit and the rename; an upload ticket bound only to the object key | yes (`image_pull.py:679`, `upload_image_file`) | generation rechecked before the rename; tickets bind the staged bytes' digest |
| P2 | A child operation can outlive the only copy of its decision | yes | the token is persisted at Apply, before any write; child records hold the pre-write values |
| P2 | Refining a collective review mid-resolution invalidates the token's remaining choices | yes | refinement only in the final commit; per-row commits record decided rows without new ids |
| P2 | Narrowing supersession needs a field and a commit point before media | yes | per field, committed before any media operation |
| P2 | A cloud-side choice cannot check the remote version at SQLite commit time | yes | the choice takes effect at the successful read; later changes are the next sync's |
| P2 | The comparator needs row and storage context (anchor fill vs byte-backed difference) | yes (`image_payloads.py:172`, `test_cloud_image_create_link.py:286`) | `project(row, context)` before `same()` |
| P2 | S4's child operations are not honoured by the legacy resolver until S5 | yes (`cloud_sync.py:5402`, `:6391`) | every writer of a row refuses while a child operation is outstanding, from S4 |

**S0 check, round 1 (2026-12-18): 5 P1, plus the round-3 dispositions.**
Asked specifically whether the parent `updated_at` bracket gives a coherent
read. Verdict: **insufficient**. Each finding was checked against the
migrations and the code.

| # | Finding (short) | Checked | Change |
|---|---|---|---|
| 1 | Equal timestamps accept an inventory that never existed: the touch writes transaction-start `now()`, which two transactions can share (or a clock step repeat); a measurement moved between two photo batches is missed by both reads | yes (`20260719120000:20`, `set_updated_at` at baseline `:802`, `cloud_sync.py` measurement batches) | the bracket is removed; a coherent read is one snapshot (the inventory RPC) |
| 2 | The bracket's coverage: the touch triggers are ordinary (not `ENABLE ALWAYS`), so replica-mode child DML commits without a parent touch; a parent hard delete leaves no marker | yes (`20260719120000:80`, `20260824120000:49`) | the RPC needs no trigger; it returns NULL for a missing or foreign parent, never an empty inventory |
| 3 | Option B's per-row version cannot see an unseen insert, hard delete or move; a strict read needs a monotonic parent counter or a one-statement inventory | yes | the one-statement RPC, in the S0 migration (§6); the parent counter was considered and not taken (it adds a column to `observations` that D1's trigger, dispositions and receipts must learn) |
| 4 | The dialog's photo reader is one unpaginated GET, so even a stable read can be truncated at the row cap | yes (`pull_image_metadata` uses `_get`) | the RPC returns the whole inventory; the dialog and the jobs read through it from S4/S5 (pre-existing, noted for S4) |
| 5 | Acknowledgement and publication need different completion conditions: a statistics recompute must pin its whole membership; a mosaic's output can be stale when published; same-key byte replacements leave no SQL trace | yes (`spore_mosaic.py:873`; stable keys `cloud_sync.py:1392`) | recompute pins the membership of a coherent read after its own child writes (§3.3(c) 7); owed work is a pending job that ends only with an output for the current input digest and holds widening (V5, V8); the byte limit is stated (§6) |
| R3-1 | coherent read | — | open → answered by findings 1–4 |
| R3-2, R3-3, R3-5 | lost answer, rollback, photo tombstone | — | closed |
| R3-4 | widening before the mosaic job; an emptied input set leaves the old mosaic deliverable | yes (`spore_mosaic.py:492` returns `skip`) | pending jobs (owner rule 2026-12-18): widening held until the job's output for the current inputs, or an acknowledged removal, is committed (V8) |
| R3-6 | a working file replaced between the generation check and the rename | yes (`image_pull.py:679`) | no in-place replacement: new path, the row is repointed only if the old file's generation held; the old file is kept otherwise (V2) |
| P2-1, P2-5, P2-6 | durable decision, comparator context, legacy resolver | — | closed (P2-6: the S4 acceptance test enters through the legacy resolver) |
| P2-2 | §3.2 refines only in the final commit; §3.3(c) step 4 refined per row | yes | step 4 records decided rows under the unchanged id; step 6 refines once |
| P2-3 | only a same-field decision that passed authorization may end a narrowing intent | yes | §3.3(c) step 3 |
| P2-4 | under A' a measurement has no version to match | yes | a cloud side applies only when the read shows the token's shown values; otherwise stale (§3.3(c) step 4) |

**S0 check, round 2 (the last; 2026-12-18): 7 P1, 1 P2; S0-1, S0-2,
the snapshot and pagination parts, R3 P2-2, P2-3 and P2-4 closed.** Codex
confirmed that a `LANGUAGE sql STABLE` function reads one snapshot through
PostgREST (its `SET search_path` prevents inlining; the call runs in one
read-only transaction). Each finding was checked; the answers below are in
the design and the migration. No third round was run, so they are not
re-challenged.

| # | Finding (short) | Checked | Change |
|---|---|---|---|
| 2 | An owned parent with a legacy child owned by someone else returns a shortened inventory that looks complete (RLS hides the child) | yes (`20260925160000` audits ownership at a point in time; D1 handles foreign legacy children, `20261214120000:1691`) | the RPC runs as its owner, returns only the caller's rows and `complete: false` with no child rows when any child is foreign (pgTAP) |
| 3 | `Converge` can mix the inventory with a separate read of the parent | yes | the RPC returns the whole parent row; a coherent decision takes the parent from the same answer (§2) |
| 4 | The first pending-job record: an upgraded observation with a stale mosaic has none, so a widening passes; a relink can discharge the old target's job | yes (contract: a failed mosaic upload finalizes) | job state starts owed (S3 migration, first discovery, relink) and is bound to the target and link generation (§2 "pending job") |
| 5 | Publishing a draft widens without changing audience, Public GPS or spore-data visibility | yes (`is_draft` is an independent save field; the mosaic delivery rule) | V8's widening is effective disclosure, draft publication included; the test list names a public draft with a pending mosaic |
| 6 | A current-digest acknowledgement cannot guarantee freshness at publication when another client changes a child in between | yes (`updated_at` is unversioned in D1) | stated as a limit: V8 holds relative to this desktop's last coherent read; server-side conditioning is D6's enforcement half |
| 7 | An empty input set or a replacement must retire every older mosaic version that shows a removed input | yes (mosaic versions coexist; delivery by id) | a mosaic acknowledgement requires every such older mosaic retired (§2 "pending job"); S4 test with two versions |
| 8 | A late external edit after the last generation check is lost when the old file is cleaned up | yes | the old file is never deleted automatically; the generation is captured before staging (V2) |
| P2 | The statistics recompute is described after the save that carries it | yes (contract: the recompute goes in the save) | §3.3(c) step 5 computes it between the child operations and the save, against the shown membership adjusted only by this token's own child operations |

## 9. Owner decisions

**Decided 2026-12-18** (the owner accepted items 1–4 below as written):

1. **D6 version half, option B**, approved for development on the isolated
   stack only; the production migration is a separate owner-gated
   operation after D4a and before the desktop release.
2. **Jobs no longer run inside a resolution.** The mosaic and other repairs
   run in the next sync; this changes the contract section "Public spore
   mosaic after conflict resolution". A chosen statistics recompute still
   runs in the resolution.
3. **Consequences of removing automatic photo merging**: a photo changed on
   both sides, even in different fields, opens a review of that photo; after
   a definite upload failure the created photo row is kept for resume.
4. **`utils/cloud_media_recovery.py` is deleted** (S2).
5. **Deferred jobs keep a persisted pending state and block unsafe
   widening until done** (§2 "pending job", V5, V8).
6. **No SQLite schema change in S0–S2.** The exact schema proposal (§10)
   is approved before S3 starts.
7. **Every stage eliminates the paths it replaces**: each stage lists the
   symbols removed, the diff stat, a grep showing no caller remains, and any
   guard added outside the chokepoint (none expected; a stage that can only
   wrap the old path stops and reports).

**Decided 2026-12-18 (second round)**, with binding refinements:

8. **The inventory RPC** (§2, §6) in the same D6 migration as option B.
   Refinement: its column exposure and privileges are reviewed before
   production (done, §6.1: no over-exposure; enforced by pgTAP).
9. **The S3 SQLite schema** (§10). Refinement: `observation_sync_tokens` is
   created before `observation_sync_child_ops` (in S4), and each stage's
   intermediate database state is tested with foreign keys enforced.
10. **Whole-photo choices.** Refinement: the dialog shows what choosing
    either side does, including the fields only the other side changed
    (done: commit `4ad8854`, real-widget tests, review scenarios
    `conflict.whole-photo*`, nb/sv/de).
11. **The S2 stated limits** are accepted.

Already covered, for awareness: a measurement written while the web
soft-deletes its photo lands on a hidden row (§6), accepted as a limit. The
released web, Android and v1.0.1 desktop keep writing child rows
unconditionally until a D6 enforcement step; §6 states what the desktop can
and cannot detect meanwhile.

## 10. Local SQLite schema proposal (for approval before S3)

Not implemented. No schema changed in S0–S2. This is the whole local schema
the redesign needs, so it is approved once; each table names the stage that
creates it and the stage whose readers and writers it replaces. All of it is
created by `database/observation_sync_state.ensure_observation_sync_state_schema`
(the Python schema helper the app already runs at startup, in one `BEGIN`
… `COMMIT`: SQLite DDL is transactional, so an interrupted migration leaves
nothing half-done), marked done by a key in `observation_sync_meta`.
Nothing is Postgres; nothing goes in `database/sqlite_migrations/`.

### 10.1 S3 tables and changes

**(a) `observation_sync_reviews`, rebuilt with non-reusable review ids.**

```sql
CREATE TABLE observation_sync_reviews_new (
    review_id      INTEGER PRIMARY KEY AUTOINCREMENT,   -- never reused (sqlite_sequence)
    observation_id INTEGER NOT NULL REFERENCES observations(id) ON DELETE CASCADE,
    unit           TEXT    NOT NULL,                    -- a field unit, '*', 'images',
                                                        -- 'measurements', 'photo:<cloud id>',
                                                        -- 'photo:local:<id>', 'measurement:<cloud id>',
                                                        -- 'measurement:local:<id>'
    cloud_read     INTEGER NOT NULL DEFAULT 1 CHECK (cloud_read IN (0, 1)),
    reasons        TEXT,                                -- JSON list, as today
    recorded_at    TEXT    NOT NULL,
    decided_rows   TEXT,                                -- JSON list of child unit keys decided
                                                        -- under this ('*' or collective) review
                                                        -- before its final refinement (S5)
    UNIQUE (observation_id, unit)
);
CREATE INDEX idx_observation_sync_reviews_observation ON observation_sync_reviews_new(observation_id);
```

Migration: copy every row (`review_generation` is dropped; each copied row
gets a new `review_id`, in `(observation_id, unit)` order), `recorded_at`
NULL becomes the migration time, drop the old table, rename. Re-recording a
review (new reason, flipped read bit) deletes and inserts, so it gets a new
id; re-keying `photo:local:<id>` to `photo:<cloud id>` at link installation
is an `UPDATE … SET unit` that keeps the id. Existing `images`,
`measurements` and `*` reviews are kept as they are (collective locks);
nothing is converted offline.

**(b) `child_sync_baselines`: one baseline per linked photo and measurement.**

```sql
CREATE TABLE child_sync_baselines (
    kind            TEXT    NOT NULL CHECK (kind IN ('photo', 'measurement')),
    cloud_id        TEXT    NOT NULL,
    observation_id  INTEGER NOT NULL REFERENCES observations(id) ON DELETE CASCADE,
    link_generation INTEGER NOT NULL,               -- the parent's, when stored
    local_id        INTEGER,                        -- images.id / spore_measurements.id when stored
    row_version     INTEGER,                        -- the acknowledged cloud row_version
                                                    -- (NULL before D6 is deployed, or under A')
    snapshot        TEXT    NOT NULL,               -- JSON: the compare projection of the
                                                    -- acknowledged row (compare.PHOTO_FIELDS or
                                                    -- MEASUREMENT_FIELDS, plus id, sync_key,
                                                    -- storage keys)
    stored_at       TEXT    NOT NULL,
    PRIMARY KEY (kind, cloud_id)
);
CREATE INDEX idx_child_sync_baselines_observation ON child_sync_baselines(observation_id);
```

Migration (backfill): for every `observation_sync_baselines` row bound to a
local observation, each element of its snapshot's `images` and
`measurements` arrays becomes a row (kind, `id` as `cloud_id`, the
observation's link generation, `row_version` NULL, the element as
`snapshot`); the two arrays are then removed from the observation snapshot,
which records the parts it had (`child_parts`) so the loader returns the
same document. *As implemented:* the `revision` is **not** incremented (the
document is unchanged, and an outstanding D3 attempt is guarded by that
revision; Codex S3 round 1). An element without an `id` (a legacy
snapshot of an unlinked child) is not migrated and counted in the
migration's report. A child id claimed by two bound snapshots, or twice in
one, keeps those snapshots' arrays inline (still read by the loader; the
next baseline write of each moves them), and so does a live write that
claims a child row another linked observation holds the baseline of. Unbound seed rows (no `observation_id`) keep their
arrays: they are read only by the repair script and tests, and the S3
readers treat them as absent child baselines.

**(c) Readers and writers migrated in S3 (in the same stage):** the push
classifier and `_baseline_images_by_cloud_id`, the conflict dialog, the
gate, the preflight, the baseline store and load helpers (`baseline.py`),
the publish-exclusion repair SQL in `database/models.py`, the binding reset
(`forget_cloud_binding` also deletes `child_sync_baselines` rows of the
observation), the portable export (strips the new tables as it strips the
B2 tables today) and import (never imports them), and the archive
inventory list (`utils/archive/inventory.py`).

**(d) An outstanding D3 resolution attempt from the old build** (an
`observation_sync_baselines.attempt` carrying a resolution's shown units) is
rewritten by the migration to an `Automatic` attempt: its reviews stay open
with new ids and the user decides again (its stored unit names never become
authority over new review ids).

### 10.2 Tables of later stages (same approval)

**Order (owner refinement 2026-12-18).** Each stage's migration creates
only tables whose references already exist: `observation_sync_tokens` is
created in **S4, before** `observation_sync_child_ops`, which references it
(S5 then only starts writing tokens). Every stage's database state is tested
with `PRAGMA foreign_keys = ON` (inserts that must pass and inserts that
must fail), not only the final one. S3's state is covered by
`tests/test_sync_s3_migration.py`.

**S4: `observation_sync_tokens`** (§3.2; the D3 attempt and child
operations reference it; table definition below under S5, created here).

**S4: `observation_sync_child_ops`**, the child operation record (§2), at
most one outstanding per child row:

```sql
CREATE TABLE observation_sync_child_ops (
    op_id                INTEGER PRIMARY KEY AUTOINCREMENT,
    observation_id       INTEGER NOT NULL REFERENCES observations(id) ON DELETE CASCADE,
    kind                 TEXT    NOT NULL CHECK (kind IN ('photo', 'measurement')),
    unit_key             TEXT    NOT NULL,          -- photo:<cloud id> | photo:local:<id> | ...
    op                   TEXT    NOT NULL CHECK (op IN ('create', 'patch', 'tombstone', 'delete', 'attach_bytes')),
    authority            TEXT    NOT NULL CHECK (authority IN ('automatic', 'resolution', 'converge', 'delete_intent')),
    token_id             INTEGER REFERENCES observation_sync_tokens(token_id),
    link_generation      INTEGER NOT NULL,
    expected_row_version INTEGER,                   -- NULL for a create, and under A'
    sync_key             TEXT,                      -- a create's key
    sent                 TEXT    NOT NULL,          -- JSON: the fields sent
    before               TEXT    NOT NULL,          -- JSON: the cloud row as read before the write
    delivery             INTEGER NOT NULL DEFAULT 0,
    state                TEXT    NOT NULL CHECK (state IN ('authorized', 'sending', 'uncertain')),
    created_at           TEXT    NOT NULL,
    UNIQUE (kind, unit_key)
);
```

**S4: `observation_sync_pending_jobs`** (owner rule 2026-12-18, §2):

```sql
CREATE TABLE observation_sync_pending_jobs (
    observation_id  INTEGER NOT NULL REFERENCES observations(id) ON DELETE CASCADE,
    job             TEXT    NOT NULL CHECK (job IN ('mosaic', 'spore_summary', 'statistics',
                                                    'anchors', 'exif', 'cover_keys', 'repair')),
    account         TEXT,                           -- the bound account the debt is owed to
    cloud_id        TEXT,                           -- the target cloud observation
    link_generation INTEGER NOT NULL,
    input_digest    TEXT,                           -- the inputs owed; NULL = unknown, owed
    disclosure      INTEGER NOT NULL DEFAULT 0 CHECK (disclosure IN (0, 1)),  -- holds widening (V8)
    reason          TEXT,
    recorded_at     TEXT    NOT NULL,
    PRIMARY KEY (observation_id, job)
);
```

Backfill (owed by default): for every linked observation with a measured
microscope photo, `mosaic` and `spore_summary` with `disclosure = 1` and
`input_digest` NULL; the first sync computes the inputs and, when the
existing output already matches them, acknowledges without a write. Unlink
keeps the rows; a relink rewrites `account`, `cloud_id` and
`link_generation` and sets `input_digest` NULL (owed for the new target).

**S4: `sync_pending_file_installs`** (V2 recoverable installs):

```sql
CREATE TABLE sync_pending_file_installs (
    install_id   INTEGER PRIMARY KEY AUTOINCREMENT,
    image_id     INTEGER NOT NULL REFERENCES images(id) ON DELETE CASCADE,
    reason       TEXT    NOT NULL CHECK (reason IN ('materialize', 'exif_rewrite')),
    old_path     TEXT    NOT NULL,
    old_size     INTEGER,
    old_mtime_ns INTEGER,
    old_sha256   TEXT,
    new_path     TEXT    NOT NULL,
    created_at   TEXT    NOT NULL
);
```

**`observation_sync_tokens`** (§3.2; created in S4, before
`observation_sync_child_ops`; written from S5):

```sql
CREATE TABLE observation_sync_tokens (
    token_id        INTEGER PRIMARY KEY AUTOINCREMENT,
    observation_id  INTEGER NOT NULL UNIQUE REFERENCES observations(id) ON DELETE CASCADE,
    link_generation INTEGER NOT NULL,
    account         TEXT    NOT NULL,
    decisions       TEXT    NOT NULL,               -- JSON list of Decision (§3.2)
    side_effects    TEXT    NOT NULL,               -- JSON (precision confirmation, asymmetry, recompute)
    created_at      TEXT    NOT NULL
);
```

**S5: `observation_sync_narrowing`** (per-field narrowing intents, V8, §3.3(d)):

```sql
CREATE TABLE observation_sync_narrowing (
    observation_id           INTEGER NOT NULL REFERENCES observations(id) ON DELETE CASCADE,
    field                    TEXT    NOT NULL CHECK (field IN ('visibility', 'location_public',
                                                               'spore_data_visibility', 'is_draft')),
    intent_value             TEXT,               -- the narrower local value the user recorded
    acknowledged_cloud_value TEXT,               -- what a landed narrowing left in the cloud
    state                    TEXT    NOT NULL CHECK (state IN ('pending', 'landed', 'stopped', 'superseded')),
    recorded_at              TEXT    NOT NULL,
    PRIMARY KEY (observation_id, field)
);
```

Backfill: a live `visibility` intent in `observation_sync_intents` whose
values are narrower than the baseline becomes one row per narrower field
(`pending`).

### 10.3 What becomes obsolete

| Item | Replaced by | Removed in |
|---|---|---|
| `observation_sync_reviews.review_generation` | `review_id` | S3 (the rebuild) |
| the `images` / `measurements` arrays of the observation snapshot | `child_sync_baselines` | S3 |
| `observations.sync_child_pending` (a counter) | `observation_sync_child_ops` and `observation_sync_pending_jobs` | S4 (column kept, unread, until S6; SQLite cannot drop it cheaply on old profiles) |
| `observations.mosaic_signature` as the mosaic's "done" mark | the `mosaic` pending job's `input_digest` | S4 (kept for the fast path until then) |
| the plan dict's persisted shape (`shown_reviews`, `explicit_resolution`) | `observation_sync_tokens` | S5 |
| the `visibility` intent as a narrowing record | `observation_sync_narrowing` | S5 |

### 10.4 Round trip, rollback and tests

- Tests: a fresh database; a copy of a real-profile shape built from
  synthetic data (linked observations with photo and measurement
  baselines, reviews of fields, `*`, `images` and `measurements`, an
  outstanding D3 resolution attempt, an unbound seed); the migration run
  twice (idempotent); an exception injected between the steps (nothing
  changes). Assertions: every review kept with a unique, increasing id;
  every child baseline element present once in `child_sync_baselines` and
  equal to the old element; the observation snapshots otherwise unchanged;
  the old attempt rewritten as `Automatic`.
- On the owner's database: a copy first (release condition 4, §7), then
  the real migration after the app's own pre-upgrade backup.
- Rollback: forward-only, as the D3 and B2 migrations are. An older build
  does not read the new tables or the shortened snapshots (owner decision:
  no downgrade compatibility for the single desktop user, audit §0); going
  back means restoring the pre-upgrade backup. The migration's report
  (counts per table, skipped elements) is written to the log.

### 10.5 R2c: per-row records and the sync lock (owner decisions 2026-12-22)

Approved by the owner on 2026-12-22 (§11.7 item 9). Three whole-observation
records become per-row records; nothing else in the schema changes. They are
created by `ensure_observation_sync_state_schema` after the S4 tables, each
in its own savepoint (`r2c_kept_local`, `r2c_removal_intents`,
`r2c_photo_signatures`, in that order), and each converted once by the
startup migration, marked in `observation_sync_meta` (`r2c_kept_local_rows`,
`r2c_removal_intents`, `r2c_photo_media_signatures`). The startup migration
is the only entry point: a sync refuses a database without these markers
(§11.7 item 10 (2); the self-healing first-use path that used to convert on
first use is deleted).
Every connection the app opens has `PRAGMA foreign_keys = ON`
(`database.schema.get_connection`), so the cascades below are enforced.
Both images and measurements are `AUTOINCREMENT` tables: a deleted row's id
is never handed out again, so a record keyed by a local id cannot fall on a
new row.

**(a) "Keep only on this device", one record per local row.**

```sql
CREATE TABLE IF NOT EXISTS sync_kept_local_photos (
    image_id    INTEGER PRIMARY KEY REFERENCES images(id) ON DELETE CASCADE,
    entry       TEXT    NOT NULL,   -- JSON: the accepted-asymmetry entry recorded with the choice
                                    -- (side, kind, local_id, fingerprint, accepted_at, choice)
    recorded_at TEXT    NOT NULL
);
CREATE TABLE IF NOT EXISTS sync_kept_local_measurements (
    measurement_id INTEGER PRIMARY KEY REFERENCES spore_measurements(id) ON DELETE CASCADE,
    entry          TEXT    NOT NULL,   -- as above, plus owning_local_image_id
    recorded_at    TEXT    NOT NULL
);
```

The record lives with the local row: a move to another observation, an
unlink or deletion of the source observation, and an account reset leave
it; deleting the row deletes it (cascade). It ends only by a later choice
for that row (upload in any observation's comparison) or a link installed
on the row (two `AFTER UPDATE OF cloud_id` triggers,
`sync_kept_local_photo_ends_on_link` and `sync_kept_local_measurement_ends_on_link`,
delete the record when any writer installs a non-empty link; R2c round 1
item 12). The observation baseline's `accepted_asymmetry` keeps only the
`cloud_only_*` entries (they name a cloud row of that observation); the
comparison reads the `local_only_*` entries from these tables.
Conversion: every `local_only_images` / `local_only_measurements` entry of
every observation baseline whose local row exists and has no `cloud_id`
becomes a record (an id named twice keeps the newest `accepted_at`); the
entries are removed from the baseline documents without a new baseline
revision (the loader returns the same keep set).

**(b) Whose intent a queued photo removal carries.**

```sql
ALTER TABLE image_tombstones ADD COLUMN intent TEXT NOT NULL DEFAULT 'unknown'
    CHECK (intent IN ('local', 'observed', 'unknown'));
```

`local`: the user removed the photo, or its cloud copy, or moved it to
another observation here (written by `ImageDB.delete_image`,
`queue_image_tombstones_for_local_images`, the move); sent. `observed`: this
desktop recorded a removal it read in the cloud (`_record_remote_image_tombstones`);
written with `delete_synced_at` set, never sent. A later local removal of
the same cloud row makes the record `local` and pending again. `unknown`:
a pending record an older build wrote whose shape does not say whose it
is (also the default a row written by an older build gets). It is never
sent: the conversion completes it, and the sender completes one met later
without a write (§11.7 item 10 (1)).
Conversion (once, from the `c46cee9` state and from branch states):
`local_image_id` set → `local`; a cloud storage key in
`deleted_storage_path` (not a local path, not the record's own file paths)
→ `observed`, and completed if pending (only the observed-removal writer
stores a cloud key); a local file path in `deleted_storage_path` (a local
deletion or a move, both of which store the file path) → `local`; an empty
`deleted_storage_path` (a cloud-copy removal, a file-less moved photo and
an observed removal of a cloud row without a storage key all look alike)
→ `unknown`, completed. Completed records take the same rule (their intent is only
read when a later removal reuses the record). `reclassify_observed_remote_removals`
and its marker go: the conversion replaces it.

**(c) The local media signature per photo.**

```sql
CREATE TABLE IF NOT EXISTS sync_photo_media_signatures (
    image_id       INTEGER PRIMARY KEY,   -- images.id; no foreign key: the entry of a
                                          -- removed photo stays until its observation's
                                          -- media is acknowledged, so the removal reads
                                          -- as a change (as the observation signature did)
    observation_id INTEGER NOT NULL REFERENCES observations(id) ON DELETE CASCADE,
                                          -- the observation it was acknowledged under
    entry          TEXT    NOT NULL,      -- JSON: {"render_version", "image": <the photo's
                                          -- signature entry>, "measurements": [<its
                                          -- measurements' entries>]}
    stored_at      TEXT    NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_sync_photo_media_signatures_observation
    ON sync_photo_media_signatures(observation_id);
```

An observation's signature (the payload the fast paths compare) is
assembled from the entries acknowledged under it; an observation with
photos and no entry has none (full preparation, as before), one with
neither has the empty signature. A push acknowledges each photo it
completed, with the entry read **before** its bytes were prepared (a file
replaced during the push reads as a change next time); a photo held,
reviewed, failed or left out of the byte pass keeps its previous entry.
A moved photo's entry is under its old observation, so both read as
changed. Apply forgets only the entries of photos chosen from this device;
an unlink or account reset forgets the observation's entries.
Conversion: every `sporely_cloud_local_media_sig_obs_<id>` setting of an
existing observation is split into per-photo entries (each measurement
entry goes with the photo its `image_id` names; a photo id named by two
observations' signatures keeps the entry of the observation it belongs to
now) and the setting is deleted; a signature of a missing observation is
dropped.

**(d) No table for the lock.** The sync lock (§11.8 R2c) is an operating
system file lock on `<database file>.sync-lock`, not a SQLite lease: the
operating system releases it when the process ends, so a crash leaves no
stale lease to expire, it never holds a SQLite write transaction open for
the length of a sync (the UI keeps writing), and it excludes a second app
instance on the same profile as well as a second thread of this one.

**Tests** (`tests/test_sync_r2c_migration.py`): from a `c46cee9`-shaped
database and from an R2a-shaped one, with `foreign_keys = ON` after each
step (inserts that must pass and that must fail: a keep record of a missing
row, a signature of a missing observation, an intent outside the CHECK);
the conversion run twice (idempotent); an exception injected inside it
(nothing changes); every old record's classification, including the
round-2 item 2 cases (a moved file-less photo's removal, an observed
removal whose local image survived).

### 10.6 R5: the measurement deletion queue (owner decision 2026-12-23, §11.7 item 14 C)

Approved by the owner on 2026-12-23. One new table, created by
`ensure_observation_sync_state_schema` in its own savepoint
(`r5_measurement_tombstones`). It starts empty: nothing is converted and no
marker is needed (a deletion made before the table existed is never sent).

```sql
CREATE TABLE IF NOT EXISTS measurement_tombstones (
    id                     INTEGER PRIMARY KEY AUTOINCREMENT,
    observation_id         INTEGER NOT NULL REFERENCES observations(id) ON DELETE CASCADE,
    deleted_cloud_id       TEXT    UNIQUE,      -- spore_measurements.id in the cloud; NULL when the
                                                -- row had no link yet (its create may be unanswered)
    sync_key               TEXT    UNIQUE,      -- the deleted row's key: names the cloud row of an
                                                -- unanswered create
    deleted_image_cloud_id TEXT    NOT NULL,    -- the cloud photo it sat on: the send is pinned to it
    intent                 TEXT    NOT NULL CHECK (intent IN ('local')),
                                                -- whose deletion it is, stated by every writer; only
                                                -- the user's own is ever recorded
    deleted_at             TEXT    NOT NULL,
    CHECK (deleted_cloud_id IS NOT NULL OR sync_key IS NOT NULL)
);
CREATE INDEX IF NOT EXISTS idx_measurement_tombstones_observation
    ON measurement_tombstones(observation_id);
```

*Written* only by the two model functions that carry out a user's own
deletion, in the transaction that deletes the local row:
`MeasurementDB.delete_measurement` and
`MeasurementDB.replace_calibration_measurement` (the old scale bar). Only for
a measurement of a linked observation on a photo with a cloud row that is not
kept only on this device.

| Local event | Cloud deletion queued? |
|---|---|
| the user deletes a measurement | yes |
| the scale bar is set again (the old bar is replaced) | yes, for the old bar |
| rescale, recalibration, crop, a changed category | no: the row is edited in place (a PATCH) |
| the user deletes a photo | no: the photo's own removal hides its measurements, and a restore on the web brings both back; an entry queued earlier stays |
| the user deletes an observation | no: its own delete intent takes the children (`ON DELETE CASCADE` on the server); queued entries go with the local row |
| a photo is moved to another observation, or republished | no: its measurements become new rows with new keys |
| a pull, an observed cloud removal, an unlink, an account reset, an import, a restore | no; an unlink or reset drops the queued entries, a restored backup starts with an empty queue |

*Ends* in the commit that acknowledges the deletion, when the cloud
observation no longer holds the row (gone, or moved away with its photo), or
when the user chooses in the dialog to keep or download the cloud copy.
Policy: full backup keeps the table, a restore empties it; portable export
strips it; no import writes it.

## 11. Re-scope after S4b (proposal)

Proposal of 2026-12-20, revised after a Codex plan challenge (§11.5).
Status: approved 2026-12-20 (§11.7); R1, R4, R2a, R2c and R2b (parts 1 and 2) done (R2c owner decisions recorded in §11.7 item 10; §11.8); R3 next. The
owner paused the redesign on 2026-12-20: Codex found 19 and then 18 P1s in S4b,
and the branch grows. This section measures why, and proposes the
smallest remaining path to a releasable desktop, with option B deployed
first and required.

### 11.1 Where the lines went

Measured with `git diff --numstat` over `utils/` and `database/`:

| Range | Added | Removed | Net |
|---|---|---|---|
| `c46cee9` (main) → `8609c75` (the D3 release candidate the redesign starts from) | 6,912 | 2,064 | +4,848 |
| `8609c75` → `6e79e99` (S0–S4b) | 5,756 | 2,328 | +3,428 |
| total, main → branch head | 12,298 | 4,022 | +8,276 |

So about 60 % of the branch's growth over main is the D3 release candidate
(the `save_observation` client, attempts, the create marker), which the
redesign kept by design. The redesign's own growth (+3,428) has two causes:

1. **The deletions are back-loaded.** Most of §4's removals belong to S5,
   which has not started. The S5 deletion targets of §4 measure 3,152 lines
   of function bodies at `6e79e99` (AST count; `_resolve_conflict_plan_linked`
   alone is 973), plus most of the rest of `conflict_plan.py` (1,876 lines).
2. **The new modules are about twice the estimate.** §4 estimated 1,600
   added lines; `reconcile_child.py` (841), `child_identity.py` additions,
   `sync_writer.py` (425), `compare.py` (335), `jobs.py` (269),
   `disclosure.py` (190), `photo_decision.py` (189), `child_writer.py`
   (138), `measurement_decision.py` (64) and `observation_sync_state.py`
   (+1,041) already exceed 3,400, before the planner, token and executor.

### 11.2 What exists only because the server lacks child versions (option A')

Measured on `6e79e99`. The A'-only code is small:

| Code | Lines | What it does |
|---|---|---|
| `reconcile_child._precondition`, the `updated_at` branch | 4 | pins a photo write to its `updated_at` |
| `reconcile_child._deliver`, the "first delivery, only an unversioned column moved" branch (re-authorize against the new read, send once more) | ~28 | exists because `updated_at` moves on every Worker key write and on the `media_version` cascade a visibility save runs over every photo (`20261214120000` `_media_bump_child_images_on_obs`); under B those leave the version alone |
| `reconcile_child.settle_outstanding`, the "unversioned, old values" uncertain branch | ~8 | an unanswered photo PATCH under A' whose row shows the old values is held as uncertain |
| `SporelyCloudClient._observation_image_select_columns` / `_spore_measurement_select_columns` / `_read_*_rows`: the `row_version`-unsupported fallbacks and `_MISSING_ROW_VERSION_COLUMN_PATTERN` | ~15 | reads without the column |
| the implicit measurement hold (an empty precondition: measurements have no `updated_at`) | 0 extra | under A' **every measurement write is held**; measurement edits never sync |
| tests: `test_without_a_row_version_an_unsettled_answer_is_uncertain_and_held`, `test_a_row_read_without_version_or_timestamp_is_never_written`, `test_without_a_row_version_a_dropped_request_is_uncertain_not_resent` (`tests/test_sync_s4_child_ops.py`) | 45 | |

About **55 production lines and 3 tests (45 lines)**, of which the uncertain settlement stays under B for writes of unversioned columns only (a measurement PATCH carrying only `image_key`/`thumb_key`, a photo attachment: D6 does not version them, so a lost answer followed by a revert looks like non-delivery), so B deletes roughly 20–50 lines. The S4a round-3 P2 "an anchor
promotion's reservation moves `updated_at`" exists only under A' too.

Conclusion: **option A' is not why S4b does not converge.** B matters for
three other reasons: (1) under A' measurement edits never sync at all; (2)
"version unchanged" is the only proof that a lost write did not land
(without it every lost PATCH is held for the user); (3) the
`get_observation_child_inventory` RPC, which is in the same migration, is
the only coherent read (§2), and **no desktop code calls it yet**
(`git grep child_inventory -- utils` finds nothing): the jobs read local
SQLite (S4b round 1 item 17), `Converge` and refinement are not built.

### 11.3 The other complexity sources, essential or accidental

The 44 S4b findings (round 1: 22, round 2: 22; `1.4` is round 1 item 4)
cluster as follows; the "open" count is after the fixes in `1850662`, `5fdd78d`, `a19f566`.

| Source | Findings (round.item) | Essential to an invariant? |
|---|---|---|
| **Widening hold as a split save**: the first save withholds the widening units, a second save in the same sync sends them (`_send_held_widening`, `children_done`, `only_units`, `_mosaic_inputs_unsent`), plus pending-job bookkeeping recorded at every acknowledgement path (`record_jobs_owed`, owed-by-default backfill, rebinding on link) | 1.1, 1.2, 1.3, 1.4, 1.10, 1.18, 1.19, 1.20, 1.21, 2.14, 2.15, 2.16, 2.17, 2.18, 2.21 (15; 6 open) | V8's ordering is essential; the split save and the recorded-owed bookkeeping are accidental. Each acknowledgement path that forgets to record a job is a finding (1.10, 2.16), and each way the second save differs from the first is one (1.1, 2.18). |
| **Two child pipelines**: the pull's legacy bulk import (`_import_remote_measurements_for_observation` 434 lines, `_apply_remote_images_to_local` 224, `_sync_existing_remote_image_to_local` 129, the materializer 423) with per-row checks bolted on, beside the push's per-row reconciler; the observation snapshot still carries bulk child baselines (`held_child_rows`, `_store_child_parts`) beside `child_sync_baselines` | 1.6, 1.7, 1.8, 1.9, 1.12, 2.4, 2.8, 2.9, 2.19, 2.20 (10; 3 open) | Accidental. V5 ("rows, not passes") is what the invariant asks for; the pull never got it. |
| **Observation-wide byte passes**: upload before the photo's decision, the anchor pass, the global tombstone queue, EXIF, order normalization, the media signature | 1.22, 2.1, 2.2, 2.3, 2.5, 2.6, 2.7 (7; 6 open) | Accidental (§1.2 item 2, still present). |
| **The legacy resolver and its bridges** (`resolution_scope`, `local_metadata_chosen`, `resolution_photos`, `_hook_authority`, `chosen_local`, `RESOLUTION` authority on child operations, the gate's automatic plan) | 1.4 (part), 2.10, 2.11, 2.12, 2.14 (part); S4b step 1 items 3, 4 | Accidental: bridges kept the old resolver working until S5. Each bridge is a seam where an authority leaks or is missing. |
| **The narrowing marker** (`NARROWING_SAVED` on the visibility review; the privacy hold compares local against the *baseline*, which a landed narrowing under review does not move) | 1.5, 2.13 (2; 2 open) | The hold is essential (V8); comparing against the baseline plus a marker is accidental. |
| **Child creates on records** | 1.13, 1.14, 1.15, 1.16 (4; 1 open) | Essential (a lost INSERT is the one case B does not settle). |
| **Unversioned media keys** | 1.11, 2.22 (fixed) | Essential, small, B-independent. |

Essential and kept: the write boundary (V1), the comparator (V6), review
ids and per-row child baselines (S3), per-row decisions and version-pinned
child operation records (S4a), create records, the D3 save wire.

### 11.4 Proposal

**Principles.** (a) B is deployed to production before the desktop
release and the desktop requires it; no A' code path. (b) One per-row
child reconciler serves push, pull and Download from Cloud, from one
coherent read. (c) A resolution writes nothing to the cloud: it is a
local rebase, and every cloud write is ordinary sync's. (d) Owed derived
work is derived (a digest mismatch), not recorded at every path. (e) The
hold on child writes compares local disclosure with the cloud row just
read, not with the baseline plus a marker; the narrowing *send* keeps its
recorded per-unit intent and outcome.

#### R0 (server, owner-gated production operation): deploy D6 option B

Before any desktop stage is released (desktop stages can proceed in
parallel on the isolated stack). Compatibility with deployed clients, read
against the migration (`sporely-web` `20261218120000_child_row_version.sql`)
and the code:

- **Additive only.** Two `bigint NOT NULL DEFAULT 1` columns (constant
  default: no table rewrite), two `BEFORE` triggers that always overwrite
  `row_version`, one `SECURITY DEFINER` read RPC (with its own new `EXECUTE`
  grant to `authenticated`). No table grant, policy, RLS, view or existing
  function changes.
- **Writes that could now fail: none found.** The trigger never raises; a
  supplied `row_version` is overwritten. The triggers that sort after it
  (`zzy_media_key_retirement_guard`, `zzz_sync_identity_guard_*`) compare
  named columns (`_sync_identity_guard`: `sync_key`, `desktop_id`). The one
  whole-row comparison on these tables, the banned-writer guard
  (`20261125233000` line 65), runs only for a banned caller, before the
  version trigger, and already excludes `row_version` for tombstones.
  `SELECT * INTO v_img` (`20261126120000` lines 818, 987) reads a
  `%ROWTYPE`, which gains the column. Community views list their columns
  explicitly, so non-owners see no new column.
- **Web 0.8.0**: child writes build explicit payloads (`images.js`
  inserts and updates, `find_detail.js` soft delete); it never echoes a
  read row back. S0's wire check ran released web child PATCHes with and
  without the migration: identical.
- **Old Android builds**: direct PATCH/POST with explicit fields under
  unchanged RLS and table grants: expected unaffected; their writes move the
  version as a side effect, which is the point. S0 recorded no installed
  Android run: replay an old Android queued child write on the isolated
  stack before production.
- **Desktop v1.0.1**: wire-checked in S0 (pull, photo edit, quiet sync):
  identical. **Desktop `c46cee9` (main) was not wire-checked.** Its photo
  reads use the explicit `_OBSERVATION_IMAGE_SELECT_COLUMNS` (no
  `row_version`); its `select=*` child reads (the existing-row read before a
  photo PATCH, `cloud_sync.py:9667` at `c46cee9`, and measurement adoption
  and recovery, `child_identity.py:224`) are compared by named field lists;
  `v1.0.1..c46cee9` changes no child read or compare path (B2 adds guards
  and `sync_owned` flags). Expected identical; run the S0 wire check against
  `c46cee9`, including a measurement adoption, before production.
- **D1 `save_observation`**: its trigger fingerprint is checked once, at its
  own install (`20261214120000` lines ~1870–1895), not at run time, so a new
  trigger on `observation_images` cannot disable it. Its child cascade bumps
  only `media_version`, which is unversioned: an observation save does not
  move photo versions.
- **Risks, concretely**: (1) `ADD COLUMN` takes `ACCESS EXCLUSIVE` on both
  tables; the migration sets `lock_timeout = 5s` and fails rather than
  queueing image traffic: retry in a quiet window. (2) PostgREST's schema
  cache must reload before a B-requiring desktop reads the column (the new
  desktop treats a missing column as "cloud not ready", R1). (3) A logical
  reload restarts every version at 1 (documented in the migration); a
  desktop baseline at version N then sees a mismatch and re-reads, which is
  safe, but "version unchanged proves not landed" assumes one uninterrupted
  row history: a restore must be followed by a desktop rebaseline (stated
  limit). (4) The pgTAP gate runs only with `npm run test:db` (no database
  CI job): run it on the exact migration revision, D1's updated trigger
  fingerprint and the inventory permission checks included, before deploy.

Verdict: **no incompatibility found with any deployed client**; deploy as
a gated operation: confirm D4a is the installed state of the target,
backup, preflight (`lock_timeout`, column absence), the `c46cee9` and old
Android wire checks, exact-revision pgTAP, and a post-deploy smoke read
(`row_version` present; the RPC returns NULL for a foreign id).

#### Desktop stages

Order R1, R4, R2a, R2b, R3, R5: the resolver goes first (R4), so the
largest deletion lands early and the row reconciler (R2) has no legacy
resolver callers or bridges to keep working. Each stage keeps every outcome
test green, lists its deletions with a `git grep -w` showing zero
references, and ends with a Codex review. Estimates are production lines
in `utils/` + `database/`, ±30 %; each stage records its measured diff
stat.

| Stage | Change | Deletion targets (zero references after) | Net (est.) | Enforces |
|---|---|---|---|---|
| **R1. B required** | A missing child `row_version` or inventory RPC is "cloud not ready": child writes and every decision that needs the inventory refuse; observation fields still sync. Every child content write pins `row_version`. The inventory RPC gets a client reader (`SporelyCloudClient.get_observation_child_inventory`) registered in the transport's read-RPC set and on the pull-only read allow-list, and a double in the shared PostgREST fake (NULL, `complete: false`, oversized). The child operation record persists the account (S4a round 3). The uncertain settlement stays for creates and for writes of unversioned columns (key-only measurement PATCH, photo attachment). | the `updated_at` branch of `_precondition`; `_observation_image_row_version_unsupported`, `_spore_measurement_row_version_unsupported`, `_MISSING_ROW_VERSION_COLUMN_PATTERN`; the three A' tests; `_deliver`'s first-delivery re-authorize branch, unless a test shows a B case for it (under B it can fire only for a moved storage key, which should be a review) | ~0 (−40, +60) | V1, V4 (pins) |
| **R4. Resolution as a local rebase** | See "R4 in detail" below. The dialog and presets build decisions from one inventory read; Apply is one committer transaction with no network that rebases the decided units' baselines onto the shown cloud rows, applies cloud-side choices locally, records intents for local-side choices, and ends the decided reviews; then it starts an ordinary sync of the observation. | `_resolve_conflict_plan_linked` (973), `_resolve_conflict_plan`, `_resolve_conflict_preset` (replaced by preset builders), `_push_resolution_media`, `_restore_local_presentation`, `_narrow_resolution_first`, `_narrow_visibility_under_review`, the automatic branch of `finalize_sync_candidates`, `_build_plan_from_automatic_decisions`, `_copies_identical`, `_unlinked_copies_identical`, `_acknowledge_identical_copies`; in `conflict_plan.py` (1,876) everything except the identity-proof validation and the asymmetry builder; `save_resolution`, `resolution_classification`, `_resolution_state`, `narrow_resolution_visibility`, `_reviews_recorded_since`, `_open_review_units`; `resolution_scope`, `outside_resolution_scope`, `_Scope`, `_shown_for`, `shown_reviews`, `fresh_review_units`, `automatic_review_units`, `_note_own_reviews`, `attempt_shown_reviews`, `_attempt_fresh_units`, `in_resolution_scope`, `local_metadata_chosen`, `resolution_photos`, `_hook_authority`, the `chosen_local` parameters, the `RESOLUTION` authority of child operations, `observation_sync_tokens` | −2,500 to −3,000 (gross −3,000 to −3,500: the measured 3,152 lines of §4 targets overlap `conflict_plan.py` by ~960 and include partial functions; the remaining ~900 lines of that module mostly go too; +500) | V4, V3 |
| **R2a. One child reconciler (rows)** | Per observation: one inventory read; each photo and measurement row (local, child baseline, cloud) gets one decision: none, send (PATCH pinned to the read's version), apply (local commit with its baseline at that version, decided inside the commit transaction against the current local row, its parent and its baseline), review, create, tombstone (PATCH `deleted_at` pinned to version and parent), restore, insert-local (a cloud-only row). Push, pull and Download from Cloud (apply and insert-local only) call it. Child baselines are written only by per-row commits; the observation snapshot carries no child parts. Tombstones reuse the record the local deletion already writes before removing the image (`database/models.py:4022`), read per observation; an observation with a queued tombstone is selected by the quiet sync. A landed create installs its link and baseline in the commit that consumes its record. A link installation checks the reviews of both the local and the cloud unit in its transaction. Each row reports its own outcome (a held photo does not stop other rows). | `_import_remote_measurements_for_observation` (434), `_apply_remote_images_to_local` (224), `_sync_existing_remote_image_to_local` (129), `_apply_remote_image_metadata_only_to_local`, `reconcile_cloud_photos`, `held_child_rows`, `_store_child_parts` and the child half of `_store_remote_snapshot`, `_push_pending_image_tombstones` (114) and the global queue drain, `_push_measurements_for_observation` (209), `_push_linked_photos_without_new_bytes`; legacy paths `photo.tombstone`, `measurement.delete_for_photo` | −1,000 (−1,600, +600) | V5, V3, V4, V6 |
| **R2b. One child reconciler (bytes)** | Bytes are part of the photo's decision: an upload (key reservation, derivatives, original, attach) is authorized as that photo's operation before any reservation; a download stages the file and installs it under `sync_pending_file_installs`, rechecking the row, its reviews, the privacy hold and the old file's generation at install; EXIF is a per-row patch; metadata-only anchors are rows the reconciler creates or patches like any photo, and an anchor failure is that row's failed outcome; the per-photo byte state (storage key, local file generation) lives in the photo's child baseline. | the observation-wide body of `_push_images_for_observation` (861 lines today), `materialize_cloud_media_for_observation` (423, becomes per-row download), `_ensure_metadata_anchors_for_public_spore_observation` and the anchor retirement pass, `_backfill_missing_exif_on_cloud_images` (116), the pull's gallery order normalization and `_assign_downloaded_image_order` (a new row gets a free position on insert), the observation media signature as a sync decision; legacy paths `photo.anchor_metadata`, `photo.upload_rollback` (a failed upload keeps its row) | −700 (−1,300, +600) | V5, V2 (file installs), V3 |
| **R3. Derived jobs, one save** | See "R3 in detail" below. Order of one sync: narrowing; child operations; jobs; one `save_observation`. Owed = the digest of the job's current inputs differs from its acknowledged output digest (absence = owed). Widening units are dropped from the save, in its authorization transaction and at every delivery of a waiting attempt, unless every disclosure job is acknowledged for the inputs the observation will have after the save and nothing local is unsent. No second save. | `_send_held_widening`, `_hold_widening`'s `children_done`/`only_units`, `_mosaic_inputs_unsent`, `record_jobs_owed` and its call sites, the owed-by-default backfill and relink rebinding, `_reconcile_missing_spore_summaries` (181), the mosaic backfill path, `NARROWING_SAVED`, `_audience_narrowing_landed` (the hold), the planned `observation_sync_narrowing` table (§10.2, not built) | −300 (−600, +300) | V8, V5 |
| **R5. Closeout** (was S6) | committer exclusivity (V2 AST test), the remaining `legacy_ticket` entries, contract text in both repositories, the final Codex challenge | remaining `LEGACY_PATHS` entries | −200 | V1, V2 |

Total about −4,700 to −5,200 from `6e79e99`: roughly −1,500 from `8609c75`
and +3,300 from main (the D3 wire). §4's −3,300 from `8609c75` is not
reached; the per-row operation records, review ids and create records cost
more than §4 estimated and are kept.

**R4 in detail.**
- *Read and show.* The dialog reads the inventory once; the decisions
  carry the shown cloud rows with their versions, the shown local rows'
  edit sequence, the observation baseline revision and the ids of **every**
  review covering each decided unit (the row's own, collective `images` /
  `measurements`, `*`).
- *Apply* (one `IMMEDIATE` transaction, `commit_sync_result`): refuse
  unless the covering review set of each decided unit is exactly the shown
  set (a new collective or `*` review refuses it), the baseline revision,
  link generation and local edit sequence are unchanged, and no attempt or
  child operation is outstanding on a decided unit. Then: each decided
  unit's baseline becomes the shown cloud value at the shown version; a
  cloud-side choice also writes the shown value locally (a cloud-only row is
  inserted; its bytes come from the next sync) and ends that unit's intent;
  a local-side choice records (or keeps) the unit's intent, so the row stays
  pending if the app stops before the sync; a local-side narrowing records a
  narrowing intent even without an earlier edit; dependent pairs (identity
  with assessment, point with geography) are one decision group, and a
  cloud-side dependent with a local-side dependency is recorded as a
  restatement the ordinary save carries (today's `restate`, test
  `test_a_restated_cloud_dependent_is_carried_by_the_save`); the decided
  reviews end; a collective or `*` review whose rows are not all decided is
  kept whole (no refinement read). A chosen statistics recompute runs
  locally in the same commit, only when every measurement row is decided.
- *Send.* Apply starts an ordinary sync of the observation. A local-side
  unit then has `cloud = baseline ≠ local` and is sent through the ordinary
  writer, pinned to the version it reads; if the cloud content changed
  since the dialog read, both sides differ and the row is reviewed again.
  Undecided units keep their reviews, so the lock (V3) holds them even
  though no three-way difference is left.
- *Limits, stated.* (1) The review ends at Apply, not at the cloud's
  acknowledgement of the local-side value: this changes the contract's
  review rule ("only the acknowledgement of the user's resolution ends a
  review", `docs/supabase-sync-contract.md` near line 1147) and needs the
  owner's decision. (2) Classification is by value (D3 sends with the
  version of the current read): a cloud change that returns to the shown
  value before the sync (A → C → A) is not seen, exactly as for an ordinary
  local edit today. Pinning the send to the shown version instead needs a
  persisted pending decision, which is what R4 removes; not proposed.

**R3 in detail.**
- *Jobs.* The mosaic, the spore summaries and cover keys read their inputs
  from the inventory taken after the child operations, plus the local
  source-file generation of every photo the renderer reads. Before a job
  mutates an output it clears that output's acknowledged digest in its
  start transaction, which also checks locks and the privacy hold (each job
  separately). After writing it reads back what is served (every mosaic
  version of the observation and its tiles, the summary rows; these tables
  are not in the inventory) and stores the digest only when the served
  output matches: older mosaic versions showing removed inputs retired; a
  missing summary table is not an acknowledgement.
- *Widening.* A widening unit is sent only when, in the save's
  authorization transaction and again at each delivery of a waiting
  attempt: every disclosure job's acknowledged digest equals the digest of
  the inputs the observation will have **after** the save (the intended
  disclosure values); the local disclosure inputs equal the cloud's
  (compare.py, rows eligible for sync only, so an unselected slide does not
  hold it); no child operation is outstanding and no removal intent is
  queued; and the inventory read was complete. Otherwise the widening units
  are dropped, keep their intents, and the row stays pending; the next sync
  sends them. A failed or refused save never ends an intent it did not
  acknowledge.
- *Privacy hold.* A child write or a job waits while the local audience,
  Public GPS or spore-data visibility is narrower than the cloud row read in
  this sync (or the read failed). The narrowing itself is sent from the
  recorded per-unit intent as today (audience and Public GPS share the
  `visibility` unit; spore-data visibility has its own), with its
  landed/stopped outcome, so a stopped or landed narrowing is not resent and
  a web re-widening after it lands reads as a cloud change (applied, or a
  review that holds child writes).

**R3: owner decision 5, how older public mosaics are retired (worked out
2026-12-22; read from `sporely-web` `origin/main` `3a1cdd8`, not from
production).**

*What is served today.* `spore_measurement_mosaics` has one row per
(observation, version), where the version is the desktop's
`MOSAIC_PIPELINE_VERSION` (now 4). A rebuild at the same version rewrites
that row, rotates its content-addressed key and deletes the old object
(`spore_mosaic.py`). Three things are never retired:
- (a) rows and objects of earlier pipeline versions. The projections choose
  the latest (`version DESC, id DESC`), except
  `get_observation_spore_mosaic`, which takes the latest `updated_at`; the
  Worker's `/mm/<id>` authorizes any row by its id
  (`media_authorize_mosaic_delivery`);
- (b) the **current** row when the last public measurement goes, or the
  spore data stops being public: the job stays owed for ever
  (`jobs._delivered_mosaic_exists`), which also holds a widening;
- (c) tiles of measurements that left the mosaic but still exist. The
  public points join tiles by measurement only, whatever mosaic they name
  (`private.public_observation_spore_point_rows`), so such a point can show
  a rectangle of another atlas.

The committed Worker configuration stores media in the legacy bucket
(`MEDIA_STORAGE_MODE = "legacy"`), and `get_public_observation` still
returns the raw `https://media.sporely.no/<storage_key>` URL, which passes
no authorization. Only deleting the object ends that.

| | (i) the desktop deletes rows and objects | (ii) a server rule serves only the current version |
|---|---|---|
| sporely-py | the mosaic job ends by reading every mosaic row of the observation. Other versions: delete the object, then the row (its tiles cascade). No inputs, or spore data not public: the same for every row. Tiles of the kept mosaic for measurements no longer in it are deleted. A second read verifies, then the job is acknowledged | nothing for (a). (b) and (c) still need the desktop, or a further server rule that decides "no public measurement left" |
| sporely-web | nothing | one migration replacing `media_authorize_mosaic_delivery` (deny `superseded`, sketch below), `get_observation_spore_mosaic` (`ORDER BY version DESC, id DESC`) and the tile join of `private.public_observation_spore_point_rows` (tiles of the latest mosaic only), with their pgTAP tests. No Worker code: `/mm/` already asks the function |
| permissions, RLS | none new: the owner `DELETE` policies on both tables exist and are used by the job's tile rewrite and failed-reservation cleanup; the Worker's `DELETE /upload/<key>` accepts the caller's own prefix and keeps the quota ledger. The sync-client, sync-brake and banned-writer triggers cover `DELETE` | no grant or policy change; three `SECURITY DEFINER` / `STABLE` functions are replaced, so grants and `search_path` must be restated |
| failure modes | object deleted, row not (crash, timeout): the row keeps the key, the job stays owed and the next sync repeats it (a deleted object is a 404, taken as done); until then an old version, or an emptied observation, answers 404. Row first would leave an object no row names: not done. Offline: nothing changes until the next media sync. A copy cached by a browser or CDN outlives the deletion (keys are served `immutable`; whether the custom domain caches them is not verified) | the old object stays stored, counted in the quota, and readable at its raw URL. A new row becomes "current" at its reservation, before its object is stored, so the old mosaic is hidden while the new one is missing if the upload fails |
| old web, Android | the latest mosaic as before; none left: no mosaic, which they already handle (most observations have none) | the same for (a); unchanged for (b) |
| old desktop (`c46cee9`, v1.0.1) | unchanged signature and no remote row: rebuilds its own version. Only a second desktop would do this | unaffected; its row is ignored while a newer version exists |
| work | about +80 lines in `spore_mosaic.py` / `jobs.py`, less the `_delivered_mosaic_exists` special case, and tests against the PostgREST and Worker doubles; one check on the isolated stack that the row delete cascades under RLS | one migration (three functions restated, about 250 lines), pgTAP, preflight and a production runbook, and most of (i) for (b) and (c) |
| production migration | **no** | **yes** |

Sketch of the rule in (ii), after `invalid_storage_namespace`:

```sql
IF EXISTS (SELECT 1 FROM public.spore_measurement_mosaics n
            WHERE n.observation_id = r.observation_id
              AND (n.version, n.id) > (r.version, r.id)) THEN
  allowed := false; storage_key := NULL; cache_class := 'deny'; reason := 'superseded';
  RETURN NEXT; RETURN;
END IF;   -- (r also selects m.observation_id and m.version)
```

**Recommendation: (i).** It is the only one that removes the bytes, it
covers the emptied and narrowed observation (b), which (ii) cannot, and it
needs no production migration. (ii) adds nothing for one desktop once (i)
runs; it can follow as hardening if a second desktop user appears.

*Measurements kept only on this device* (decision 8 (a)). The mosaic already
leaves them out: its eligible rows need a cloud id
(`_load_spore_mosaic_eligible_rows`), and a kept row has none (a link ends
the mark). The structured summaries do not: `load_measurements_with_context`
reads every local microscope measurement. R3 filters the kept ids
(`state.kept_local_ids`) and the measurements of kept photos there, and the
summary digest is taken over the filtered rows.

*Other decisions and changes R3 needs.*
1. **SQLite** (inside decision 6, which approved changing the unreleased S4
   tables; listed for confirmation). `observation_sync_pending_jobs` becomes
   the verified-output record; a job is owed when the row is missing or its
   digest differs from the current inputs':

   ```sql
   DROP TABLE IF EXISTS observation_sync_pending_jobs;
   CREATE TABLE IF NOT EXISTS observation_sync_job_outputs (
       observation_id  INTEGER NOT NULL REFERENCES observations(id) ON DELETE CASCADE,
       job             TEXT    NOT NULL CHECK (job IN ('mosaic', 'spore_summary')),
       account         TEXT    NOT NULL,
       cloud_id        TEXT    NOT NULL,
       link_generation INTEGER NOT NULL,
       input_digest    TEXT    NOT NULL,
       acknowledged_at TEXT    NOT NULL,
       PRIMARY KEY (observation_id, job)
   );
   ```

   Cover keys need no record: the inventory holds the observation's keys and
   the photo rows, so "owed" is a comparison. The archive inventory and
   portable-export lists change name with it. No Postgres change.
2. **Spore data narrowed to friends or private: delete the mosaic?**
   Recommended yes: the desktop never builds one for a non-public
   observation, and the raw URL ignores the visibility. Consequence: friends
   no longer see the last public mosaic; widening builds it again.
3. **A stale mosaic that cannot be rebuilt here** (a source photo's file is
   missing on this device). Recommended: keep it while every measurement it
   shows is still a public input; otherwise delete it.
4. **First run after the upgrade.** No acknowledgement exists, so every
   measured linked observation owes both jobs. Recommended: accept a served
   mosaic when the stored local signature still matches and its row and
   tiles are exactly the current inputs (reads only); rebuild only the rest,
   so the first sync does not re-render and re-upload everything.

#### Keep, revert or rewrite

- **Keep** S0–S3 and the S4a core (`compare.py`, `sync_writer.py`, review ids
  and `child_sync_baselines`, `photo_decision`, `measurement_decision`,
  `child_writer`, operation records, create records), and S4b's gate lift
  (child conflicts do not block the save) and measurement decision. They
  hold V1, V6 and the per-row decisions; their reviews converged (S3 round
  3: no data-loss P1 in single-desktop use).
- **Rewrite forward, not `git revert`**: S4b's jobs and widening hold
  (`ee404e8` and the fixes on it) are replaced in R3; S4b's pull-side
  measurement apply in `_import_remote_measurements_for_observation` is
  deleted in R2a. A revert would bring back `children_locked` and the
  collective child gate, which S4b removed in the same commits.
- **Do not restart from `c46cee9`.** A restart would rebuild the D3 wire
  (twelve Codex rounds) and S1–S3, which converge, while the findings sit in
  the parts R2–R4 replace.
- **Stop patching S4b's open findings** one by one; each maps to a stage
  below.
- **Schema.** The S4 tables are unreleased: R3 and R4 change them in place
  (`observation_sync_pending_jobs` becomes the acknowledged-output-digest
  record, written only after verification; `observation_sync_tokens` and
  the child operations' reference to it go), with the per-stage
  foreign-key tests of §10.2. The supported upgrade is from a `c46cee9` /
  v1.0.1 profile to the release; a profile migrated by a branch build is
  not upgraded in place (restore its pre-upgrade backup), unless the owner
  says one exists that must be, in which case the migration gets a fixture
  with an outstanding child operation, a pending job with a digest and an
  unsent tombstone.

#### Open findings mapped

| Finding | Disposition |
|---|---|
| S4b 1.4 (save authorization does not enforce the widening hold; resolver paths) | R4 (no resolver writes) and R3 (the save's authorization and every delivery are the widening check) |
| S4b 1.5, 2.13 (privacy hold after a landed narrowing and an observed web widening) | R3: the hold compares with the cloud row read; the marker goes; the narrowing keeps its intent outcome |
| S4b 1.13 (a landed create consumed before its link) | R2a |
| S4b 1.17 (jobs from stale local inventory; mosaic digest without file generation) | R2b (file generation in the byte state) and R3 (inventory inputs; needs B) |
| S4b 1.18 (no job after removing the last input) | R3: disappears as bookkeeping (owed is a digest mismatch; zero inputs with a served output is a mismatch until retirement is verified) |
| S4b 1.19 (mosaic success does not prove retirement) | R3 (served-output verification); the retirement mechanism is owner decision 5 |
| S4b 2.1 (replacement bytes uploaded before the photo's decision) | R2b |
| S4b 2.2 (anchor pass under a review) | R2b (anchors are rows) |
| S4b 2.3 (tombstone without expected version) | R2a, with B's version pin |
| S4b 2.4 part, 2.7 (materializer re-applies metadata; acknowledges a skipped photo's signature) | R2b |
| S4b 2.5 (file replacement, removal and EXIF checked outside their transaction) | R2b (staged installs) and R2a (removal in the reconciler's commit) |
| S4b 2.6 (order normalization moves a reviewed photo) | R2b: deleted |
| S4b 2.9 (stale parent of a pulled or created measurement) | R2a: the parent comes from the inventory and is checked in the commit and in the create's sending transaction |
| S4b 2.10 (Keep Cloud skips a new spore) | disappears (R4) |
| S4b 2.11 (key-pair linking under a review) | R4 (the preset's direct link call goes) and R2a (link installation checks both units) |
| S4b 2.12 (automatic plan skips the spore-data hold) | disappears (R4: no automatic plan) |
| S4b 2.14 (mosaic backfill and resolver bypass the job check) | R4 (resolver gone) and R3 (backfill deleted) |
| S4b 2.17 (widening after a skipped measurement) | R2b (an anchor failure is a row outcome) and R3 (local inputs must equal the cloud's) |
| S4b 2.20 (a held photo stalls other measurements) | R2a (per-row outcomes) |
| S4b step 1 items 3, 4 (field-only resolution ends an undecided photo review; replayed cloud-chosen save keeps the old baseline) | disappear (R4) |
| S4a round 3: A' anchor reservation | disappears (B, R1) |
| S4a round 3: cover keys after a lost reorder | R3 (cover keys are a job) |
| S4a round 3: operation record without the account | R1 |

No open finding is left without a stage; owner decisions 3 and 5 below
decide how R4 and R3 close theirs.

#### Release conditions (replacing §7 "Before the desktop release")

1. R1–R5 done; the final Codex challenge's P1s answered by the design.
2. D6 option B in production (R0), before the release is published.
3. The two-desktop plus web manual check of §7 (human-gated), plus: a
   resolution whose local-side choice meets a web edit before the sync; a
   widening after a mosaic input change.
4. The owner's local database migrated from its `c46cee9` state, on a copy
   first.
5. (R3) Before the first release sync with the owner's account: one check on
   the isolated stack that deleting a `spore_measurement_mosaics` row as its
   owner cascades its tiles under RLS, and that the Worker deletes and reads
   (`GET /upload/<key>`) a `spore_mosaic` object of the caller.

### 11.5 Codex plan challenge (gpt-6.2-astra, high, read-only)

Run on the first draft of this section. Verified against the code; the
section above is the revised one.

| # | Point | Verdict | Change |
|---|---|---|---|
| 1 | R0: "compatible with every client" overstated; `c46cee9` has a second `select=*` child read (measurement adoption, `child_identity.py:224`); no installed-Android run recorded; the RPC adds a grant; the banned-writer guard compares whole rows | adopted (the guard runs only for banned callers, before the version trigger, and excludes `row_version` for tombstones: no failure) | wording; wire checks for `c46cee9` adoption and an old Android queued write; D4a installed-state and exact-revision pgTAP checks |
| 2 | R4 can overwrite a cloud revert (A → C → A) and loses dependent restatement (local point, cloud country) | restatement adopted; the A → C → A case is real but identical to an ordinary local edit under D3's value classification | the rebase records restatements; dependent pairs are one group; the A → C → A limit and the review-rule change are stated for the owner |
| 3 | R4 Apply misses overlapping reviews and newer baselines; a crash before the sync strands a choice | adopted | covering-review-set, baseline-revision and edit-sequence checks; local-side choices recorded as intents in the same transaction; partly decided collective reviews kept whole |
| 4 | R3/R4 lose narrowing authority and outcome if the hold is derived from the cloud read | adopted in part: the hold is derived; the send keeps its per-unit intent and landed/stopped outcome | R3 text; R4 records a narrowing intent for a dialog choice |
| 5 | R3's digest can release a widening while a stale output is served (outputs are not in the inventory; the mosaic row is patched before its tiles); queued removals; the waiting-attempt resend | adopted | acknowledgement cleared before mutating an output, served-output read-back, removal intents and local file generation in the check, intended post-save inputs, the check at every delivery |
| 6 | R1 cannot limit "uncertain" to creates: key-only measurement PATCHes and attachments are unversioned under B | adopted | uncertain kept for unversioned writes; A'-only count corrected |
| 7 | the inventory RPC must be registered in the transport's read-RPC set, not only the pull-only allow-list | adopted | R1 |
| 8 | sizing: the A' tests are 45 lines; the 3,152 overlaps `conflict_plan.py` and includes partial functions | adopted | §11.2 and R4 estimates |
| 9 | ordering: the legacy resolver calls the bulk helpers R2a deletes; tombstones should reuse the deletion record and the quiet-sync selection | adopted | R4 moved before R2a; R2a tombstone text |
| 10 | an upgrade fixture from the S4 state | adopted conditionally | the supported upgrade is from `c46cee9`; a branch-state fixture only if the owner has such a profile |

### 11.6 Owner decisions

1. **D6 option B in production (R0)**: a production schema write. Approval
   for the specific operation after the `c46cee9` and old Android wire
   checks, with backup and preflight.
2. **The desktop requires B**; A' is dropped (§6's fallback is no longer
   offered).
3. **Resolution as a local rebase (R4)**, replacing the token and
   `run_resolution` of §3.2 and §3.3(c). User-visible: Apply commits the
   decisions and starts a sync; a row the cloud changed after the dialog
   read comes back as a new review instead of a "stale group". Contract:
   a review ends at Apply, not at the cloud's acknowledgement of the
   local-side value.
4. **Owed work derived from digests (R3)**, restating decision 5: the
   persisted state is the verified output digest per job; a held widening
   waits for the next sync instead of a second save in the same sync.
5. **Mosaic retirement**: retiring older mosaic versions by deleting their
   rows and objects from the desktop, or a small server rule that serves
   only the current version.
6. **SQLite schema changes** to the unreleased S4 tables (R3, R4), and
   whether any profile migrated by a branch build must be upgraded in
   place.

### 11.7 Owner decisions recorded (2026-12-20)

The owner approved the §11 re-scope as recommended:

1. R0 preparation is approved: the `c46cee9` and old-Android wire checks
   and pgTAP on the exact migration revision, on the isolated stack, and a
   production runbook. The production migration itself is a separate,
   specific approval.
2. Approved: the desktop requires B; A' paths are removed.
3. Approved: resolution as a local rebase; a review ends at Apply.
4. Approved: owed work derived from verified digests; a held widening waits
   for the next sync.
5. Deferred to the start of R3, with both options worked out.
6. Approved: SQLite changes to the unreleased S4 tables. No real profile
   holds them (the owner's real database was migrated only by the main
   build `c46cee9`), so no in-place upgrade path is needed.

Stage order: R0 (preparation in parallel with R1), R1, R4, R2a, R2b, R3, R5.
S4c, S5 and S6 are replaced and will not be implemented.

7. (Later the same day.) The owner accepted R1's deviation from §11.4:
   against a server without option B the desktop refuses the whole sync
   run (`CloudChildVersionsMissingError`) instead of syncing observation
   fields only. No observation-only mode is planned: B reaches production
   before any desktop release, and the rollout strategy is fix-forward.
8. (2026-12-21, the R2a round-2 questions.) (a) The structured spore
   summaries and the public mosaic leave out measurements kept only on this
   device (implemented with R3's jobs). (b) A photo kept only on this device
   keeps that mark when it is moved to another observation: the move never
   uploads it, nor its measurements (implemented in R2a part 2).
9. (2026-12-22, after R2a part 2.) (A) **One sync lock**: push, pull,
   Download from Cloud, the dialog's Apply and every other sync entry point
   run one at a time, process-wide and against a second app instance on the
   same profile; Apply waits for, or is refused with a clear status during, a
   running sync. Checks that only protect against another local sync path
   are deleted; checks against the cloud changing (versions) stay. (B)
   **Per-row SQLite records** replace the three whole-observation records:
   the keep-only mark per local row, the photo-removal queue entry with
   whose intent it carries (one-time conversion of existing entries), the
   local media signature per photo (schema §10.5). Changes to unreleased
   branch tables or new tables; the conversion starts from the `c46cee9`
   state too. Implemented as R2c (§11.8).

10. (2026-12-22, after R2c.) (1) **Photo removals of unknown origin**
   (`image_tombstones.intent = 'unknown'`) are never sent; they are
   treated as completed (the photo stays in the cloud). The owner's real
   database held 271 removal entries in the 2026-12-18 backup, all already
   synced, none pending; new entries always carry their intent. The
   evidence rules that tried to classify them are deleted. (2) **One
   migration entry point**: a sync refuses to start unless the startup
   migration's R2c markers exist, with a clear status; the self-healing
   first-use creation and conversion path is deleted. (3) **A linked child
   whose cloud row moved to another observation** is not uploaded again; it
   becomes kept only on this device (`sync_key` stays immutable).

**Open items from the R0 Codex challenge (2026-12-20), mapped:**
- *In-flight PATCH* (R2a). An unchanged `row_version` on a reread does not
  prove that a lost PATCH did not land: the request can still commit
  afterwards. The lost-answer rule must keep such a write uncertain and
  resend it, or settle it only once the request can no longer commit (a
  later write by this same client, or a server receipt); "version
  unchanged" alone is never proof of "did not land". R1's rule
  (`reconcile_child._pin_unmoved`, the resend in `settle_outstanding`, and
  `sync_writer`) treats it as proof and is to be checked against this in
  R2a.
- *Logical restore* (R5). A restore resets every child `row_version` to 1,
  so a version this desktop holds can match different content. It needs an
  enforced rebaseline, for example a server generation value that a
  restore rotates and the desktop checks, not only the documented limit of
  R0 risk (3).

11. (2026-12-22, R2b round 1 item 11.) **A child whose cloud row moved to
    another observation while this device keeps the old copy: show a
    review.** The kept copy's `sync_key` stays immutable (never a second
    identity). A review is recorded under the destination observation and
    left pending; the owner resolves it in the dialog. Implemented only
    after R2b part 2 is verified, as its own commit with tests, and only
    if it fits the existing review and dialog structures without a new
    SQLite schema, with choices that actually resolve it (never stranded);
    otherwise proposed in §11.8, or mapped to R5.

12. (2026-12-22, after R2b part 2.) (a) **Release bar**: a finding blocks the
    desktop release only if one desktop plus the web app or phone can
    trigger it **and** it loses data, exposes something private, or leaves
    sync stuck. Everything else is recorded as a known limit. (The owner is
    the only desktop-sync user.) (b) **No durable per-photo byte record or
    upload journal**: the deviation in the R2b part 2 record stands. (c) The
    review of a photo moved in the cloud (item 11) gets a **"Move this
    device's copy here"** choice, built in R5. (d) The round 2 findings 2,
    3, 4, 5 and 8 are fixed now, without a SQLite schema change (§11.8, R2b
    part 3).

13. (2026-12-22, before R3; the questions of §11.4 "R3".) (a) **Mosaic
    retirement option (i)**: the desktop deletes outdated mosaic objects,
    then their rows; no server change. (b) Spore data narrowed to friends or
    private: the mosaic is deleted. (c) A stale mosaic that cannot be rebuilt
    because a source file is missing here stays only while every measurement
    it shows is still a public input; otherwise it is deleted. (d) The first
    run after the upgrade accepts a served mosaic that already matches, by
    reads only, and rebuilds only the rest. (e) SQLite:
    `observation_sync_pending_jobs` is replaced by
    `observation_sync_job_outputs` as written in §11.4; any other schema
    change needs its own approval. (f) **Unticking an uploaded, measured
    microscope photo leaves its bytes in the cloud: not a blocker for this
    release**, but a follow-up straight after it (sporely-web's
    media-key-retirement plan, Stages 0b and 1).

14. (2026-12-23, the questions of the R3 record, before R5.) (A) **The free
    statistics text** (`observations.spore_statistics`) leaves out
    measurements kept only on this device, including the measurements of
    kept photos. (B) **While another photo or measurement of the observation
    is under review**, the mosaic job may delete an outdated mosaic (the
    exact-deletion rules of R3), but renders and uploads nothing. (C) **A
    measurement deleted on the desktop is deleted in the cloud.** One new
    local table queues it (schema §10.6). Only an explicit user deletion on
    this device queues one: never a missing local row, a pull, an observed
    remote deletion, an unlink, an account reset, an import or restore, or a
    measurement kept only here; deletions made before the table existed are
    not sent. The send is pinned to `row_version` and parent, under the
    review lock and the privacy hold, and goes to review when the cloud row
    changed since the baseline; a pull does not bring the measurement back
    before it is sent; statistics, summaries and the mosaic follow it.

15. (2026-12-23, from the manual check.) **The conflict review window needs a
    friendlier design: a follow-up after the release**, not a blocker. The
    owner asks for less text, more images (the observation's field photos),
    an easier way to see which side is the desktop and which is the cloud,
    and the differences highlighted. Presentation only
    (`ui/cloud_conflict_dialog.py`): what a choice does stays as it is.
    Layout proposals go to the owner before the implementation.

16. (2026-12-24, from the manual check.) **Removing a measured microscope
    photo on the web should remove only its picture**: its measurements and
    its place in the spore mosaic stay. Today the web soft-deletes the photo
    row, so its measurements leave the web's count and the mosaic. This is the
    2026-12-01 decision (option b of sporely-web's media-key-retirement plan)
    applied to the web's delete button; it belongs there, with item 13 (f).

### 11.8 Stage records

**R1 (2026-12-20, done; commits `d5b8b0c`, `8c1d43a`, `10cf11c`, `727c1c8`,
`b6408cf`, `c4ca7a3`, and the docs commit after them).** The desktop requires
D6 option B.
- *Reader.* `SporelyCloudClient.get_observation_child_inventory` (read RPC in
  `_UPLOAD_REFUSAL_READ_RPCS`, on both pull-only allow-lists): `None` for a
  parent that is not the account's, `complete: False` with the reason and no
  child lists, else the observation, photos and measurements. Not wired into
  jobs (R2a, R3). The shared PostgREST double answers it (NULL, foreign
  child, too large) and, with `child_row_version = False`, refuses the RPC
  (PGRST202) and `row_version` reads.
- *One capability check.* `child_versions_ready` probes the RPC once per
  client (`p_observation_id = 0`, NULL); PostgREST's PGRST202 text names the
  schema cache, so the read transport retries it as transient and the probe
  reads the text from the cause. `capabilities._require_child_versions`
  runs first in `sync_all` (both modes, after the account-binding check),
  `resolve_conflict`, `materialize_cloud_media_for_observation` and
  `backfill_public_spore_mosaics`; it raises
  `CloudChildVersionsMissingError` before anything is read or written, and
  the observations tab shows its own status line (nb, sv, de translated).
- *Deviation from the R1 text, for the owner.* §11.4 says "observation fields
  still sync" when B is missing. R1 refuses the whole run instead: the child
  reads have no fallback (deleted), and an observation-only push and pull
  would be a new mode. R0 deploys B before any release, so a released
  desktop never meets a server without it; the deviation matters only for a
  branch build against a pre-R0 server or a rollback. Codex flagged it (P1)
  with the case of a visibility narrowing that cannot sync in that state.
- *Deleted* (`git grep -w` over `utils database tools ui tests`: zero):
  `_MISSING_ROW_VERSION_COLUMN_PATTERN`,
  `_observation_image_row_version_unsupported`,
  `_spore_measurement_row_version_unsupported`, the `updated_at` branch of
  `_precondition` (it now raises `ChildOpHeld` without a version), `_versioned`,
  `_sent_unchanged`, `_deliver`'s first-delivery re-authorize branch (no B case:
  under B it fired only for a moved storage key, now a review), the
  `updated_at` column of the image read, and four A' tests (the three of §11.2
  and `test_without_a_row_version_a_measurement_write_is_held_never_blind`).
  `authorize_child` refuses a non-create without `row_version=eq.<expected>`.
- *Settlement under B.* "Not landed" needs the pinned version and a sent
  versioned column the row does not hold (`_pin_unmoved`, over the
  migration's unversioned list `_UNVERSIONED_CHILD_COLUMNS`; so a lost
  restore of `deleted_at` is resent, not uncertain). A write of unversioned
  columns only over the old values stays uncertain whatever the version did.
  Upload facts land only onto the storage key they were pinned to. A
  zero-row restore is read again (`_deliver`).
- *Account.* `observation_sync_child_ops.account TEXT NOT NULL` (unreleased
  table changed in place, decision 6); the ticket refuses another account;
  settlement, resend and a create's settlement by another account hold the
  record (`reason='account'`).
- *Measured* (`git diff --numstat e095814..` over `utils/` + `database/`,
  before the docs commit): +232 −135, net +97 (estimate ~0). The additions
  are the reader and probe (~50), the refusal (~30), the unversioned-column
  list and its settlement (~35), the account (~30).
- *Verification.* Stage tests `tests/test_sync_r1_child_versions.py` (17 tests, 18 cases);
  S4/S4b child tests adapted (doubles carry `row_version`; two tests build an
  uncertain record directly). Full suite (`pytest -n auto tests database`,
  screenshot tests excluded) on the final code: 11 040 passed, 60 skipped, 6 xfailed. Mock
  transport: client flow only; the server side is R0's pgTAP and wire checks.
- *Codex review (gpt-6.2-sol, read-only), verified:* (1) P1 observation-only
  sync blocked: the deviation above, for the owner; (2) P1 queued photo
  tombstones not pinned to `row_version` and acknowledged on zero rows:
  real, pre-existing legacy path, R2a (S4b 2.3); (3) P2 upload facts
  acknowledged against a replaced object: fixed; the `metadata_purpose` half
  rejected (not a field the desktop decides; the sent value did land);
  (4) P2 another writer's version bump consumed an uncertain unversioned
  write: fixed (an R1 regression); (5) P2 zero-row restore reviewed without a
  reread: fixed; (6) P2 the probe checks the RPC, not the columns: rejected,
  one migration installs both and a partial rollback is outside the model;
  (7) P2 standalone `push_all`/`pull_all` and conflict detail bypass the
  refusal: rejected, production calls them only through `sync_all` (or after
  it), and the columns and RPC come together; (8) P2 "Upload again" ends
  uncertain creates without an account check: rejected for R1, the database
  is bound to one account and the resend is authorized afresh for the
  signed-in account.

**R4 (2026-12-20, done; commits `d3e3981`, `2fcd1d2`, `b3141ef`, the
translation refreshes `8591c45` and `ee4cead`, and the docs commit after
them).** A conflict resolution is a
local rebase.
- *Apply* (`resolution.apply_resolution`, committed by
  `sync_commit.commit_resolution`) makes no network call. The comparison
  (`get_conflict_detail`) records what it showed in `plan_baseline.shown`:
  the cloud observation, photo and measurement rows read (with their
  `row_version`s), the local revision, link generation and baseline revision
  read before them, the review ids, the offered field units and child
  choices (`coverage_key`: kind, side and both ids) and the statistics
  status. One `IMMEDIATE` transaction refuses unless all of that holds (link
  or the keyed copy for an unlinked row, revision, baseline revision, no
  save attempt, no child operation on a decided row, every review covering
  a decided unit or ended by it is the one shown, no review opened since
  over a decided unit), then rebases the decided units' baselines onto the
  shown rows (observation section; per-row child baselines at the shown
  version; the child arrays read inside the transaction), writes cloud-side
  values locally, records local-side choices as intents under a new
  revision, links decided key-paired children (and a decided measurement's
  unlinked parent photo of the same key), records keep-only choices as
  accepted asymmetry, ends the decided reviews, and clears the stored local
  media signature when a photo was chosen from this device. A review ends
  only when every offered unit it covers is decided; a collective or `*`
  review only when every offered row is; a whole-row review, an adoption
  link and an offered dependent pair are decided whole or refused. The
  shown `row_version` is baselined only for a whole decision with no
  undecided unit moved in the cloud. A recompute needs a recomputable
  comparison and a statistics source (existing statistics are never
  cleared).
- *Two intents the value classification cannot express:* `restate` (a cloud
  dependent chosen beside this device's dependency; carried by the save
  only while the local dependency still holds the value it was chosen
  beside) and `chosen` for this device's identity (sent even where it is no
  proven concept, and the explicit-clear rule set aside, while the cloud
  still holds the identity shown). This device's side of a dependent it
  never changed, chosen with its new taxon or point, is taken as the old
  one's and cleared by the replacement (D0 §4.4, §5.1).
- *Send.* `resolve_conflict` (presets read the comparison first, an
  unlinked row's keyed copy by `sync_key`) applies, then runs `push_all`
  (and a pull for downloads). The dialog's worker calls `apply_resolution`
  only; the observations tab starts the ordinary sync after the dialog
  (the Refresh mode: `sync_images=True`, `materialize_remote_images=True`,
  `full_pull=False`). The gate (`finalize_sync_candidates`) runs no
  automatic plan; identical copies under review are acknowledged by an
  empty rebase (`converge`, a keyword only the gate passes, after
  `_copies_identical`).
- *Deleted* (`git grep -w` over `utils database tools ui tests`: zero
  references, except the S3 migration's stripping of old attempt keys and
  one unrelated `RESOLUTION` in a taxonomy test comment):
  `_resolve_conflict_plan_linked`, `_resolve_conflict_plan`,
  `_resolve_conflict_preset`, `_push_resolution_media`,
  `_restore_local_presentation`, `_capture_local_presentation`,
  `_assign_downloaded_image_order`, `_paired_remote_row`,
  `_narrow_resolution_first`, `narrow_resolution_visibility`,
  `ResolutionNarrowing`, `_build_plan_from_automatic_decisions`,
  `_acknowledge_identical_copies`, `save_resolution`,
  `resolution_classification`, `_resolution_state`,
  `_reviews_recorded_since`, `_adoption_review_is_open`,
  `ResolutionConflictError`, `PartialConflictPlanError`, `resolution_scope`,
  `outside_resolution_scope`, `_Scope`, `_shown_for`, `shown_reviews`,
  `fresh_review_units`, `automatic_review_units`, `_note_own_reviews`,
  `attempt_shown_reviews`, `_attempt_fresh_units`, `_attempt_sends_reviewed`,
  `in_resolution_scope`, `local_metadata_chosen`, `local_metadata_chosen_ids`,
  `resolution_photos`, `_hook_authority`, the `chosen_local` parameters, the
  `RESOLUTION` child authority (and its CHECK value), the retry and drift
  machinery of `conflict_plan.py` (`_verify_completed_ops_and_rebase`,
  `_reconcile_verification_pending_op`, `_validate_prior_op_expected_after`,
  `_require_full_material_expected`, `_stable_op_key`,
  `_op_already_completed`, `_plan_dispatch_keys`,
  `_plan_item_matches_completed_op`, `_verify_plan_baseline`,
  `_validate_plan_baseline_shape`, `_as_reviewed_local_rows`,
  `_build_plan_operations`, `_bundle_coordinate_field_ops`,
  `_mosaic_render_state_unverified`, the material/intended helpers),
  `_link_sync_key_adoption_conflict`, `_install_adoption_link`,
  `_revert_sync_key_adoption_link`, `_AdoptionLink`,
  `link_reviewed_key_pairs`, `_link_reviewed_child_key_pairs`,
  `_settle_child_ops_before_resolution`, `_resolution_start`,
  `_resolution_read`, `_preset_field_choices`, `_plans_in_progress`,
  `_plan_wrote_anything`, `_as_explicit_resolution`,
  `_explicit_conflict_resolution`, `_format_recomputed_spore_statistics`
  (now `MeasurementDB.format_spore_statistics`), `_audience_narrowing_landed`
  (dead once the resolution branch of `privacy_hold` went),
  `_unread_review_open`, `_statistics_reviewed_now`,
  `_plan_children_reviewed`, `_resolution_blocked_result`,
  `_plan_field_choices`, `ConflictResolutionWorker` (no production caller),
  the dialog's `prior_result` retry, and the `observation_sync_tokens`
  table with the child operations' `token_id` (decision 6: changed in
  place, no upgrade path).
- *Kept, with reasons (§11.4 listed them):* `_copies_identical` (the gate's
  converge predicate; §4's "Converge"), `_unlinked_copies_identical` (the
  create path's adoption check), `_narrow_visibility_under_review` (the
  ordinary push's narrowing under review, V8; not resolver code),
  `_open_review_units` (the ordinary push; simplified), the conflict-plan
  fingerprints (`plan_baseline`, read by `_copies_identical`), and the
  identity, field-item and asymmetry helpers of `conflict_plan.py`. The
  `adoption_link` review checks in automatic paths stay; nothing records
  that review any more (R5 removes them).
- *Deviations, mapped.* (1) The comparison still reads the observation,
  photos and measurements by separate GETs (not the inventory RPC); each
  child row is pinned by its own version, but the set is not one snapshot
  (Codex round 1 item 13): R2a, which introduces the one inventory read. (2)
  A cloud-only row chosen for download is imported by the following pull,
  not inserted by Apply (round 1 item 7): R2a's insert-local. (3) The
  follow-up sync is the ordinary, database-wide sync, not one of the
  observation alone (round 1 item 4): it writes only the user's own pending
  work, as any sync; a per-observation entry is R2a's. (4) A child choice
  from this device needs a media sync (`sync_images=True`); the dialog's
  follow-up sync is one.
- *Behaviour changes.* A review ends at Apply (owner decision 3). A row the
  cloud changed after the comparison comes back as a new review instead of
  a "reopen" error. A partial plan under a whole-row review, an adoption
  link, or a dependent pair shown together is refused. While any unit of
  the row is still under review, the ordinary save waits (unchanged review
  rule), so a decided unit is sent once the last review of the row ends.
  The gate no longer applies one-sided changes itself. No resolution runs a
  job or uploads bytes itself.
- *Measured* (`git diff --numstat 9e10de2..b3141ef` over `utils/` +
  `database/`): +1,323 −4,538, net −3,215 (estimate −2,500 to −3,000).
  Tests: +611 −4,111 (old-executor and scope-pinning tests deleted,
  behavioural ones rewritten to the rebase; `tests/test_sync_r4_resolution.py`
  19 tests). UI: the dialog layout is unchanged (no screenshot needed); the
  unused presentation-warning status text and the retry state went.
- *Verification.* Full suite (`pytest -n auto tests database`, screenshot
  tests excluded) on `2fcd1d2`: 10 871 passed, 60 skipped, 6 xfailed; on
  `b3141ef`: 10 875 passed, 60 skipped, 6 xfailed. Fakes and in-memory
  doubles only: no live Supabase. The two-desktop plus web manual check of
  §11.4's release conditions (a resolution whose local-side choice meets a
  web edit before the sync) stays human-gated.
- *Codex challenge (gpt-6.2-astra), round 1 on `d3e3981`:* 5 P1, 10 P2,
  verified. Fixed in `2fcd1d2` (with regression tests): 2 (a shared review
  released an undecided Public GPS change), 5 (a preset cleared statistics
  without measurements; recompute under a review opened since), 6 (partial
  cloud choice under `*`), 8 (partial point/country decision), 9
  (restatement survived a point edit), 10 (partial baseline hid a cloud
  edit from the fast pull), 11 (concurrent child baseline erased), 12
  (first child baseline invisible), 14 (local/cloud id collision in
  coverage keys), 15 (`converge` trusted from a plan). Mapped: 1 (the
  privacy hold reads the local baseline, so a web re-widening after the
  narrowing landed is not seen before a child write) to R3, whose hold
  compares the cloud row read, and to D6's server-side conditioning; 3
  ("keep only on this device" for a measurement is still uploaded by the
  ordinary push: pre-existing, the push never honoured accepted asymmetry)
  to R2a; 4, 7, 13 as the deviations above.
- *Codex challenge round 2 on `2fcd1d2`:* 4 P1, 10 P2, 1 P3, verified.
  Fixed in the commit after it, without a third round (the stage limit):
  2 (a chosen identity was forced over newer cloud names: the whole name
  projection must be unmoved), 3 (an Apply over a create marker the
  recovery changed since the comparison: the marker's state and freeze
  time are part of `shown`), 4 (a refusal after the observation writer had
  renamed the image folder: the statistics check now runs before the cloud
  fields are written, the last step that can refuse), 5 (audience and
  Public GPS share one review: decided together or refused), 6 (a
  sync-owned child write since the comparison: each local child row and
  its child baseline are fingerprinted in `shown` and compared in the
  commit), 7 (a measurement-only plan linked a parent photo under review or
  with a create in flight: the parent's keys are checked), 8 (a first child
  acknowledgement erased by a field-only Apply: the child arrays are read
  from `child_sync_baselines` itself), 9 (a recompute with a differing
  measurement undecided: every offered measurement must be decided), 10 (a
  whole-row review with a cloud-only measurement and statistics had no
  valid plan: a requested recompute counts as decided and is deferred while
  the download waits), 11 (a guess review opened, or a shown review gone,
  since the comparison), 12 (the dialog's local-only and cloud-only photo
  and measurement choices shared a key: the keys carry the side), 13 (the
  dialog recorded the precision confirmation before Apply: now only after
  it succeeded), 14 (a success removed the selected conflict instead of the
  applied one), 15 (a restatement revived by editing the point away and
  back: bound to the dependency's intent revision). Mapped: 1 ("keep only
  on this device" for a photo is still uploaded, as round 1 item 3 for a
  measurement: the ordinary push has never honoured accepted asymmetry) to
  R2a.
- *What the two rounds say about the design.* Most findings were Apply's
  checks catching up with state that moves without a revision (child
  baselines, markers, sync-owned child writes) and with groupings the
  dialog shows but the units do not encode (shared reviews, dependent
  pairs, coverage keys). The rebase itself held: no finding needed a cloud
  write in Apply. The open structural items are the ones §11.4 already
  assigns elsewhere: a privacy hold that reads the cloud row (R3), one
  coherent inventory read and keep-only rows in the reconciler (R2a).

**R2a part 1 (2026-12-20, done; commits `0983584` (R4 review of
`b3141ef`), `d685a0e`, `b9000cd`, `98685bc`, `4d75fe4`, `4bda00d`, the
round-2 fixes and the docs commit after them).** R2a was split (AGENTS.md
"propose stages"): part 1 is the write side and the comparison read; part 2
(open) is the one per-row reconciler for pull, push and Download from Cloud.
- *R4 review of `b3141ef`* (Codex review, gpt-6.2-sol): fixed in `0983584`
  with regression tests: (1) P1 a chosen identity under a cloud name change
  was taken as the cloud's: now a conflict (`chosen_identity_decision`);
  (3) P2 the comparison's child fingerprints are read before any value it
  shows; (5) P2 the precision confirmation is committed in the Apply's
  transaction; (6) P3 the mixed-plan renderer scenario keys. Mapped: (2) P2
  inline child arrays erased by a field-only Apply: disappears with the
  per-row child baselines (part 2); (4) P2 a deferred recompute waiting for a
  downloaded measurement: part 2 (Apply inserts the chosen rows).
- *In-flight PATCH* (R0 challenge open item): an unchanged version no longer
  ends an unanswered child write that may still land. The resend keeps the
  same precondition (at most one delivery lands); when it cannot be
  authorized, or a resend is refused, the record stays and the row is held
  (`in_flight`) until a read started after `IN_FLIGHT_BOUND` (15 minutes)
  past the latest dispatch (`sent_at`, stamped when the request is handed to
  the transport; new column of the unreleased S4 table) shows it unmoved;
  the abandonment refuses if a delivery was made since.
- *Photo removals* are versioned per-row child operations
  (`reconcile_child.push_photo_tombstones` / `send_photo_tombstone`):
  PATCH `deleted_at` pinned to `row_version` and the queued parent, under the
  photo's review lock and the privacy hold, the queue completed in the
  acknowledging commit, every delivery requiring the queued record (a
  cancelled removal is never sent again; one landing after its cancellation
  is reviewed), a removal over a cloud change since the last acknowledgement
  reviewed, a moved photo's entry dropped, an observed remote removal
  recorded as synced, nothing sent with another account's client (profile
  binding), a retained anchor protected by its cloud id. Apply cancels the
  queued removal of a cloud photo the user keeps or downloads (only a photo
  the comparison showed, scoped to the observation).
- *"Keep only on this device"*: never prepared, created, uploaded, anchored
  or pending; read again in the create authorization; withdrawn by a later
  upload or download choice; never pruned by a failed local read.
- *The comparison is one inventory read* (`capabilities.read_child_inventory`);
  a NULL or incomplete answer (`foreign_child`, `too_large`) refuses that
  observation's comparison with `ChildInventoryRefusedError` and a status;
  no fallback to separate reads.
- *Deleted* (`git grep -w` over `utils database tools ui tests`):
  `_push_pending_image_tombstones` (zero), `SporelyCloudClient.soft_delete_image`
  (zero in production; the name survives only as the recording method of six
  older test doubles, routed by `tests/sync_state_helpers.route_tombstones_to_fake`),
  the legacy write path `photo.tombstone` (zero), the per-observation second
  call of the removal drain inside `_push_images_for_observation`.
- *Measured* (`git diff --numstat 0983584..` over `utils/` + `database/`,
  before the round-2 fixes): +481 −215, net +266 (§11.4 estimated −1,000 for
  all of R2a: part 1 adds the checks; the deletions are part 2's). Tests
  +805 −205; `tests/test_sync_r2a_children.py` 27 tests.
- *Verification.* Full suite (`pytest -n auto tests database`, screenshot
  tests excluded) green before each push (latest: see the push). Fakes and
  in-memory doubles only; the inventory RPC is coded against the D6
  migration and the test double (not in production).
- *Codex challenge (gpt-6.2-astra), round 1 on `4d75fe4`:* 16 findings
  (10 P1), verified; fixed in `4bda00d` with regression tests: 1, 2, 3
  (lost answers), 4, 5, 6, 7, 8, 9, 10 (removals), 12, 14, 15, 16
  (keep-only). Mapped: 11 (the removal drain is one pass before the
  observations: one photo's timeout stops the push) to part 2 (removals in
  the per-observation reconciler, quiet-sync selection); 13 (structured
  summaries and the mosaic aggregate kept measurements) to R3, owner
  decision below.
- *Round 2 on `4bda00d`:* 15 findings (10 P1), verified; fixed after it
  without a third round: 3 (strict parent lookup before pruning keep
  entries), 4 (a pull keeps the baseline of a photo with a queued removal),
  5 (the account check read the wrong store), 6 (cancellation decided in the
  acknowledging transaction on every response path), 8 (anchor protection
  for a retained image), 9 (Apply's removal cancellation scoped), 12
  (first-refusal abandonment only at the persisted first delivery), 15
  (keep ids read once per scan). Mapped: 1 (a keep choice applied between a
  photo create and its byte upload) to R2b (bytes are the photo's
  operation); 2 (moving a kept photo to another observation drops its
  protection) to part 2, owner decision below; 7 (remote removals the old
  build recorded unsynced, and a fresh local deletion over a synced record)
  to part 2 (a one-time reclassification); 10 (a review stranded on the old
  parent of a moved photo), 14 (drain availability) to part 2; 11 (a
  zero-row resend of upload facts over a storage key that moved back) to
  R2b; 13 (a 401 re-dispatch after the bound) stated limit (seconds against
  15 minutes).
- *What the rounds say about the design.* Most findings are the cost of a
  global removal queue and the observation snapshot's accepted asymmetry
  living beside the per-row records: each side channel (the queue, the keep
  entries, the bulk snapshot) needs its own transaction checks against the
  row operations. Part 2 removes the bulk child baselines and folds removals
  and keep-only rows into the per-row reconciler, which is where these
  belong; the lost-answer rule itself held after round 1.
- *Owner decisions.* (a) Derived outputs of kept measurements: should the
  structured spore summaries and the public mosaic exclude measurements kept
  only on this device (R3)? (b) A kept photo moved to another observation:
  keep the choice with the photo (carry it in the move), or ask again?
  Answered 2026-12-21 (§11.7 item 8): (a) exclude them (R3); (b) the photo
  keeps the mark (part 2).
- *R2a part 2 (scope as planned; record below):* one inventory read per observation for push, pull and
  Download from Cloud; the per-row reconciler (apply, insert-local, review,
  create, tombstone, restore) replacing `_import_remote_measurements_for_observation`,
  `_apply_remote_images_to_local`, `_sync_existing_remote_image_to_local`,
  `_apply_remote_image_metadata_only_to_local`, `reconcile_cloud_photos`,
  `_push_measurements_for_observation`, `_push_linked_photos_without_new_bytes`;
  child baselines per row only (`held_child_rows`, `_store_child_parts`, the
  child half of `_store_remote_snapshot`); Apply inserting chosen cloud rows;
  a landed create installing its link and baseline in the consuming commit;
  removals per observation. The pull's legacy fakes (`pull_bulk_image_metadata`,
  `_pull_remote_measurements_for_images` stubs in about twenty test files)
  move to the inventory double with it.

**R2a part 2 (2026-12-21, done; commits `3544071`, `41c81ce`, `4cdd684`, the
docs commit after them, and the Codex fixes after it).**
- *One reconciler* (`utils/cloud_sync_impl/child_reconcile.py`): one
  inventory read per observation (`begin_child_pass`) for the push (after
  the observation's outstanding child writes are settled and its removals
  sent), the pull and Download from Cloud (`reconcile_children`,
  `materialize_cloud_media_for_observation`); every linked photo and
  measurement decided one row at a time (apply, keep the baseline current,
  review, send), cloud-only rows inserted (a pull and Download from Cloud;
  never a row kept only in the cloud), measurements created only under a
  live microscope parent, missing files downloaded without replacing an
  existing working file. The pull has no bulk child read; the push's
  preflight uses the pass's rows.
- *Per-row child baselines only.* The observation baseline holds no child
  rows (`write_baseline` strips them; the post-push and resolution baselines
  are observation-only); each child baseline is written by the commit that
  decides that row; a create's acknowledgement installs the new row's link
  and baseline in the commit that consumes its record (measurements;
  photo creates keep the byte pass's link until R2b). R4 item (2) (inline
  child arrays erased by a field-only Apply) is gone with the arrays.
- *Removals per observation* (`push_observation_photo_removals`): the
  quiet sync selects a linked observation with a queued removal, sent
  after its settle and before its child read; one photo's timeout stops
  only that observation (round 1 item 11, round 2 item 14). Once per
  database the removals an older build recorded as pending when it only
  observed them (no local image id, a cloud storage key) are marked synced
  (`reclassify_observed_remote_removals`); a record without a storage path
  is ambiguous and stays queued under the per-row checks (a restore since
  the last acknowledgement is reviewed). A new local deletion over a synced
  or observed record is pending again (round 2 item 7). A moved photo's
  removal ends together with a review of it left on the old observation
  (`drop_moved_removal`; round 2 item 10: the settle reviews it, the next
  sync sees the move and ends both).
- *Owner decision (b)*: "keep only on this device" is read across every
  observation's baseline (`state.kept_local_ids`), so a kept photo and its
  measurements moved to another observation are never uploaded (round 2
  item 2). Limit: the entry lives in the source observation's baseline; if
  that baseline goes (the observation unlinked or deleted), the mark goes
  with it.
- *Apply inserts the rows chosen for download* (`_downloaded_child`,
  `sync_commit._insert_downloaded_child`): in the Apply's transaction, with
  their baselines at the shown version; a measurement only under a photo on
  this device or downloaded by the same Apply (its jobs owed); a photo
  without its file, fetched by the next sync that downloads photos. A
  requested statistics recompute now runs in the same transaction after the
  inserts (R4 item (4); no deferral).
- *Deleted* (`git grep -w` over `utils database tools ui tests`, all zero):
  `_import_remote_measurements_for_observation`,
  `_apply_remote_images_to_local`, `_sync_existing_remote_image_to_local`,
  `_apply_remote_image_metadata_only_to_local`, `reconcile_cloud_photos`,
  `_push_measurements_for_observation`, `_push_linked_photos_without_new_bytes`,
  `held_child_rows`, `_store_child_parts`, `_store_post_push_snapshot`,
  `pull_bulk_image_metadata` (client method and the doubles' stubs, now
  `cloud_photo_rows` behind the shared inventory double),
  `_pull_remote_measurements_for_images`, `push_photo_tombstones` (renamed
  per observation), the bulk-read profiler metrics.
- *Measured* (`git diff --shortstat c1d955e`, before the Codex fixes):
  `utils/` + `database/` +1824 −3782, net −1958 (§11.4 estimated about
  −1,000 for all of R2a). Tests +1723 −3958; about sixty test files moved
  to the inventory double; tests of deleted functions removed;
  `tests/test_sync_r2a_part2.py` 16 tests.
- *Behaviour changes.* A linked row the inventory no longer holds is
  reviewed only when it has a baseline. A photo kept only in the cloud is
  never inserted by a pull. Replacing an existing local file with changed
  cloud bytes waits for R2b's staged installs (only a missing file is
  downloaded). A photo the reconciler decides in a push is not prepared by
  that push's byte pass (its bytes wait with its row). A removal whose
  observation is not linked here is no longer visited (it waits, with no
  warning).
- *Not done (R2b, R3):* photo create links and anchors in the byte pass;
  byte replacement installs; derived outputs leaving out kept measurements
  (owner decision (a), R3).
- *Codex challenge (gpt-6.2-astra), round 1 on `1a249a9`:* 19 findings (6
  P1), verified. Fixed in `fc7cc4b`, with regression tests where
  practical: 3 (an ambiguous old-build removal of a file-less photo is
  reclassified unless a local image holds its cloud id), 4 (a measurement
  create re-reads the inventory for a parent created after the read, and
  never creates under one the cloud moved elsewhere), 5 (a pull or Download
  from Cloud never acknowledges an unsent local media change: read before
  the children are applied), 6 (held, reviewed or failed photos are left out
  of the byte pass), 7 (`commit_child_apply` refuses a read older than the
  acknowledged version), 8 (an inserted measurement's photo is checked again
  in its transaction), 11 (a moved photo's dropped removal also retires its
  baseline on the old observation), 14 (an unanswered removal stops only its
  observation's removals), 15 (the S3 backfill leaves only a disputed row
  without a baseline), 16 (Apply downloads a measurement under a photo it
  links), 18 (linked photos adopt `ingest_method` again; Apply's download
  copies it), 19 (an inserted measurement's baseline records its own local
  id). Open: 1 (P1: the keep-only mark lives in the source observation's
  baseline, so deleting or unlinking that observation after a move drops
  it; a durable per-row mark is a SQLite persistence change: owner
  decision), 2 (P1, rare: an inventory refusal, `too_large` or
  `foreign_child`, stops that observation's whole push, a privacy narrowing
  included; a child-only refusal path is a follow-up), 9 (crash between
  inserting a cloud photo and installing its cloud id: R2b's staged
  installs), 10 (a review of a linked child the cloud no longer holds is
  offered under its local key in the dialog, so Apply cannot end it; needs
  the dialog to carry the reviewed cloud key: follow-up), 12 (create
  recovery after a restart and a later local edit: pre-existing S4b path,
  follow-up), 13 (an unmaterialized cloud-only photo has no persisted retry
  marker: R2b), 17 (anchor retirement still reads measurements by REST:
  R2b's anchors).
- *Round 2 on `41a819b`:* 14 findings (5 P1), verified by reading the
  code; not fixed (the two-round limit; serious findings kept coming, so
  the stage stops here for a design decision). Confirmed: 2 (the
  reclassification still guesses intent from an ambiguous record: a moved
  file-less photo's real removal is marked done, and an old-build observed
  removal whose local image survived stays pending), 3 (a photo whose
  cloud apply is refused by a review opened meanwhile is not left out of
  the byte pass), 10 (Upload in B cannot withdraw a keep mark stored in
  A's baseline), 11 (a recompute offered for non-spore measurements rolls
  back the whole Apply: `no_statistics_source`), 13 (a measurement kept
  only in the cloud is checked for its photo before the keep choice, so it
  schedules download retries). Plausible: 1 (a push's measurement decision
  read before a concurrent Download from Cloud commits is sent unchecked:
  the authorization does not recheck the local row and baseline), 4 (the
  observation-wide media signature acknowledges a held photo's or a
  concurrently replaced photo's bytes), 5 (restoring a missing file races
  the user restoring the original), 6 (legacy measurement recovery races a
  photo move), 7 (a concurrent pull and Download from Cloud can both insert
  a keyless cloud measurement), 9 (a second unanswered removal escapes at
  `settle_child_ops`), 12 (the child-change cursor can advance past an
  observation whose inventory read failed), 14 (anchor failures are not
  propagated into the pass). Rejected for real profiles: 8 (needs a
  database migrated by the unreleased S3 build).
- *What the rounds say about the design.* Most remaining defects are not
  in the per-row decisions but around them: (a) decisions read outside the
  transaction that commits or authorizes them, with several sync entry
  points able to run on one observation (push, pull, Download from Cloud,
  Apply), so each commit needs a recheck of what it decided on (as
  `child_state` does for Apply) or one per-observation sync lock; (b)
  observation-wide side channels that survive beside the per-row records:
  the local media signature, keep-only marks inside observation baselines,
  and the legacy removal queue whose records do not say whose intent they
  carry; each wants a per-row record (a SQLite persistence change: owner
  decision); (c) the byte pass still outside the reconciler (R2b), so a
  photo's hold must be copied into a skip set instead of being one
  decision.

**R2c (2026-12-22, done to the review limit; commits `7e50c05` (schema),
`6a950b2`, `29a3c6b`, `bc56894`, `75228e0`, `7f0aca7`, `826bb22` (contract),
`d6eba77` (challenge round 1 fixes), and the docs commit after them).** Owner
decisions of 2026-12-22 (§11.7 item 9): one sync lock and per-row records
(§10.5).
- *One sync lock* (`utils/cloud_sync_impl/sync_lock.py`, `6a950b2`): a
  re-entrant process-wide lock plus an OS file lock (`fcntl.flock`;
  `msvcrt.locking` on Windows) on `<database>.sync-lock`, taken by
  `sync_all`, `push_all`, `pull_all`, `resolve_conflict`, `apply_resolution`
  (waits up to `APPLY_SYNC_WAIT_SECONDS`, 30 s), `materialize_cloud_media_for_observation`,
  `backfill_public_spore_mosaics` and `recreate_uncertain_creates`. A file
  lock, not a SQLite lease: released by the OS when the process ends (no
  stale lease), no write transaction held for the length of a sync, and it
  excludes a second app instance on the same profile. A refused entry point
  raises `SyncBusyError` before reading anything; the observations tab shows
  it as "Sporely Cloud sync already running..." (existing translated text).
  `get_conflict_detail` (read-only) and "Import to this computer" are not
  under the lock (see open items).
- *Deleted thanks to the lock* (`git grep -w` over `utils database tools ui
  tests`: zero): the baseline-revision recheck of `commit_sync_result` and
  `record_save_attempt`, `SyncGuard.baseline_revision`,
  `_current_baseline_revision` and the six guard refreshes after the push's
  own baseline writes, the attempt's `baseline_revision` binding (two
  writers), the unused `expected_baseline_revision` parameter,
  `test_two_sync_results_from_one_read_never_both_commit`. Kept: Apply's own
  revision, child-state, marker and review checks (a sync may run while the
  dialog is open), version pins (cloud changes), B2 edit guards (user
  edits), outstanding-record checks (restarts). The "settled meanwhile"
  checks of `child_writer`/`child_identity` (2–3 lines each) were kept as
  cheap self-consistency checks.
- *Per-row records* (§10.5): keep-only marks per local row (`29a3c6b`;
  deleted `_prune_local_keep_entries` and two tests of its failed read),
  removal intents with the one-time conversion (`bc56894`; deleted
  `reclassify_observed_remote_removals`, its marker, its call and test, the
  `fresh_intent` parameter), per-photo media signatures (`75228e0`; deleted
  `_cloud_local_media_signature_key`, `_SETTING_CLOUD_LOCAL_MEDIA_SIG_PREFIX`,
  `Rebase.clear_settings`).
- *Findings fixed* (`7f0aca7`): part-2 round 1 items 1 (keep mark per row),
  2 (an inventory refusal sends the narrowing alone, and after challenge
  round 1 resolves an outstanding save first), 10 (a linked child the cloud
  observation no longer holds: Apply decides it under its cloud key too,
  ends that review and the stale link); round 2 items 2 (removal intents), 3
  (a refused cloud apply leaves the photo out of the byte pass), 4
  (per-photo acknowledgement; held, reviewed, failed and replaced-during-push
  photos keep their previous entry), 9 (a second unanswered resend stops its
  observation), 10 (keep mark per row), 11 (recompute offered only with
  spore measurements), 12 (a refused pull read clears `synced_at`), 13
  (kept-in-cloud measurement skipped first). Disappear with the lock: round
  2 items 1 and 7 (no second sync path runs during a push or pull). Mapped:
  round 1 item 9 and round 2 item 5 (file installs) and 14 (anchor failures)
  to R2b; round 2 item 6 (legacy measurement recovery racing a user's photo
  move: a user action, not covered by the lock) to R2b's per-row byte
  operation; round 1 item 12 (create recovery after a restart and a later
  edit) to R5; round 1 items 13, 17 to R2b as before.
- *Measured* (`git diff --shortstat e1559b7 d6eba77`): `utils/` + `database/`
  +925 −292, net +633 (the lock ~140, the three tables and conversions
  ~350, the findings fixes ~140). Tests +960 −107; new
  `tests/test_sync_r2c_lock.py` (7 tests, 10 cases),
  `tests/test_sync_r2c_records.py` (16), `tests/test_sync_r2c_migration.py`
  (11, 12 cases), `tests/test_sync_r2c_findings.py` (6).
- *Verification.* Full suite (`pytest -n auto tests database`, screenshot
  tests excluded) before each push; last on `d6eba77` before its facade
  fix: 10 961 passed, 60 skipped, 6 xfailed (the one failure, a missing
  facade re-export, fixed and its test rerun). Migration tests from a
  `c46cee9`-shaped and an R2a-shaped synthetic profile with
  `foreign_keys = ON` after each step (passing and refused inserts),
  idempotence and an injected failure. Fakes and in-memory doubles only; no
  live Supabase; the Windows lock branch is not run on Windows.
- *Behaviour changes.* A second sync entry point is refused while one runs
  (Apply waits up to 30 s). A "keep only on this device" choice survives
  unlinking or deleting its source observation and an account reset. An
  older build's removal of unknown origin is sent only against a versioned
  baseline the row still holds, otherwise reviewed; one the cloud already
  removed completes silently. A pull's own deletion of a photo records an
  observed (done) removal. Apply forgets only the chosen photos' media
  signatures. A refused child read still sends a privacy narrowing. A
  statistics recompute is not offered for non-spore measurements.
- *Codex challenge (gpt-6.2-astra), round 1 on `826bb22`:* 12 findings (8
  high), verified. Fixed in `d6eba77` with regression tests where practical:
  1 (unknown removals need a versioned baseline), 2 (no convergence over a
  queued removal), 3 (outstanding save resolved on an inventory refusal; no
  test), 7 (a replaced file owes media work), 8 (keep marks and intents
  converted on first use), 9 (settle no-answer stops the observation), 10
  (keep-cloud refused after a download), 12 (link triggers end keep marks),
  and the Windows lock test. Mapped: 4 (database folder changed during a
  sync; the lock path is fixed at acquisition) to R5; 5 ("Import to this
  computer" inserts and links outside the lock) to R5; 6 (per-photo byte
  outcomes of preparation and upload) to R2b; 11 (re-uploading a linked
  child whose cloud row moved away needs a new `sync_key`, which is
  immutable by contract) to the owner.
- *Round 2 on `d6eba77`:* 12 findings (8 high), verified by reading the
  code; not fixed (the two-round limit; serious findings kept coming).
  Confirmed: 1 (a metadata choice for a photo with a queued removal of
  unknown intent ends its review and writes the versioned baseline that
  then lets the removal through: Apply cancels removals only for download
  and keep-cloud), 5 (first use: `kept_local_ids` reads no table before any
  self-healing call creates it, and `forget_cloud_binding` deletes a
  baseline before its self-healing retry), 7 (same-size replacement: the
  preparation comparison drops `mtime_ns`, pre-existing), 8 (materialize
  and pull acknowledge every photo's current signature, so a file replaced
  during a download is acknowledged without an upload), 10 (first-use
  signature writes overwritten by the later startup conversion), 12 (a
  kept-in-cloud spore measurement still counts as a recompute source).
  Confirmed, safe direction: 4 (an R2a or `c46cee9` record that was
  observed, then re-queued by a local cloud-copy removal, keeps the cloud
  key and is classified observed: the user's removal is dropped, nothing is
  deleted). Plausible: 3 (a storage object replaced with `row_version`
  unchanged: storage keys are unversioned, D6), 6 (an ordinary outstanding
  save resent while a narrowing waits: V8 allows settling, but the resend
  carries content), 9 (a push stamps `synced_at` over a refused pull's
  retry), 11 (a symlinked database path gets a second lock file). Rejected
  for real profiles: 2 (needs an R2a in-flight tombstone record; no real
  profile has R2a tables).
- *What the rounds say about the design.* (a) **Removals of unknown origin
  need a user decision, not evidence rules.** Each evidence rule (content,
  then version) was defeated by another path that writes the evidence (a
  converge, a metadata choice) or by a column the version does not cover
  (storage keys). The dialog has no "remove from cloud" choice, so a review
  can only cancel the removal or leave it. Owner decision below. (b) **Media
  acknowledgement must come from per-photo operation outcomes**, not from
  "the local state at the end of a pass" with exceptions: per-photo storage
  removed the observation-wide record, but the push, pull and materializer
  still acknowledge what they read at the end. This is R2b's byte operation
  (file generation with a digest, acknowledged by the operation that sent
  or installed it), not a fix to R2c. (c) **The self-healing first-use path
  is a second migration entry point** that keeps producing gaps (rounds 1
  item 8 and 2 items 5, 10). Proposal: a sync refuses to start until the
  startup migration's R2c markers exist, and the self-healing path no
  longer creates R2c tables. (d) The lock held: no finding needed a second
  sync path; the remaining lock gaps are outside it (a profile switch, the
  UI import, a path alias), all R5.
- *Owner decisions* (open). (1) Removals of unknown origin: never send
  them automatically; the review offers "Remove from cloud" or "Keep" (a
  dialog change), or complete them silently (the photo stays in the cloud).
  (2) Refuse to sync on a database the startup migration has not migrated
  (drop R2c's self-healing creation). (3) Re-uploading a linked child whose
  cloud row moved to another observation: a new `sync_key` (an identity
  fork, against the immutability rule) or keep-only.

**R2c owner decisions implemented (2026-12-22; commits `897006e`, `988946d`,
`507a99a`, `0a3f6f7`, `cf63736`).** §11.7 item 10.
- (1) Removals of unknown origin are never sent: the conversion completes
  every pending `observed`/`unknown` record; the sender completes one met
  later without a write. Deleted: the evidence rules
  (`_acknowledged_row_version`, the `photo_removal_intent_unknown` review)
  and the R2a reclassification undo (`_R2A_RECLASSIFIED_MARKER`).
- (2) One migration entry point: the `_self_healing` decorator (47 uses),
  the `backfill`/`convert` parameters and `load_save_attempt`'s first-use
  conversion are deleted; `exclusive_sync` refuses a database without the
  three R2c markers (`SyncMigrationMissingError`, its own translated status
  line). `image_tombstones` is created with its intent column. R2c round 2
  items 5 (first-use reads; the `forget_cloud_binding` retry) and 10
  (first-use signatures overwritten) disappear with it. Hand-built test
  schemas now run the startup migration (`migrate_sync_state`).
- (3) "Upload" for a linked child whose cloud row moved away is recorded as
  kept only on this device (its stale link ends).
- R2c round 2 items fixed: 7 (`mtime_ns` kept in the preparation
  comparison), 12 (a measurement kept only in the cloud is no recompute
  source).
- *Measured* (`git diff --shortstat c136e33 cf63736 -- utils database`):
  +127 −191, net −64.

**R2b part 1 (2026-12-22, done; commits `c32cf0d`, the round-1 fixes and the
docs commit after them).** R2b was split (AGENTS.md "propose stages"): the
per-photo byte operation is part 2.
- *Media acknowledgement from each photo's own outcome*
  (`ChildPass.media_outcomes`, `media_signature.acknowledge_photo_media`,
  `child_reconcile.acknowledge_child_media`): `sent`, `installed`,
  `metadata`, `pending`, `wait` (final). The reconciler records each linked
  photo's decision (an unsent local change waits; a media push's changed
  bytes are left `pending` for the byte upload, which reports `sent` or
  `wait` per photo); inserted and restored files are `installed`; a held,
  reviewed, failed or unsent measurement makes its photo wait; an unlinked
  photo with no bytes to send is `sent`. The entry stored: metadata as it is
  now only while the observation's revision and link are unchanged since
  the pass read them (checked again in the writing transaction), else as
  read before; the file read before the upload (`sent`), acknowledged
  earlier (`metadata`) or installed. An observation's assembled signature
  holds only the photos it still has.
- *Deleted* (`git grep -w` over `utils database tools ui tests`: zero):
  `_refresh_local_cloud_media_signature` (push, pull, create-local,
  materializer), `_files_changed_since`, `waiting_photo_ids`,
  `media_signature_acknowledged` and its edit-sequence forget,
  `pre_pass_media_signature`, the store's `skip` list,
  `_backfill_missing_exif_on_cloud_images` with `_exif_file_signature`,
  `_load_exif_backfill_state`, `_save_exif_backfill_state`,
  `_SETTING_CLOUD_EXIF_BACKFILL_STATE` (a downloaded photo's EXIF is patched
  per row before install), `_normalize_cloud_pulled_image_order`,
  `_cloud_pulled_image_order_key` (a pulled photo keeps the cloud's
  position).
- *Behaviour changes.* A push without media, or a pull, acknowledges a
  photo's metadata only with a file acknowledged earlier: a photo never
  acknowledged here stays unacknowledged until a media push (no dirty loop:
  the pull reads no local media change without an acknowledgement).
  Already-downloaded field photos without EXIF are no longer rewritten. A
  pulled photo may share a gallery position with a local one (no reorder,
  no position the next push would send as the user's).
- *Codex challenge (gpt-6.2-astra), round 1 on `c32cf0d` (range
  `c136e33..c32cf0d`):* 13 findings (11 high), verified. Fixed with
  regression tests: 1 (every removal delivery's authorization requires a
  `local` record), 2 (an `unknown` record of a photo still held here is
  dropped, at conversion and by the sender, so the photo reads as uploaded,
  not deleted), 3 (the completion is conditional: a removal the user made
  meanwhile stays queued), 4 (`tools/sync_b2_repair.py --apply` refuses an
  unmigrated profile: one entry point), 6 (a linked microscope photo is not
  "no bytes" by its type), 10 (an acknowledgement is bound to the cloud id
  and link generation), 13 (no separately allocated gallery position).
  Mapped to R2b part 2 (pre-existing byte-pass behaviour the per-photo byte
  operation replaces): 5 (an installed file replaced before the
  acknowledgement: the install must return the generation it installed), 7
  (a missing prepared-file digest lets `synced_at` stand in for a content
  match), 8 (an external file replacement on a clean observation is never
  visited), 9 (a failed full-resolution original has no own outcome). For
  the owner: 11 (decision (3)'s consequence: the kept source copy holds the
  `sync_key`, so the moved row cannot be imported under its destination on
  this device; it needs a destination identity review or a second identity
  for the kept copy). Mapped to R5: 12 (the database path can change between
  the migration check and the lock; same as R2c round 1 item 4).
- No second round: round 1 confirmed that the remaining risks sit in the
  byte pass that part 2 replaces, not in the acknowledgement rule.
- *What the round says about the design.* The acknowledgement rule held;
  every finding about it is an input it trusts from the byte pass (a
  `synced_at` standing in for a digest, an install without its generation,
  a preparation failure without a photo outcome). That is part 2's
  argument: the photo's byte operation must produce its own outcome and
  file generation.

**R2b part 2 (as proposed before it was implemented; record below).** Bytes as the photo's operation:
- the byte upload (key reservation, derivatives, original, attach) as one
  per-photo operation record (`observation_sync_child_ops`, ops `create` /
  `attach_bytes`, the reserved key and staged digest in `sent`), authorized
  before any reservation, its outcome and file generation (size,
  `mtime_ns`, sha256) the acknowledgement; the original upload with its own
  outcome;
- the reconciler calls it per photo, so the observation-wide preparation
  callback becomes per photo (a UI change in `ui/observations_tab.py`) and
  the skip lists `decided_photo_ids`/`decided_image_ids` and
  `CLOUD_SYNC_SKIP_PREPARE_IMAGE_IDS_KEY` go;
- staged replacement installs through `sync_pending_file_installs` (V2),
  returning the installed generation; startup completion;
- anchors as rows of the reconciler (`_ensure_metadata_anchors_for_public_spore_observation`
  and the retirement pass go; anchor failures are row outcomes);
- the push's observation-wide fast-path flags (`image_render_unchanged`,
  `tombstone_cleanup_only`, `metadata_only_image_sync`) replaced by the
  per-photo byte decision; an externally replaced file is found by its
  generation on a media sync;
- deletion targets: the observation-wide body of
  `_push_images_for_observation`, `photo.anchor_metadata`,
  `photo.upload_rollback`.
No SQLite schema change is expected (the operation and install tables
exist); if one is needed it comes to the owner first.

**R2b part 2 (2026-12-22, done; commits `00554a7`, `6f5e38b`, `3f4a139`,
`98400be` (challenge round 1 fixes), the round 2 regression fix and the
docs commit after them).**
- *Each photo's bytes are its own operation in the child reconciler.* A
  media push (`reconcile_child_photos(send=CHILD_SEND_ALL)`) seeds the
  storage intent, decides the anchor rows, then each photo's row and bytes:
  `image_push.bytes_owed` returns create (the pending-upload rule selects an
  unlinked photo), attach (a row without a key, or a promotion whose
  reserved key never got its bytes, resumed), replace (the file is not the
  generation acknowledged here; no acknowledgement is no match) or original
  (the row names no original), with the file generation it read (path,
  size, `mtime_ns`, sha256); `image_push.push_photo_bytes` prepares that one
  photo (the UI's per-photo `prepare_cloud_sync_image_upload`), creates the
  row or reserves the key, uploads, confirms (version-pinned) and links,
  then sends the original. Its outcome `sent`, with the generation the
  decision read, is the photo's acknowledgement; a failure or hold is that
  photo's (`ctx.fail`/`ctx.hold`, `wait`).
- *Anchors as rows* (`child_reconcile._reconcile_anchor_rows`, also before
  the measurement repair and in the mosaic backfill): created or linked per
  row; a linked anchor's `metadata_purpose` by that row's ordinary pinned
  PATCH (review lock and privacy hold apply); an owner-sync parent retired
  from the inventory's measurements (no REST read, R2a part 2 round 1 item
  17); a row linked here without a write to an existing byte-backed row is
  never written (legacy recovery).
- *Staged installs* (V2): a missing file is downloaded to a new path, never
  at the row's own path, recorded with the old generation, and the row
  pointed at it in a second commit only while the old file is unchanged, the
  row and binding are the same and no review locks it
  (`sync_commit.install_downloaded_photo`); a file that reappears during the
  download is kept; startup drops an interrupted install, both files kept
  (`drop_interrupted_file_installs`, in `init_database`: the record holds no
  binding or review to check the switch against).
  The install, and a pull's insert, return the generation they installed.
- *Replaced files revisited:* a media sync's preflight stats every linked,
  acknowledged photo and marks the observation's child work pending when a
  file moved (`pending_images.mark_observations_with_replaced_photo_files`).
- *Codex R2b round-1 items resolved:* 5 (the install returns its
  generation, which is acknowledged), 7 (no `synced_at` stand-in; the
  prepared-file digest settings are gone), 8 (the per-photo file check), 9
  (a failed original is the photo's failure and stays owed while the row
  names none). Item 11 waits for the owner (not implemented).
- *Deleted* (`git grep -w` over `utils database tools ui tests`: zero, the
  contract's "removed" list aside): the observation-wide body of
  `_push_images_for_observation`, `_ensure_metadata_anchors_for_public_spore_observation`,
  `_ensure_metadata_only_microscope_images_for_observation`,
  `_observation_has_owner_sync_candidates`, `_retire_unneeded_owner_sync_parent`
  (now the per-row `retire_unneeded_owner_sync_parent`), `_ensure_child_pass_anchors`,
  `CLOUD_SYNC_SKIP_PREPARE_IMAGE_IDS_KEY`, `decided_photo_ids`, the fast-path
  flags `image_render_unchanged` / `tombstone_cleanup_only` /
  `metadata_only_image_sync` with `_local_media_prep_diagnostics`,
  `_local_media_signatures_match_ignoring_tombstoned_images` and their field
  sets, `_local_image_source_bytes_unchanged`, `_stored_local_media_signature_image_stats`,
  `_select_remote_image_identity_candidate`, `_outstanding_child_units`,
  `PHOTO_PENDING`, the prepared-file digest family
  (`_load_`/`_store_`/`_clear_cloud_image_file_signature`,
  `_file_content_signature`), the UI's `_collect_cloud_sync_image_rows`,
  `_prepare_cloud_sync_image_uploads_threadsafe`,
  `prepare_cloud_sync_image_uploads` and `_cloud_sync_prepare_skip_ids`, and
  the legacy write paths `photo.anchor_metadata` and `photo.upload_rollback`.
- *Measured* (`git diff --numstat 5219144 3f4a139 -- utils database`):
  +926 −1806, net −880.
- *Behaviour changes.* A created photo is linked as soon as its row exists;
  a failed upload keeps the row and its key, the photo stays linked with
  its file owed (the web shows a row without bytes until the next media
  sync uploads). A linked photo never acknowledged here is
  uploaded once to its row's key. With original sync on, a visited photo
  whose row names no original sends it. Per-image "Checking/Uploading cloud
  image n/m" progress and the `images_skipped_already_synced` counter are
  gone (one "Uploading cloud image <id>" line per upload). A too-large
  original's warning is logged, not reported. No SQLite schema change.
- *Deviation from the proposal.* The upload is not wrapped in a new
  `attach_bytes` operation record authorized before the reservation: the
  create (POST with the reserved key) and the confirmation PATCH keep their
  own operation records, and the Worker upload between them is covered by
  the create marker and sync-key adoption. A record spanning the upload
  would need settlement rules for an authorized-but-unsent unversioned write
  (today that settles as uncertain and holds the photo); not added.

- *Codex challenge (gpt-6.2-astra), round 1 on `3f4a139`:* 16 findings (10
  high), verified. Fixed in `98400be` with regression tests where practical:
  1 (binding, review and privacy read again before the create/reservation
  and before the object), 3 (photo and anchor links conditional on the
  unlinked photo of that observation), 4 and 16 (a created photo is linked
  as soon as its row exists; an adopted own row sends its original), 5 (an
  original that returns no key is a failure), 7 and 8 (a reappearing file
  is kept; startup drops an interrupted install), 11 (the pending-image scan
  keeps file receipts; a re-stored entry keeps its digest), 12 (bytes that
  went are the photo's receipt while a held measurement waits), 13 (one
  source file for decision and preparation), 15 (an anchor's purpose write
  updates the pass's row). Not fixed: 2 (legacy recovery provenance is not
  persisted: needs a schema column, owner), 6 (rollback of another
  desktop's completed object: multi-device, pre-existing), 9 (a swap during
  preparation), 10 (automatic anchor retirement races a remote
  measurement: needs a server predicate, pre-existing), 14 (linked photos
  with no receipt are not scanned).
- *Round 2 on `98400be`:* 17 findings (12 high), verified by reading the
  code; two were regressions of the round-1 fixes and are fixed with tests
  (1: a receipt from before the photo had a cloud row vouched for the new
  row's missing object; the link commit of a create forgets it. 15: the
  first byte receipt of a waiting photo acknowledged its unsent
  measurements; it now carries the file only). Not fixed (the two-round
  limit): 2 (an anchor purpose write before classification can create the
  missing baseline that turns a review into a send), 3 (the checks are not
  repeated inside the uploader before each Worker request; the
  original-only branch has none), 4 (an unchecked promoted anchor whose
  thumbnail failed keeps its object), 5 (an already linked anchor's
  validation can relink a photo moved after the read), 6 and 7 (legacy
  provenance; object pairs of two desktops on one key), 8 (an original key
  reserved before a crash counts as uploaded), 9 (the path switch commits
  before its receipt; an installed derivative keeps `local_canonical`), 10
  (one snapshot for upload and receipt), 11 (the create's acknowledgement
  does not install the photo link before the cover request), 12 (retirement
  race), 13 (a pull skips a photo whose object is not uploaded yet), 14
  (receipts persisted only at the end of the observation), 16 (one source
  resolver for preparation, acknowledgement and scan), 17 (the reappearing
  file check runs before the write lock).
- *What the rounds say about the design.* (a) **The byte operation needs
  a durable record of its own**: findings 1, 8, 9, 11, 14 (round 2) and 2
  (both rounds) are all "the receipt or provenance lives in memory or in a
  separate commit from the effect". A per-photo byte record (reserved key,
  staged digest, state, provenance; the proposal's `attach_bytes` record
  spanning the upload, with settlement rules for an authorized-but-unsent
  unversioned write) committed with the link/install would close them; it
  is the deviation above, and it may need schema (legacy provenance does).
  (b) **Authorization must sit at the Worker boundary**, not before the
  pass (round 2 item 3): the uploader should receive the expected binding
  and recheck selection, review and privacy before each request. (c)
  Multi-device object pairs on one key (round 1 item 6, round 2 item 7)
  and automatic retirement need server help (D6-style object generations,
  a server predicate for "no measurements"). Owner decision needed on
  whether (a) is done before R3 (it touches V1/V2 and likely schema).
  (Answered 2026-12-22, §11.7 item 12: no byte record; (b) is fixed in part 3.)
- *Owner decision 11 (show a review), not implemented; mapped to R5.* What
  it needs: the pull meets a cloud photo or measurement whose `sync_key`
  the kept source copy holds (`classify_remote_sync_key` → linked/held) and
  records a review on the destination observation's cloud unit
  (`photo:<cloud id>`, reason `key_held_by_kept_copy`) instead of the skip
  note. The dialog's cloud-only row today offers "Download" and "Keep in
  the cloud"; "Download" would insert a second local row with the same
  `sync_key`, which the key rule refuses, so that choice would strand the
  review. Choices that resolve it without a second identity: "Keep in the
  cloud" (exists: the destination never downloads it, the kept copy stays
  here) and a new "Move this device's copy here" (relink the kept copy to
  the cloud row in the destination observation: a move of the local row
  plus a link installation, with its baseline from the shown row). The
  second is new dialog behaviour and a new rebase kind, so per the owner's
  condition it is proposed here, not built. No schema change is expected
  (review reasons and units exist).

**R2b part 3 (2026-12-22; round 2 findings, triage; commits `d8a9131`,
`b243f91`, `e2a86e1`, `dfdaa0f`, `2055975`, `dcf9084`, `e487665`, the
review fixes and the docs commit after them).** Owner decisions §11.7 item 12.
- *2, a write establishes no baseline* (`reconcile_child._acknowledged_baseline`):
  the fallback that took the row as read as the first baseline is deleted.
  It covers every unclassified write (an anchor's purpose, a restore, a
  settled lost answer), not only the purpose PATCH.
- *3, one byte check* (`image_push.require_photo_bytes_allowed`): selection,
  row and binding, review lock and privacy hold, read as the last step of
  every object's request, after its bytes are hashed
  (`SporelyCloudClient._photo_upload_worker`, the only way the uploaders get
  the Worker client, sets its `before_write`), and before a row create, a key
  reservation or an original's key. The two copies of the selection check in
  the uploaders and three in `image_push` are gone.
- *4, unwanted bytes of an unfinished promotion* (`anchors.release_unwanted_promotion`):
  the promotion marker now lives until this device counts the photo as
  uploaded; while it names the row's key and the bytes are not wanted, a
  push (with or without media) deletes both objects and demotes the row to
  the file-less anchor. An unconfirmed deletion keeps the reservation and
  the marker, and the photo fails and is tried again. Unchecking such a
  photo marks its observation pending.
- *5, a linked anchor is never linked again*: the relink and
  `_reconcile_local_image_cloud_id` (no other caller) are deleted; the
  removal of an anchor row is cancelled in one statement, only while the
  photo is still linked to that row in that observation.
- *8, a bound original key is still owed*: the Worker compares the upload
  key with the row (`verifyImageRowMatchesUpload`), so attaching after the
  PUT is refused by the server. The key is recorded locally as unconfirmed
  before it is bound (`settings`, like the promotion marker; no schema
  change) and cleared when the PUT is confirmed; the original stays owed
  while the row names that key. A key that is already bound is looked up in
  storage first (`probe_object_status`): a stored original is confirmed,
  never written over. Releasing a key is conditional on it.
- *Two blockers found by the triage, fixed*: 9 (an installed download
  commits its file receipt with the path switch; before, a held measurement
  was enough for the next media sync to upload the downloaded copy over the
  cloud's object) and 13 (a pull that finds a row without its object clears
  the observation's synced time and looks again).
- *Behaviour changes.* Unchecking is honoured between the full object and
  the thumbnail. A photo whose object is permanently missing from storage is
  asked for by every pull (one inventory read and one request per sync for
  that observation).
- *Codex review* (gpt-6.2-astra, high; the diff `18e569e..e487665` and the
  release bar): 9 findings, 8 called blockers; verified. Fixed, each with a
  regression test except 2: 1 (a retried original could overwrite a stored
  one with a lesser local copy: a regression of the item 8 fix), 3 (a
  widening waits for the unwanted bytes of an unchecked photo:
  `disclosure._unwanted_promotions`), 4 (an interrupted original of a
  settled observation was never visited again), 7 (the Worker's real 404,
  `media_not_found`, was not recognized as a missing object, so item 13's
  retry never ran against it), 9 (a push stamped the synced time a pull had
  cleared for its retry). Fixed although only milliseconds wide, because the
  fix is small: 5 (the removal sender's own cancellation raced a move), 6
  (the check now runs after the hash). 2 is a limit (a release that matched
  no row was recorded as a demotion), fixed in one line. Rejected as a
  blocker: 8 (retry for a *linked* photo whose object is missing): a linked
  photo was downloaded or uploaded here, so its object is not on its way
  from the phone; a permanently missing one would be asked for at every pull.
- *Measured* (`git diff --numstat 18e569e -- utils database`): +274 −224, net 50.
- *Verification.* `tests/test_sync_r2b_round2.py` (24 cases; the tests of
  items 2, 3, 4, 5, 8, 9 and 13 fail on `18e569e`). Full suite (`pytest -n
  auto tests database`, screenshot tests excluded): 11 001 passed, 60 skipped, 6 xfailed. Fakes and
  in-memory doubles only; no live Supabase or Worker.

**R3 (2026-12-22, implemented; commits `daaafed`, `cd87e50`, `549568e`,
`660ce7a`, `99f787d` and the docs commit after them).** Owner
decisions §11.7 item 13.
- *Jobs* (`job_inputs.py`, `jobs.py`). One set of input rows for the mosaic
  and the summaries: linked measurements on a linked microscope photo that is
  not removed. Owed = no verified output for the binding and the current
  digest (`observation_sync_job_outputs`); absence is owed. A run reads the
  inventory after the child writes, checks inputs, reviews, outstanding child
  writes and the privacy hold in the transaction that starts it and again
  before each write, and records the digest only after reading back what is
  served.
- *Mosaic* (`spore_mosaic.py`). Every atlas not proven to show only current
  inputs is deleted, object then row, before anything is rendered. Proof: the
  tile count recorded for that storage key, else every cell without a tile is
  blank in the stored atlas. A replaced atlas's object goes while the row
  still names it. What this desktop verified is kept in the existing column
  `observations.mosaic_signature` (`<digest>:<tiles>:<key>`).
- *One save.* Before the children; after them and the jobs when its only
  disclosure changes are this device's widenings. A widening is refused in
  the recording transaction and at each delivery, and never resent by a later
  sync (settled and decided again).
- *Privacy hold.* Compares with the cloud row this sync read; no read, held.
- *Cover keys* (`jobs.refresh_cover_keys`): a comparison in every push of the
  observation.
- *Deviations from §11.4.* (1) The save goes before the children unless it
  only widens ("narrowing; child operations; jobs; one save" would hold every
  child write behind a narrowing for one more sync). (2) A landed narrowing
  keeps its receipt on the visibility review (`_NARROWING_LANDED`, private to
  the save scheduler): without it the same edit would be sent again over the
  web's later widening. The hold no longer reads it. (3) The jobs' digests
  come from the local rows; the inventory decides which of them the cloud
  holds, and holds the jobs when one differs.
- *Deleted* (`git grep -w` over `utils database tools ui tests`: zero, the
  migration's `DROP TABLE` and its test aside): `observation_sync_pending_jobs`
  with `record_`/`acknowledge_`/`rebind_pending_jobs`, `pending_jobs`,
  `disclosure_jobs_pending`, `JOB_KINDS`, `DISCLOSURE_JOBS`,
  `MEASUREMENT_JOBS`, `_CREATE_JOBS`, `S4_MIGRATION_MARKER`,
  `record_jobs_owed`, `_delivered_mosaic_exists`, `_send_held_widening`,
  `_hold_widening`, `held_units`, `children_done`, `only_units`,
  `_mosaic_inputs_unsent`, `_reconcile_missing_spore_summaries`,
  `NARROWING_SAVED`, `_narrower_disclosure_fields`, `_narrowing_target`,
  `backfill_public_spore_mosaics` with `utils/cloud_spore_mosaic_backfill.py`,
  `diagnose_public_spore_mosaic_gates`, `_remote_mosaic_row_exists`,
  `_load_spore_mosaic_eligible_rows`, the `_load_`/`_store_`/`_clear_`/
  `_current_local_mosaic_signature` family, `load_measurements_with_context`,
  `_set_observation_media_keys`, `_restore_missing_observation_media_keys`,
  `_observation_supports_media_keys` and the write path `observation.cover_keys_restore`. (`_audience_narrowing_landed`
  and the `observation_sync_narrowing` table did not exist any more.)
- *Codex challenge* (gpt-6.2-astra, high), round 1 on `549568e`: 15
  findings, 13 called blockers; verified by reading the code. Fixed with
  tests in `660ce7a`: 1, 2, 3, 5 (its photo half), 6, 7, 8, 9, 10, 11 (an
  observation the push visits), 14, and the limits 4 and 15. Not fixed: 5's
  second half (a measurement deleted here has no cloud deletion, pre-existing),
  12 (the statistics text, owner question below), 13 (more than 1 000 summary
  contexts of one observation: not reachable). Round 2 on `660ce7a`, limited
  to those fixes: 12 findings, 9 called blockers. Fixed with tests: 1 (a
  removed cover published by a Refresh), 2 (a file without a receipt), 3 (the
  phone's narrowing read with the children), 4 (a check before each mosaic
  write), 5 (evidence bound to the storage key), 6 (a filtered input set is
  never "matching"; an exact blank test), 7 (a decode failure never yields a
  lesser atlas), 9 (each ended edit keeps its receipt), 11 and 12. Limits: 8
  and 10 (table below). No third round (the agreed limit), so the round-2
  fixes are covered by tests only.
- *Behaviour changes.* A mosaic disappears while it is rebuilt after a spore
  was removed. A held widening waits for the next sync, with its reason in
  the sync result. A failed mosaic or summary is now a sync error and keeps
  the observation pending. The first media sync after the upgrade visits
  every measured observation (reads only when its mosaic matches). A legacy
  recovered photo's observation can get its missing cover. The manual mosaic
  backfill command is gone.
- *Measured* (`git diff --numstat 7d4ffd6 -- utils database`): +1209 −2515, net −1306.
- *Verification.* `tests/test_sync_r3_jobs.py`, `tests/test_sync_s4_migration.py`,
  `tests/test_sync_r2c_migration.py`; databases built by the `c46cee9` and the
  `7d4ffd6` code migrated once and again with foreign keys on (ad hoc, fake
  rows). Full suite (`pytest -n auto tests database`, screenshot tests
  excluded): 11 017 passed, 60 skipped, 6 xfailed. In-memory doubles only: no live Supabase or Worker, and
  the RLS cascade of a mosaic row delete was not run on the isolated stack.

*Triage of every open item against the release bar (§11.7 item 12).*
"Unsure" marks reachability that was reasoned from the code, not reproduced.

| Item (stage, round, number) | Verdict | Reason |
|---|---|---|
| R4 1.1, S4b 1.5 / 2.13: the privacy hold reads the local baseline, so a web re-widening after a landed narrowing is not seen before a child write | fixed in R3 | the hold compares with the cloud row this sync read, and holds without one |
| S4b 1.19, 2.14, 2.17, 1.17: a stale mosaic is served; a widening is released, or held for ever, on it | fixed in R3 | outdated mosaics are deleted before a rebuild; a job is done only when what is served was read back; a job that cannot be rendered here is done, and one that fails is named in the held widening's message |
| R2a part 1, 13: structured summaries aggregate measurements kept only on this device | fixed in R3 | both jobs read linked measurements on live linked photos only |
| S4a round 3: cover keys after a lost reorder | fixed in R3 | compared with the first photo at every media push of the observation |
| Unchecking a measured microscope photo whose upload **finished** keeps its bytes (second half of round 2 item 4; `push_observation_photo_removals` cancels the removal) | **follow-up straight after the release** (owner, §11.7 item 13 (f)) | one desktop; the unchecked photo stays readable in the cloud. Pre-existing in the released desktop; sporely-web's media-key-retirement plan, Stage 0b, then Stage 1 (`release_observation_image_bytes`) |
| §11.7 item 11, R2b part 1 item 11: a photo moved in the cloud while a kept copy holds its key | fixed in R5 | reviewed under the new observation, with "Move this device's copy here" |
| R2a part 2 1.12: create recovery after a restart and a later edit | fixed in R5 | reproduced; the dialog always resolved it (tests); a row that still holds what was sent is now linked from the operation record without a review |
| R0 challenge: logical restore resets every `row_version` | limit for release; a documented operational step (contract, "Restoring the cloud database"; not rehearsed) | needs an operator restore of production |
| R2c 1.5: "Import to this computer" runs outside the sync lock | fixed in R5 | it takes the lock and looks for the row again inside it |
| R2c 1.4, R2b part 1 item 12: the database folder changed during a sync | fixed in R5 | the folder switch takes the lock; the migration check runs after it is held |
| R2c 2.11: a symlinked database path gets a second lock file | fixed in R5 | the lock file is named by the database's real path (hard links aside) |
| R2c 2.3: an object replaced without a version change | limit | web and phone write a new key for a new file; needs a second desktop |
| R2c 2.4: an old build's cloud-copy removal classified observed | limit | nothing is deleted; the user can uncheck again |
| R2c 2.6: an ordinary outstanding save resent while a narrowing waits | limit; unsure | the resent save carries the audience it was authorized with, no wider than the cloud's |
| R2c 2.9: a push stamps `synced_at` over a refused pull's retry | limit; unsure | the refusals (`too_large`, `foreign_child`) stop the push's read too; the next child change is read again |
| R2c: the Windows branch of the lock is not run on Windows | release check | not a finding; run the app twice on Windows before a Windows release |
| R2a part 2 2.6: legacy measurement recovery races a photo move | limit | keyless legacy rows and a move in the same second |
| Stage review 8: a linked photo whose local file and cloud object are both missing is not looked for again | limit | its object was stored before the link; Download from Cloud asks again |
| R2a part 1 2.11, 2.13: upload facts over a key that moved back; a 401 re-dispatch after 15 minutes | limit | needs another writer on the same key; seconds against 15 minutes |
| R2b part 2 1.2 / 2.6: legacy recovery provenance is not persisted | limit; unsure | only a row without a `sync_key` written by another database; the worst case replaces that row's object with this desktop's copy of the same photo |
| 1.6 / 2.7: two desktops on one storage key | limit | two desktops |
| 1.9 / 2.10: a file swapped during its preparation | limit | the file must change and change back within one preparation |
| 1.10 / 2.12: automatic anchor retirement races a remote measurement | limit | web and phone create no measurements (`sporely-web` `src/` only counts them); two desktops |
| 1.14: linked photos never acknowledged here are not scanned for replaced files | limit | the file stays local and goes with the photo's next change |
| 2.1, 2.15 | fixed in part 2 | |
| 2.9: the installed file's `source_role` stays `local_canonical` | limit | its receipt is fixed above; with original sync on, the downloaded copy can be stored as the original of a photo that has none |
| 2.11: a photo deleted here between its create and its link | limit | one desktop, about one request wide; no bytes were sent yet. A file-less row stays in the cloud and can be removed on the web |
| 2.14: receipts persisted at the end of the observation | limit | repeats uploads after a failure; nothing is lost |
| 2.16: a photo with only `original_filepath` | limit; unsure | may upload again on each media sync; no profile with such a row is known |
| 2.17: the reappearing-file check runs before the write lock | limit | milliseconds, and both files are kept |
| R3 1.12: the free statistics text (`observations.spore_statistics`, written by the app and by a resolution's recompute) counts measurements kept only on this device | fixed in R5 | owner decision A |
| R3: a removed spore stays in the served mosaic while another photo or measurement of the observation is under review | fixed in R5 | owner decision B |
| R3 1.5 (second half): a measurement deleted on the desktop is not deleted in the cloud | fixed in R5 | owner decision C |
| R3 2.8: a synced observation without a measurement, signature or output record is not visited for a summary an older build failed to delete | limit | the released desktop deletes it in the sync that settles the deletion; any later edit of the observation cleans it up |
| R3 2.10: an atlas uploaded just before a crash and never named by a row, whose inputs then change | limit | it was never published; its key is not known to anyone |
| R3 1.13: summaries are read without paging | limit | more than 1 000 preparation contexts in one observation |
| R3: a mosaic copy cached by a browser or CDN outlives its deletion | limit | keys are served `immutable`; whether the custom domain caches them is not verified |
| R5 1.1: the cloud moves a photo between the read and the `DELETE` of one of its measurements: it is deleted under the new observation | limit | the user deleted that measurement here; milliseconds; the current web app and phone cannot move a photo. Closing it needs a server function |
| R5: a queued deletion whose photo moved ends when the user keeps the photo only in the cloud, or the photo is removed there | limit | the measurement stays with its photo in the cloud |
| R5: a photo moved in the cloud before this build pulled it is reviewed at the next cloud change of that observation, or at Download from Cloud | limit | the pull visits changed observations only |
| R5: a crash between the acknowledgement of a photo's create and its link, then an edit | limit | an adoption conflict the dialog resolves (tests) |

**R5 (2026-12-22, implemented; commits `9e61d60`, `e1008b7`, `7a9f59c`,
`9e7cc2a`, `fc8c49a`, `34d522b`, `d500fd9`, `7c95f9f`, `98505f4`, the merge of
`origin/main`, the Codex fixes and the docs commit after them).** Owner
decisions §11.7 item 14; schema §10.6.
- *Measurement deletions* (`measurement_tombstones`,
  `state.queue_measurement_deletions`, `child_reconcile.send_queued_measurement_deletions`,
  `reconcile_child.send_measurement_deletion`, child operation
  `measurement.delete`). Server facts (sporely-web `origin/main`, migrations):
  `spore_measurements` has no tombstone; owner `DELETE` policy and grant;
  mosaic tiles cascade, `spore_annotations.measurement_id` becomes NULL, the
  parent observation is touched; the write-block, brake and banned-writer
  triggers cover `DELETE`. Never run against the real server.
- *Moved photo* (`pull_identity.photo_held_in_another_observation`,
  `resolution._moved_photo`, `sync_commit._move_photo_here`). The current web
  app and phone have no way to move a photo between observations; the review
  guards rows another client or an operator moves.
- *Create recovery* (`reconcile_child.settle_create`): a row that still holds
  what the create sent is linked in the commit that ends the record; one with
  other values takes the reviewed adoption path, as before.
- *Closeout.* V2 has an AST test (`tests/test_sync_r5_committer.py`); the
  content writes outside the committer are a reviewed list. Remaining
  `LEGACY_PATHS` are the paths in use (observation wire, storage keys, media,
  derived rows, account tables, two tools): they keep their entries.
- *Deleted* (`git grep -w` over `utils database tools ui tests`: zero):
  `ADOPTION_LINK_REASON`, `adoption_review_open`, `_adoption_review_open`,
  `_adoption_link_under_review`, `child_writes_reviewed`,
  `delete_cloud_measurements_for_image` (two test doubles aside),
  `measurement.delete_for_photo`, `set_image_storage_path` (two test doubles
  aside), `children_review_lock`, `child_unit_locked`,
  `_reconcile_accepted_asymmetry`, `_merge_accepted_asymmetry`,
  `_counterpart_ids`, `_local_has_real_changes_since_snapshot`,
  `_observation_push_diff_fields`, `_analyze_measurement_changes`,
  `_local_statistics`, `restore_create_marker` and a dozen unused constants and
  helpers.
- *Codex challenge* (gpt-6.2-astra, high), round 1 on `98505f4`: 15 findings,
  12 called blockers; verified. Fixed with tests
  (`tests/test_sync_r5_challenge.py`): all but 1.1 (limit above). Three of
  the blockers need a photo moved in the cloud, which no current client does.
  Round 2, limited to those fixes: 11 findings, 7 called blockers; verified,
  all 7 fixed with tests (publishing reads its statistics text when it builds
  it, for that observation only; the replaced file's receipt is committed with
  the link; any keyed row with other values is reviewed; a deletion under a
  removed photo waits instead of ending; a calibration-only choice never
  touches the text; another database keeps its own tags). Its 4 limits: two
  files changed on both sides after a lost create keep both and upload neither;
  a missing photo owes the jobs again until its review ends (reads only); a
  refused move leaves an unused storage choice; a legacy
  `reference_database_path` is not moved beside an existing database.
  Round 3, on `a5a8a35` only: 12 findings, 10 called blockers; all 10
  reproduced and fixed with tests. (5–9) Create recovery has one rule: a row
  carrying the key is linked; its baseline is what was sent when the row is
  this create's (the values sent, or the storage key the create reserved),
  else none, so a restored backup's earlier upload is reviewed; a file is
  never sent over another cloud object, also when it was unreadable at that
  moment, and later edits go. (7, 10) A photo removed in the cloud is no longer
  a conflict of a push: the preflight never saw the removed row, and opened a
  collective `images` review that no dialog could show (any photo, not only a
  recovered one). (10) The dialog and the writers share one rule for what a
  review holds. (1) A widening asks this sync's read, not the removal record,
  whether a queued deletion's photo is live. (2, 4) The published statistics
  text is read in one statement when it is built. (3) The folders cannot be
  changed while publishing. (12) Opening another database refreshes the
  measurement categories. Limit (11): a deletion under a photo purged in the
  cloud stays queued, sends nothing and holds no widening. No further round.
- *Wire check (2026-12-22, `96870c0`, isolated stack at `20261218120000` with
  the real Worker source on a local runtime; no reset).* 46 scenarios, 42
  passed. Three failures were one blocker, fixed after it: a measured
  microscope photo removed on the web failed the anchor step at every sync
  after a desktop edit (`_reconcile_anchor_rows` now leaves a removed photo to
  its own decision); the affected scenarios pass on the rerun. The fourth is a
  known limit: a photo deleted here after its create's answer was lost, before
  the next sync, leaves its cloud row without bytes. Other limits: the
  statistics text still counts the spores of a photo removed on the web (the
  desktop keeps its copy); after a server-side photo move the old mosaic stays
  until the choice or that observation's next edit. Release condition 5 is met
  by it (owner `DELETE` of a measurement and of a mosaic, tiles cascade, Worker
  read and delete by the owner only).
- *Manual check, step 2 (2026-12-23, owner's test account).* A new photo with
  an AI crop and a capture time opened a review nobody caused: the create's
  answer gave `ai_crop_y1` as 0.12, the inventory as 0.11999999999999998, and
  crops were compared exactly. Crop edges now follow the rule the scale already
  had. Reproduced on the isolated stack without the fix (scenario 10), passes
  with it; the first harness had no photo with a crop.
- *Manual check, continued (2026-12-23, `e2d82a9`).* A second microscope photo
  with one spore synced without a review; the cloud holds both photos, all
  three measurements under the right photo, and the mosaic was rebuilt with
  three tiles. A Location edited on the web and on the desktop opened one
  review with exactly that field; the owner chose the cloud's value, and both
  sides ended with it.
- *Manual check, done (2026-12-24, `2cd166d`).* The same clash with this
  device's value chosen ended with it in the cloud. Then the first microscope
  photo was removed on the web and Location edited here: no error and no
  review, the cloud photo stays removed, the other photo and its measurement
  stay, and the mosaic was rebuilt with one tile. The desktop keeps its copy of
  the removed photo and its measurements, and the statistics text still counts
  them (n = 3), the known limit above. The manual check of release condition 3
  has passed with one desktop and the web; a second desktop was not used.
- *The 37 changed observations of the owner's profile (2026-12-24).* Their
  names agree on both sides; the desktop also holds the Sporely concept, which
  production's active release does not contain, so the server keeps the
  provider id. Checking what the first sync sends found a defect: naming the
  concept counted as a new taxon and cleared the red list category (21 of the
  37, in the cloud and then here), and observation 1523 lost its NorTaxa id.
  Fixed (`_same_taxon`, `_restate_cloud_tuple`); on the isolated stack
  (scenario 11) the cloud row stays unchanged, the row ends `synced`, and a
  full pull keeps both sides. No owner decision is left for them.
  The Codex review of the fix found two more losses, both fixed: a desktop
  that holds the same provider id without its original form blanked the
  cloud's (`NBIC:…`), and the name-only retry after a refused concept took
  another common name for another taxon and cleared the assessment. Known
  limits: picking a taxon in the desktop's dialog replaces the red list
  category with what the installed taxonomy says, also with none (the dialog
  shows it before Save); a pending concept from an older release, or a
  different concept under the same scientific name, can keep an assessment
  the web refreshed for that name.
- *Behaviour changes.* A measurement deleted here leaves the cloud, and the old
  scale bar when it is set again. A mosaic that shows a removed spore goes even
  while another child is under review. The folder switch and "Import to this
  computer" are refused during a sync; choosing a folder that already holds a
  database opens it, never overwrites it, and never copies the tags into it.
  The status labels of the review cards are translated.
- *Verification.* Full suite (`pytest -n auto tests database`, screenshot tests
  excluded): 11 135 passed, 63 skipped, 6 xfailed (one facade re-export was
  missing in that run; added, its tests and the sync tests run again). `tests/test_sync_r5_*.py`; the review renderer's
  `conflict.moved-photo*` scenarios, opened and inspected. The unit suite uses
  in-memory doubles; the wire check above is the run against a real server.
- *Remaining release conditions* (§11.4): R0 in production; the owner's profile
  migrated on a copy first; the manual check with a real account, now with a
  deleted measurement.

### 11.9 Release record: desktop 1.1.0 (2026-12-25)

- **Published** with the owner's approval from `a9090c4` (PRs #130 and #133)
  as `v1.1.0`: macOS (Apple Silicon and Intel), Windows and Linux.
- **Real-account trial before the release** (three syncs, compared with a
  backup taken before the first): no observation, photo or measurement was
  lost, there were no conflicts, and nothing stayed pending. The one issue of
  the first sync, a mosaic above the server's size limit, was fixed by #133.
- **Mosaics that had shrunk** because their photos were deleted in the cloud
  earlier: ticking and then unticking the photo creates a new
  measurements-only cloud row, and the spores return without uploading the
  picture. Done for local observations 5, 214, 443 and 991. Observation 389
  stays at 25 of 55 spores: five of its photo files are missing locally.
- **Windows**, on a GitHub runner: the installer installs, two copies start on
  one profile, and the sync lock refuses a second process while the first one
  syncs and is free again after that process is killed (run from source, with
  the lock's own tests). Sign-in and a real sync were not tried on Windows.
  The Intel macOS and Linux installers were built but not opened.

**Follow-ups, in the owner's order where one was given:**
1. Removing the picture of a measured photo keeps its measurements and its
   place in the mosaic: the web's delete button (§11.7 item 16) and the
   desktop's untick (item 13 (f)). Plan: sporely-web's `docs/plans/active/`
   `2026-10-20-media-key-retirement-and-cloud-copy-delete.md`.
   *Done 2026-12-26:* the desktop part (#136, #137) is published as
   `v1.1.1`, built from `8ef312c`. The owner passed the real-account canary and
   tried the Apple Silicon installer; the Windows, Intel macOS and Linux
   installers were built but not opened. The web part
   (sigmundas/sporely-web#106) was merged and deployed the same day, and the
   owner deleted two measured photos on app.sporely.no: the pictures went, all
   measurements, the statistics and the mosaic stayed, and the next desktop
   sync did not upload them again. **Done.** Optional clean-up: seven older
   photos (local observations 685 and 795) still have a leftover cloud
   picture; deleting them on the web removes it.
2. Update the 44 observations that are linked only through an old Norwegian
   taxon entry to the shared entry (owner decision 2026-12-25: after the
   release). Recount first; two need the owner's look; the production write
   needs its own approval.
   *Done 2026-12-26.* For 42, the links were changed in the desktop database
   through `ObservationDB.update_observation` and sent by an ordinary sync (no
   conflicts; names and NorTaxa ids unchanged). The server's
   `taxon_identity_repair_apply` was not used for them: 29 would have come back
   as conflicts, because the desktop held the retired entry's id. The owner
   picked the other two again in the app (cloud 1370 and 1510). The owner then
   ran the server repair for the seven left, all of another account (repair
   run 2, 7 promoted, no reference actions). Observations with no shared entry
   in the release (21) stay as they are.
3. A friendlier conflict review window (§11.7 item 15): layout proposals to
   the owner first.
   *Done 2026-12-26 (#139), published in 1.2.0.* The owner
   chose layout A, "two sides": this computer on the left, the cloud on the
   right, photos first, less text, and the differing words marked. What each
   choice does, and the plan it produces, did not change. The owner merged on
   the automated checks and the inspected screenshots, without trying the
   window; the 1.2.0 real-account check included two conflicts, and after the
   first the owner asked for the field photos and common name to be shown even
   when they do not differ (#145).
   Some field names, such as "Common name" and "Habitat", are still English in
   the other languages, as before.
4. The size limit of the photo inventory RPC (a server migration).
   *Done 2026-12-26, applied to production (sigmundas/sporely-web#107).* The RPC was limited in rows but not in
   bytes; sporely-web's `20261226150000_child_inventory_byte_budget.sql`
   refuses more than 16 MiB of rows as `too_large`, which the desktop already
   handles. The largest real observation is 0.23 MB. Rollout note: sporely-web
   `docs/deployments/2026-12-26-child-inventory-byte-limit.md`.
5. Smaller fixes, each with its own plan (2026-12-26):
   - one shared text for the web's "Notes" and the desktop's comments:
     done, `../completed/2026-12-26-observation-notes-one-field.md`;
   - the sign-in message about a busy port, and the tab shortcuts drawn
     against the names on Windows: done,
     `../completed/2026-12-26-desktop-small-fixes.md`;
   - refused photo uploads in the web app: done and deployed 2026-12-27
     (sigmundas/sporely-web#110), sporely-web's
     `docs/plans/completed/2026-12-26-refused-photo-uploads.md`.

**Desktop 1.2.0** was published on 2026-12-27 as `v1.2.0`, built from
`ad8bb10` (#145). It needs no server migration and keeps taxonomy
`tax-2026.10.31-01`. The owner passed the real-account check, with two note
conflicts, and tried the Apple Silicon installer; the Windows, Intel macOS and
Linux installers were built but not opened.

Open: one CI run of the 1.2.0 candidate stopped printing after 49% of the
tests, near `tests/test_live_lab_raw_controls.py`, and was cancelled at the
60-minute limit. The other run and the rerun of the same commit passed, and
twelve local runs of the tests around that point did not hang. The hanging test
is not identified. CI now stops a test after 10 minutes and prints where it was,
so the next one names itself.
