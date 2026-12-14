# Sync integrity audit: concurrency, baselines and field coverage (2026-12-14)

Cross-repository audit of sporely-py desktop sync against the sporely-web
database and web client. It builds on sporely-py #112 (merged), #113 (open,
head `4448c22`) and sporely-web #93 (open, contract port of #113). The goal is
to find the causes behind the recurring baseline and dirty-state bugs, not to
fix single symptoms.

- **Base:** this branch starts at #113's head (`4448c22`), so the reproductions
  cover #113's code. Main was `083f5c6` at the time.
- **Web:** read-only inspection of sporely-web `main`
  (`supabase/migrations`, `src/screens/find_detail.js`, `src/taxonomy-v2.js`,
  `src/location-provenance.js`).
- **Production:** no reads or writes. No migration, deploy or merge.
- **Reproductions:** `tests/test_cloud_sync_interleavings.py`. These are
  deterministic interleavings. The fake cloud runs a one-shot hook just before
  or after the first matching request, so the tests use no sleep and no
  threads. The real client, `push_all`, `pull_all`, `finalize_sync_candidates`,
  `resolve_conflict_plan` and SQLite all run unchanged. A confirmed defect is
  an `xfail(strict=True)` test whose assertion states the invariant. When the
  fix lands, the test starts passing and strict xfail fails, so the fix's PR
  must remove the marker.

## 1. Invariants

| # | Invariant | Meaning in this code |
|---|---|---|
| I1 | Never advance the baseline over a change that has not been applied, acknowledged or deliberately resolved. | Each snapshot field records a value that the local row holds, or that a resolution chose. A value the desktop has never classified is never baselined. |
| I2 | Never overwrite a concurrent edit without re-evaluating the conflict. | Every cloud write is conditional on the state that was classified, or writes only fields whose cloud value equals what was classified. |
| I3 | Never stamp an observation synced over unresolved work. | `sync_status='synced'` is written only when no local edit has happened since the state that was pushed or pulled was read, and nothing is left undecided. |
| I4 | Every blocking conflict has a resolution mechanism. | Anything that sets `conflict_review_pending`, or blocks the push gate, can be shown and decided in the dialog or settled automatically. |
| I5 | Logical field bundles stay coherent. | The location bundle (coordinates, the provenance pair, altitude, accuracy) and the identification bundle (genus, species, common name, identity tuple) are classified, written and baselined as units. |
| I6 | Partial failures and retries preserve user intent. | After a crash or refusal partway through, the retry reclassifies to the same intent. A half-written bundle never reads as a one-sided change. |

## 2. Findings

### Confirmed defects (reproduced)

| ID | Defect | Invariant | Reproduction |
|---|---|---|---|
| D1 | **The observation PATCH has no precondition.** `push_observation` (`utils/cloud_sync.py:8171`) sends the whole `_OBS_PUSH_COLS` payload, minus unchanged coordinates. The sync classified against the observation list it read at the start (`push_all` → `remote_lookup`). A web save between that read and the PATCH is overwritten on the pushed fields the desktop did not change, because the desktop sends its baseline-equal value back. Exceptions: geography shaping may omit or clear `country_code` and `region_id` (`:2358`), and unchanged or RPC-written coordinates are removed from the PATCH (`:8226`). This is the root of the "push reverts a web edit" class. The same mechanism lets a stale desktop genus/species land beside a newer web identity (I5); the test reproduces it with `habitat`, not with the identification bundle. | I2, I5 | `test_a_web_edit_between_the_sync_read_and_the_patch_is_never_overwritten` |
| D2 | **Post-write baselines come from a fresh, unconditional read.** `_store_post_push_snapshot` → `_store_remote_snapshot(remote=None)` calls `client.get_observation` after the writes (`push_all` `utils/cloud_sync.py:11329`). A web edit between the PATCH and that read is baselined as already seen. The pull then skips it, and the next desktop push sends the stale local value over it, because local ≠ baseline reads as a local change. The same applies to the identity-review read (GET `:11315`, store `:11317`), keep-local (`:5078`), merge (`:5249`), the conflict plan's final read (GET `:6421`, store `:6446`) and the media materializer's live-GET fallback (`:13300`). Keep-cloud (`:5141`) stores the row it applied and is not affected. #113 withholds *undecided* fields there, but a fresh web edit to a *decided* field is still baselined. With ordinary Sync now it is worse: the web edit is older than the `synced_at` the push stamps afterwards, so the incremental pull prunes the row (`remote_updated > local_synced`, `:12037`) and never compares it until a full pull. This is a timing variant of follow-up 3 in `2026-09-25-sync-integrity-follow-ups.md`. | I1, I2 | `test_a_web_edit_between_the_patch_and_the_snapshot_still_reaches_the_desktop`, `…_reaches_the_desktop_on_a_fast_pull`, `test_a_web_edit_baked_into_the_baseline_is_not_pushed_over_later`, `test_a_web_edit_to_the_chosen_field_after_the_plan_patch_is_not_overwritten_later` |
| D3 | **Stamping synced is unconditional, and local edits have no generation.** `push_all` reads the dirty rows once (`:10452`) and, right after the PATCH, writes `sync_status='synced'` with a plain `UPDATE … WHERE id=?` (`:10823`). A desktop save made after the read (the user keeps editing while Sync runs) is marked dirty by `mark_observation_sync_dirty`, then cleared by the stamp. The edit is never pushed until something else re-dirties the row. Local `updated_at` cannot detect this reliably: ordinary edits and child edits do bump it (`_touch_observation`, `database/models.py:829`), but `_sqlite_now_text` has one-second resolution, and sync-owned writes bump it too. The same write order exists in the pull (`:12380`, `:12544`, `:12584`), keep-cloud (`:5139`), merge (`:5218`) and the plan (`:6465`). The pull has a second form: it applies cloud-only fields with an unconditional local write (`:12439`), which can overwrite a UI save made after the pull classified the row. A later remote change is still protected: the pull's three-way check finds the unpushed edit (the companion test passes). | I3, I6 | `test_a_desktop_edit_made_while_the_push_runs_is_still_pushed` (companion: `…_is_not_overwritten_by_a_later_pull` passes) |
| D4 | **The pull's change check ignores altitude and accuracy.** `_remote_snapshot_has_meaningful_changes` (`:3756`) loops over `_SNAPSHOT_OBS_FIELDS` and identity. `cloud_only_bundle_changed` is called only from `_apply_location_bundle_rules` (`push_payloads.py:270`). The caller ORs in the provenance pair (`:12251`), but not altitude or accuracy. When the cloud changes only altitude or accuracy while the desktop has moved the coordinates (a bundle conflict), the pull reads "no remote change" and still stores the fresh snapshot (`:12643`). The bundle conflict disappears. On the unattributed PATCH path, the desktop coordinates are later pushed beside the phone's altitude for another point; the attributed `set_observation_location` path clears altitude and accuracy instead, still without review. The gap opens when the provenance pair does not itself differ (for example a legacy NULL/NULL pair on both sides); a differing pair already sends the pull down the classifying branch. The underlying cause: a second, hand-maintained field list instead of the classifier. | I1, I5 | `test_a_cloud_altitude_change_beside_a_desktop_move_stays_a_bundle_conflict` |
| D5 | **#113: `finalize_sync_candidates` clears the review marker after an automatic plan** (`:4809`, `elif has_automatic`). `resolve_conflict_plan` sets the marker when an unsettled two-sided field remains (`:6460`). When that field is outside the dialog list, `get_conflict_detail` shows no manual conflict, and the branch clears the marker without reporting anything. The row is left dirty and unflagged, and the error appears only after the next push gate re-blocks it. The fix is to drop the branch: `resolve_conflict_plan` leaves the marker set exactly when a two-sided field or undecided image remains (one-sided leftovers stay dirty without it, by design), because its synced and dirty writers clear it via `clear_sync_error_state`. A companion test confirms the damage is bounded: the next push re-blocks and overwrites nothing. | I3, I4 | `test_an_automatic_plan_beside_an_unreviewable_conflict_keeps_it_flagged` |
| D6 | **Blocking conflicts on fields the dialog cannot show.** The push gate and pull classify all 48 snapshot fields plus the bundle and identity (`_analyze_observation_field_changes`). `get_conflict_detail` builds dialog rows only from `_CONFLICT_COMPARE_FIELDS` (17 fields plus identity, `conflict_detail.py:82`). A two-sided edit to any of the 31 standalone fields outside that list (§4), for example `habitat_host_genus`, a habitat note, `ai_selected_*` or `red_list_*`, blocks the push with no way to resolve it. (A Boolean such as `uncertain` can only diverge on both sides from a legacy NULL baseline.) The four extra location keys are folded into the coordinate rows and are not counted. The row loops on "flagged for conflict review, but no reviewable difference was found". Two classifiers, two field sets. | I4 | `test_every_blocking_field_conflict_can_be_resolved_in_the_dialog` |

### Confirmed by inspection (not reproduced in a test here)

- **W1. The web save is a whole-form, unconditional PATCH.** `_save`
  (`sporely-web src/screens/find_detail.js:4612`) sends `location`, `habitat`,
  `notes`, `uncertain`, `visibility`, `is_draft`, `location_precision`, and
  `ai_selected_*` and `red_list_*` copied from `currentObs`. `currentObs` is
  the row as loaded when the page opened. The update is `.eq('id').eq('user_id')`
  (`:4751`) with no `updated_at` or version filter. A desktop push that lands
  while the page is open is reverted by the next web save. The desktop then
  sees the reversion as a cloud-only change and adopts it, so the desktop
  edit is lost on both sides. This is D1 on the web side. The fix must be
  server-assisted (§7).
- **W2. Identity writes are not atomic on the desktop.** An ordinary push
  writes the name in the PATCH (genus, species, common_name, species_guess),
  then the identity in a second call: `set_observation_selected_taxon_v2`, or
  `set_observation_identification_v2(p_write_name=false)`
  (`identity_push.py:74`, `:193`). A crash, refusal or concurrent web
  identification between the two leaves a mixed bundle (I5, I6). #113 lists
  the retry symptom ("a failed keep-local identity choice after a successful
  name PATCH can reclassify the identity as cloud-only"). Only the
  stale-identity clear already writes both together (`p_write_name=true`,
  `cloud_sync.py:8341`).
- **W3. The identity RPCs take no precondition.** Neither
  `set_observation_identification_v2`
  (`20260922140000_atomic_observation_identification.sql:43`) nor
  `set_observation_location` (`20261012105630`) accepts an expected version.
  The code already says so (`cloud_sync.py:8298`). Making D1's fix conditional
  covers the PATCH only.

### Suspected (mechanism identified, not yet reproduced)

- **S1. Pull and keep-cloud have the same D3 race.** These paths read
  `local_obs` before applying remote fields and media, then stamp synced. A
  UI save in between is cleared the same way. The test for D3 covers the push
  path only.
- **S2. Child-row triggers move the parent's `updated_at`.**
  `trg_observation_images_touch_observation_updated_at` (web migration
  `20260719120000`) bumps `observations.updated_at` when an image changes.
  Any compare-and-set that uses `updated_at` as its token gets false conflicts
  after image writes. That is safe, but noisy (Stage 5 design input).
- **S3. `''` against `NULL` text.** The generic path keeps `''`
  (`values.py:269`). Only `date` and `region_id` map `''` to `NULL`. A blank
  saved by one client against `NULL` from another may read as a change.
  Inherited from #113's known limits; not probed here.

### Intentional asymmetries (keep, document in the matrix)

- `region_id` is preserve-only: it is snapshotted, pulled and classified, but
  never sent (removed from every PATCH and create, `cloud_sync.py:2360`,
  `:8281`).
- `visibility` (cloud) maps to `sharing_scope` (local), with a fallback
  derived from `location_public` (`_remote_observation_update_kwargs`).
- `gps_altitude` and `gps_accuracy` exist only in the cloud. They are
  baselined (`baseline.py:141`) and count as bundle changes, but are never a
  local change. A desktop-attributed location sends both as NULL
  (`set_observation_location`, `cloud_sync.py:8313`), as the web's manual
  picker does.
- `location_source` and `location_status` are never a local change by
  themselves. They are adopted from the cloud and written only beside
  coordinates the desktop changed.
- A two-sided `is_draft` resolves to Draft automatically
  (`conflict_detail.py`).
- `ai_selected_*` and `red_list_*` are merge-protected: a local NULL is filled
  from the cloud before a push (`_merge_cloud_selected_ai_fields`), except
  after a re-identification.
- `taxon_identity` is a virtual field. The rules for identities the cloud
  release refused come from #112.

### Architectural causes (what the defects have in common)

1. **No version token on observations.** Every reader and writer uses
   last-writer-wins: the desktop PATCH (D1), the desktop baseline read (D2),
   and the web save (W1). The reference library solved the same problem with
   `row_version` compare-and-set (§7).
2. **The baseline comes from a later read, not from what was written.** D2,
   and the D4 store path.
3. **Local dirtiness is a flag, not a generation.** D3 and S1.
4. **Several hand-kept field lists.** `_SNAPSHOT_OBS_FIELDS`,
   `_CONFLICT_COMPARE_FIELDS`, `_OBS_PUSH_COLS`, the pull-apply kwargs, the
   pull change check and the conflict-plan bundle keys drift apart (D4, D6).
   `_analyze_observation_field_changes` is the one classifier the others
   should derive from.

## 3. Writer audits

### Baseline writers

All of these writers go through `_store_cloud_observation_snapshot`
(`baseline.py:273`), except the adoption commit, which writes the settings row
in the same transaction as the link (`cloud_sync.py:2496`).

| Writer (caller) | Source of `remote` | Verdict |
|---|---|---|
| `push_all` post-push, `_store_post_push_snapshot` (`cloud_sync.py:11329`) | Fresh GET after writes | **Violates I1 (D2)** |
| `push_all` identity review (`:11317`) | Fresh GET without identity | **Violates I1 (D2)** for non-identity fields |
| `push_all` linked without a write, `adopted_base` (`:11335`) | The row judged at adoption | OK |
| `_commit_linked_observation` (`:2496`) | The fetched row, in the same transaction as the link | OK |
| `resolve_conflict_keep_local` (`:5078`) | Fresh GET | **Violates I1 (D2)** |
| keep-local and merge linked without a write (`:5080`, `:5251`) | The judged row | OK |
| keep-cloud (`:5141`) | The row it applied | OK |
| merge (`:5249`) | Fresh GET | **Violates I1 (D2)** |
| `resolve_conflict_plan` final read (`:6446`) | Fresh GET, undecided fields withheld (#113) | **Violates I1 (D2)** for decided fields |
| `pull_all` per row (`:12643`) | The list row that was classified | OK for classified fields. **Violates I1 (D4)** for altitude and accuracy |
| `pull_all` fast converge (`:12072`) | The list row; child baselines carried over | OK (its field check repeats D4's list: same fix) |
| create local from remote (`:12839`) | The list row | OK |
| media materializer, snapshot source (`:13569`) | The stored section, kept verbatim (#113) | OK |
| media materializer, live-GET fallback (`:13300` → `:13569`) | Fresh GET, fields not applied locally | **Violates I1 (D2)** |
| unlink one row (`:3406`) | Clears | OK |
| account reset (`database/models.py:744`) | Deletes every snapshot setting by prefix | OK |

### Sync-status writers

The stamp-synced writers are `_stamp_observation_synced`, direct
`update_observation_sync_state(sync_status='synced')`, and
`_clear_observation_dirty_if_no_real_changes`.

| Writer | Guard | Verdict |
|---|---|---|
| `push_all` after the PATCH (`:10823`) | none | **Violates I3 (D3)** |
| keep-local, keep-cloud and merge (`:4984`, `:5139`, `:5218`) | none | **Violates I3 (D3 class)** |
| `resolve_conflict_plan` (`:6465`) | none (#113 made the decision correct, the write is still unconditional) | **Violates I3 (D3 class)** |
| `pull_all` (`:12068`, `:12380`, `:12544`, `:12584`, `:12637`) | `local_obs` read before the apply | **Violates I3 (S1)** |
| create local from remote (`:12835`) | new row, no concurrent editor | OK |
| `_clear_observation_dirty_if_no_real_changes` (`:2657`) | re-reads the local row inside | narrow window, same fix |
| `_commit_linked_observation` (`:2496`) | in the link transaction | same fix |
| import dialog link (`ui/observations_tab.py:12515`) | new local row | OK |
| `finalize_sync_candidates` marker clear (`:4810`) | — | **Violates I3 and I4 (D5)** |
| initial pull-created link, `dirty` (`:12785`) | new row | OK |
| unlink to NULL (`:3384`); account reset to `dirty` (`database/models.py:723`) | — | OK; Stage 4 must keep an in-flight stamp from restoring an unlinked `cloud_id` |
| privacy `blocked` (`:3821`); image-plan retryable `dirty` (`:3874`) | — | OK (add work) |
| raw calibration rescale re-dirty (`database/models.py:6333`) | bypasses `mark_observation_sync_dirty` | Stage 4 must count it as a local edit |
| identity-audit tool, optional `dirty` (`database/audit_observation_identity.py:1622`) | — | OK (adds work) |
| bundle and portable imports initialise forked rows to `local` (`utils/db_share.py:1113`, `utils/archive/portable_import.py:2799`) | new rows | OK |

Dirty and review writers (`mark_observation_sync_dirty`,
`_set_observation_conflict_review_pending`,
`_set_observation_sync_state(dirty=True)`) are safe in direction for the
local edit, but not neutral: the dirty helper also clears the review and error
columns (`database/models.py:689`), so a later dirty write can erase a review
marker. Stage 4 must treat that transition explicitly.

## 4. Field-coverage matrix (observation level)

Generated from the live constants on this branch (`_SNAPSHOT_OBS_FIELDS`,
`_OBS_PUSH_COLS`, `_remote_observation_update_kwargs` plus
`_remote_observation_extra_values`, the location bundle constants, and
`_CONFLICT_COMPARE_FIELDS`). The web column comes from `find_detail.js` `_save`
and the identity and location RPCs.

Columns:

- **Snap:** in the baseline snapshot.
- **Push:** sent by the desktop.
- **Pull:** applied to the local row.
- **Check:** in the pull's change check, `_remote_snapshot_has_meaningful_changes`.
- **3-way:** in `_analyze_observation_field_changes`, which feeds the push gate and the pull.
- **Dialog:** a dialog row.
- **Web:** edited by the web.

| Field | Snap | Push | Pull | Check | 3-way | Dialog | Web | Notes |
|---|---|---|---|---|---|---|---|---|
| `date` | Y | Y | Y | Y | Y | Y | · | |
| `genus`, `species`, `common_name` | Y | Y | Y | Y | Y | Y | RPC | Identification bundle; the desktop writes them by PATCH (W2) |
| `species_guess` | Y | Y | Y | Y | Y | Y | · | Derived (§5); the web never writes it |
| `taxon_identity` (virtual) | extra key | RPC | Y | Y | Y | Y | RPC | Identity tuple |
| `uncertain` | Y | Y | Y | Y | Y | **·** | Y | **D6** |
| `unspontaneous`, `determination_method`, `interesting_comment` | Y | Y | Y | Y | Y | **·** | · | **D6** |
| `location` | Y | Y | Y | Y | Y | Y | Y | |
| `gps_latitude`, `gps_longitude` | Y | Y | Y | Y | Y | Y | RPC | Location bundle |
| `location_source`, `location_status` | extra key | with coordinates | Y | caller OR | Y (bundle) | · | RPC | Never a local change on their own |
| `gps_altitude`, `gps_accuracy` | extra key | NULL with coordinates | · | **· (D4)** | Y (bundle) | · | RPC | Cloud-only bundle members |
| `location_public`, `location_precision` | Y | Y | Y | Y | Y | Y | `location_precision` | |
| `is_draft` | Y | Y | Y | Y | Y | auto | Y | Two-sided resolves to Draft |
| `visibility` (local `sharing_scope`) | Y | Y (renamed) | Y | Y | Y | Y | Y | |
| `ai_selected_*` (5 fields) | Y | Y | Y | Y | Y | **·** | Y (echo of `currentObs`) | Merge-protected; **D6**, W1 |
| `red_list_category`, `red_list_categories_json` | Y | Y | Y | Y | Y | **·** | Y (echo) | Merge-protected; **D6**, W1 |
| `habitat` | Y | Y | Y | Y | Y | Y | Y | |
| `habitat_nin2_path`, `habitat_substrate_path`, `habitat_host_*` (3), `*_note` (3) | Y | Y | Y | Y | Y | **·** | · | **D6** |
| `notes`, `open_comment` | Y | Y | Y | Y | Y | Y | `notes` | |
| `publish_target` | Y | Y | Y | Y | Y | Y | · | |
| `artsdata_id`, `artportalen_id`, `inaturalist_id`, `mushroomobserver_id` | Y | Y | Y | Y | Y | **·** | · | **D6** |
| `spore_statistics` | Y | Y | Y | Y | Y | Y | · | |
| `auto_threshold`, `source_type`, `citation`, `data_provider`, `author` | Y | Y | Y | Y | Y | **·** | · | **D6** |
| `spore_data_visibility`, `country_code` | Y | Y | Y | Y | Y | **·** | · | **D6** |
| `region_id` | Y | **·** preserve-only | Y | Y | Y | · | · | Intentional |
| `captured_at`, `observation_identifications` | · | · | · | · | · | · | · | Intentionally unsupported (`push_payloads.py:55`) |

Derived sets on this branch:

- classifier minus dialog: 35 keys (31 standalone fields, plus 4 location bundle keys folded into the coordinate rows);
- dialog minus classifier: none;
- push minus snapshot: none;
- snapshot minus push: `region_id`, plus `visibility`, which is sent under the local name `sharing_scope`;
- pull minus snapshot: the provenance pair.

Stage 7 turns this table into a contract test.

## 5. `species_guess` semantics

**Finding: the desktop derives `species_guess`; it is not an independent user
value.**

- **Desktop UI:** `get_data` sets the guess to `"genus species"`, or to `None`
  (`ui/observation_details_dialog.py:4234`, `:4333`). There is no input field
  for it.
- **Desktop writers:** `create_observation` and `update_observation` re-derive
  it from genus and species unless it is passed explicitly
  (`database/models.py:1996`, `:2411`).
- **Pull and initial import:** `resolve_observation_taxon_fields`
  (`utils/taxon_text.py:95`).
  - With genus and species, the guess is `"genus species"`.
  - With genus only, the guess is `None`.
  - With neither, a parseable guess is *promoted* into genus and species.
  - So a pulled row never keeps an independent guess beside a name.
- **Web:** never reads or writes `species_guess`: the name `species_guess`
  does not occur in `src/`. `set_observation_identification_v2` does not
  write it either. After a web rename, the cloud guess is the previous
  derived name: stale, not user intent.
- **Comparison:** `_observation_compare_payload` and
  `_baseline_observation_compare_payload` already treat a guess equal to the
  derived name as "no guess". #113 added `species_guess_explicit` to keep that
  meaning across snapshots, for a state that no producer creates.

**Recommendation (Stage 8):**

- Define the guess as the derived text, meaningful only as a legacy fallback
  when genus and species are both empty.
- Take `species_guess` out of the three-way classification and the dialog
  when either side has a genus.
- Push the derived value only, for older readers.
- Retire `species_guess_explicit` once snapshots no longer carry it.
- Do not add another marker.

This changes the contract in both repos. The owner should confirm it, because
it decides that a free-text guess beside a name is not user data.

## 6. Atomic identification (item 7)

The web writes the name and identity in one `set_observation_identification_v2`
call (`taxonomy-v2.js:449`). The desktop can use the same RPC without a
migration:

- **What changes:** when genus, species, common_name or `taxon_identity` is
  local-only (ordinary push), or chosen local (plan executor), call
  `set_observation_identification_v2(p_write_name=true, …)` with the local name
  and identity tuple. Remove genus, species and common_name from that push's
  PATCH. `species_guess` stays derived in the PATCH (§5).
- **What stays:** the proof rule (`TaxonIdentity.is_proven_sporely`, only a
  proven identity is sent). Explicit clear stays as it is.
- **Release refusal (`22023`):** the RPC refuses the whole call, name
  included.
  - With a provider tuple, the fallback is the preserve call, now with
    `p_identity_state='external_unresolved'`, the tuple, `p_write_name=true` and
    the name. This keeps #112's refusal record, keyed on the resulting cloud key.
  - With no tuple (a picker pick missing from the cloud release), the RPC
    cannot write a name while keeping the identity. That needs either
    `p_write_identity` in a v3 RPC (migration), or treating the row as a
    review. The second is safe now and is the Stage 6a choice.
- **Precondition:** an expected-version argument needs a new overload
  (migration, Stage 9). Until then the RPC is unconditional (W3). Stage 5's
  conditional PATCH and the read-back check narrow, but do not close, the
  window.

## 7. Optimistic concurrency: reuse the reference-library design

**What the reference library does** (sporely-web
`20260828143513_add_normalized_reference_library.sql`):

- A `row_version bigint NOT NULL DEFAULT 1` column.
- Writes go only through RPCs. Direct UPDATE is revoked for `authenticated`
  (`:211-218`).
- The RPC bumps `row_version` with
  `UPDATE … WHERE … AND row_version = p_expected_row_version` (`:483`).
- It answers a jsonb status (`updated`, `no_change` or `conflict`, with the
  current row), not an SQLSTATE (`private.reference_result`, `:463`).
- Older clients are handled through capability arguments and restrictive
  views (`20261002120000`).
- The desktop contract persists the returned row as the baseline. A conflict
  persists review state and keeps local intent (`supabase-sync-contract.md:605`).

**What carries over to observations:**

| Aspect | Reference library | Observations: proposal |
|---|---|---|
| Version source | RPC bumps | A **BEFORE UPDATE trigger**: observations have many writers (web PATCH, desktop PATCH, identity, location and repair RPCs, guard triggers). The version is bumped only when a *synced content* column changes (`IS DISTINCT FROM` over the §4 set), so a `media_version` or child-touch `updated_at` bump (S2) is not a conflict. |
| Direct UPDATE | Revoked | **Kept**: web `_save`, older desktops and the web location fallback all PATCH directly. Clients make their writes conditional with a filter: `PATCH …?id=eq.X&row_version=eq.N` with `Prefer: return=representation`. Zero rows means a conflict: re-read and reclassify. |
| RPCs | `p_expected_row_version` | New overloads of `set_observation_identification_v2` and `set_observation_location` with `p_expected_row_version`. They return the reference-library status vocabulary or raise `40001` (pick one; the repair functions already use `40001`). The old signatures stay for older clients. |
| Baseline | The returned row | The row each write returned (a representation, or the RPC status row). This replaces the fresh GET (D2). A later read with a higher `row_version` than the chain's last write is a concurrent edit and is never baselined. |
| Older clients | Capability-gated | Unconditional writes keep working (compatible, but unprotected). After rollout, old desktop versions are retired through the existing `trg_000_sync_client_write_block` version list (`20261014120000`). |
| RLS | Owner-only RPCs | Unchanged: `phase7_observations_update_own` still applies to conditional PATCHes. The trigger runs under the caller's rights and needs no `SECURITY DEFINER`. |

The design extends to `observation_images` and `spore_measurements` in the same
way, as later stages. Image metadata PATCHes already avoid no-op writes because
`updated_at` drives the child-change cursor. A content-scoped `row_version`
leaves that cursor unchanged.

**Without a migration, `updated_at` is already a usable compare-and-set
token.** `set_updated_at` runs unconditionally on every UPDATE (web baseline
`:802`, `trg_observations_updated_at` `:1745`). A filter on
`updated_at=eq.<value read>` therefore detects a concurrent write in practice.
It is not a strict guarantee: `now()` is the transaction start time, so two
transactions with the same timestamp would pass the filter. Its costs are
false conflicts from child touches (S2), and a self-conflict when the desktop's
own location RPC runs before the PATCH; a re-read and reclassify absorbs
both. This lets the desktop close D1 now. `row_version` later
removes the noise and covers the RPCs.

## 8. Staged plan

Each stage is one reviewable PR. Codex `challenge` runs on stages marked
(sync identity / data loss).

**Migration:** whether the stage needs a database migration (SQLite or
Supabase). **Coordination:** whether other parts must ship in a fixed order.

| Stage | Change | Fixes | Migration | Coordination |
|---|---|---|---|---|
| 0 | This audit and the reproductions (`xfail` strict) | — | none | none |
| 1 | Drop the `elif has_automatic` marker clear in `finalize_sync_candidates`; report the unsettled row | D5 | none | Best as a commit on #113 (its own defect) before merge; web #93 contract text unchanged |
| 2 | The pull change check derives from the classifier: `_remote_snapshot_has_meaningful_changes` (and the fast-converge check at `:12055`) call `cloud_only_bundle_changed` beside the provenance check. (Running `_analyze_observation_field_changes(baseline, remote, baseline)` instead does not work: with no local coordinate change, altitude-only drift produces no field.) | D4 | none | none |
| 3 (challenge) | Baseline from the write chain: the PATCH uses `Prefer: return=representation`. Post-push, keep-local, keep-cloud and plan snapshots take each written field from that representation. A field this sync wrote takes the written value even when the final read differs (withholding would restore the pre-sync value and turn the write into a local change). Only fields this sync did not write, and whose final read differs from what it classified, are withheld through #113's `withhold_observation_fields`. The location RPC runs before the PATCH (`:8226`), so the location bundle needs the RPC's own read-back, not the PATCH representation. The fast pull must not prune a row whose acknowledged cloud state is older than `synced_at`: record the acknowledged cloud `updated_at` with the baseline and prune on that. The materializer's live-GET fallback stores no observation fields it did not apply. | D2 (all call sites, including fast pull) | none | Contract text in both repos (port as for #93) |
| 4 (challenge) | Local edit generation: a SQLite `sync_edit_seq` counter, bumped in the one dirty writer `mark_observation_sync_dirty` (and in `update_observation_sync_state(sync_status='dirty')`). Every stamp-synced writer becomes `… WHERE id=? AND sync_edit_seq=?` with the value read before the push or pull; no match leaves the row dirty. Requirements: sync-owned local writes (the pull's field apply) must not bump the counter, and must themselves be conditional on it, or a UI save is overwritten before the stamp sees it; the raw calibration rescale counts as a local edit; a successful first POST commits `cloud_id` and its baseline unconditionally and only the clean status is conditional, or the retry adopts its own row as a content conflict; an in-flight stamp must never restore a `cloud_id` the user unlinked meanwhile. | D3, S1 | **SQLite schema: needs the owner's approval** (AGENTS.md) | none |
| 5 (challenge) | Conditional, minimal observation PATCH: send only the fields the three-way check classified as local-only or chosen local, filtered `updated_at=eq.<classified value>`. Zero rows means re-read, reclassify and retry once, then route to review. Never resend unchanged columns, but keep dependent writes: a moved location still clears `region_id`. Take the token after the desktop's own location RPC only together with a reclassification, or the RPC's self-bump hides a web edit. A retry of an explicit conflict choice keeps the reviewed values, not a fresh classification. | D1 (desktop side) | none | none; compatible with web and older desktops |
| 6a (challenge) | Atomic identification: name and identity in one `set_observation_identification_v2(p_write_name=true)` call; the preserve fallback carries the name; a refusal with no tuple goes to review | W2, #113 retry limit | none | none |
| 7 | One classifier: `get_conflict_detail` builds rows and automatic decisions from `_analyze_observation_field_changes` over the full field set, with a label table and generic rendering. Keep the field-specific policies when exposing more choices: Draft auto-resolution, derived spore statistics, the grouped location, and preserve-only `region_id` (the plan's raw field PATCH, `:5698`, must not send it). Add the §4 matrix as a contract test that fails when a list drifts. | D6, cause 4 | none | Dialog layout: screenshots for the owner |
| 8 | `species_guess` as derived text (§5) | #113 guess limits | none (old snapshot markers read compatibly) | **Owner decision on semantics**; contract text in both repos |
| 9a (challenge) | Supabase: content-scoped `observations.row_version`, its trigger, and RPC overloads with `p_expected_row_version`; additive only | W3, S2 | **Supabase migration** | Deploy first; old clients unaffected |
| 9b | Web: `_save` sends only changed fields with `.eq('row_version', N)`; a conflict re-reads and shows the conflict; identity and location calls use the new overloads | W1 | none | After 9a |
| 9c | Desktop: switch the compare-and-set token from `updated_at` to `row_version`; RPC calls pass the expected version; baselines from returned rows | W3, S2 | none | After 9a; release |
| 9d | Retire desktop versions without compare-and-set through `trg_000_sync_client_write_block` | — | Supabase data or config | After 9c has shipped; production write needs approval |
| 10 | Extend 9a–9c to `observation_images`, then `spore_measurements` | — | Supabase migration | Same order as 9 |

**Order rationale:**

- Stages 1–2 are small and isolated.
- Stage 3 removes the most frequent baseline corruption without a server
  change.
- Stages 4 and 5 close the two remaining local and cloud lost-update windows.
- Stage 6a depends on 5's minimal payload.
- Stage 7 makes I4 structural.
- Stage 9 moves the guarantee to the server, where the web needs it too.

## 9. Verification status

`tests/test_cloud_sync_interleavings.py` holds 9 strict xfails (D1, D2 ×4, D3,
D4, D5, D6) and 2 passing bound tests (D3's pull safety net, and D5 never
overwriting). Each xfail was run with `--runxfail` and fails at its invariant
assertion; the earlier precondition assertions pass. The fake cloud has no
`set_observation_location` or identity RPC semantics, so W2 and W3 have no
test yet. Stage 6a adds them with the identity fake from
`test_cloud_identity_cloud_release_refusal`.

Codex (`gpt-6.2-sol`) reviewed this document and the tests from the source; its
sandbox could not run pytest. It confirmed D1–D6 and Stage 1. Its corrections
are folded in above: narrower D1 and D4 wording, the D2 and D3 call-site
corrections, the fast-pull variant of D2 (a new strict xfail), the D6 counts, the
missing baseline and status writers, the unsound Stage 2 alternative, and
requirements for Stages 3, 4, 5 and 7. A strict xfail also passes on a setup
exception, so each was re-run with `--runxfail` to check that it fails at its
invariant assertion.
