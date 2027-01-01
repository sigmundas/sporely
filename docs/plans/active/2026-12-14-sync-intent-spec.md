# Per-unit edit intents: the executable specification (D0 revision 5.2)

This is revision 5 of `2026-12-14-d0-save-observation-contract.md`, for the
local side that B2 and C1 build on. The owner decided (2026-12-14) to build it
as tests plus a specification rather than another paper round.

The rules are **executable**:
- `tests/sync_spec/intent_model.py` is a pure reference model of them;
- `tests/sync_spec/test_intent_model.py` checks the model against every open
  finding of the fourth challenge and the B2 check and every reproduced trace
  of the Codex challenges (§8), and enumerates all small scalar states with an
  exact oracle and mutation tests;
- `tests/test_cloud_sync_intent_e2e.py` drives the real sync through the B4
  harness, with strict xfails where today's code breaks a rule.

B2 and C1 must agree with the model. Their tests are parametrised over the
model and the implementation.

**Status (2026-12-14, after three challenge rounds of 5.2):** the last Codex
challenge still held the oracle, with findings that rounds of narrow fixes
keep uncovering. B2.0 design work may proceed; B2 and C1 must not use the
model as their conformance oracle until a challenge passes. §9 lists the
decisions left to the owner.

## 1. Why intents

Four review rounds kept needing the same evidence: **which unit the user
changed, and what that change depended on.** Some examples:
- a Red List edit for taxon A must not land after the web changed the taxon to
  B;
- a country decided for point B must not stay beside a later point C;
- a narrowing must come from the user's visibility edit, not from a difference
  with the cloud;
- a same-field revert must survive a crash.

A per-row edit counter cannot carry this. A per-unit intent can.

## 2. Definitions

- **Unit:** as in D0 §1.1, with dependencies:
  - each scalar column;
  - `date`, which is lossless (§5);
  - `visibility`, which has the narrowing rule (§4.4);
  - AI selection;
  - assessment, which depends on identity;
  - `spore_statistics`;
  - identity: the name and the complete tuple, `common_name` included;
  - point;
  - geography (`country_code`), which depends on point;
  - `region_id`, which is **preserve-only**: no intent, no writer, never
    sent and never under review. The server clears it on a horizontal move
    and on a country change;
  - child units: each image row and each measurement row.
- **Comparisons.** `=` is the unit's wire comparator (merge equality; the
  point's horizontal tolerance makes it non-transitive; assessment JSON
  compares structurally, as JSONB does). **Every comparison that involves a
  local value, an intent value or a dependency context uses local
  projections,** so a point's cloud-only altitude and accuracy never look
  like a difference. **Comparisons of two cloud values** (a read against the
  base, an answer against the base) **are exact for a point**: the tolerance
  only absorbs local float noise, so a small web move is a change. Also
  exact: the server's test of a move (D0 §5.1), whether the cloud holds a
  point the user moved, and the stale-editor check of a coordinate edit
  (§4.2).
- **Revision:** a per-row counter that **every local commit** increments:
  user edits, resolutions, pre-send records, acknowledgements, settlements.
  **Every commit derived from a read is refused if the revision moved since
  that read started** (§3.3, §3.4). This is the audit plan's B2 generation
  rule, extended to reads: an edit during a push makes the push's answer
  stale, and before D3 the attempt then settles read-only (the owner's
  accepted pre-D3 spurious review). D3's unit-by-unit acknowledgement across
  a concurrent edit is D0 §7.3's, outside this model.
- **Read:** a complete read of the cloud row, with its version. **A read
  covers every unit and the version; an absent key is never NULL** and is
  not a read. Every read-derived record (classification, attempt) is bound
  to its observation and link generation.
- **Intent.** A **user writer** creates it in the same SQLite transaction as
  the edit. It holds the unit, the complete new value, an intent id, and a
  **context**: the dependency values the user chose or the editor showed, as
  local projections (a point's coordinates only, §4.2). A point intent also
  records whether the user moved the point (§4.2). There is at most one live
  intent per unit; a newer edit supersedes it.
  - **The writer receives what the editor showed**: the unit, its
    dependencies and each companion's prior value (an editor may stay open
    across a pull).
  - **It takes from the edit only the parts the user changed** relative to
    what was shown, and keeps the row's current value of the others: the day
    and the time of a date; the coordinates and the pair of a point.
  - **A unit written from a shown value the row no longer holds, or written
    while under review, is (still) under review, and its review entry
    becomes "not read" under a new review generation**, so a dialog opened
    before the edit cannot resolve it, even after a later read shows the
    same values. This applies to every unit the writer writes, companions included.
    Only a resolution or convergence ends a review.
  - **An edit to a dependency** may carry **companions**: the assessment
    chosen for the new taxon, the country chosen for the new point. A
    companion's context is the dependency value the user chose, or, where
    the user did not change it, the value the editor showed: never a value
    taken from the row.
  - **A date edit that changes only the time of day** creates no intent: the
    wire carries only the day.
  - **Sync-owned writes** (the pull's apply, materialization, link repair,
    baseline writes) never create or change intents. They consume intents only
    through §3.4 and §3.3.
- **Classification:** one immutable record of a sync's decisions for a row:
  the revision when its read started, the read, the decision of each unit,
  the payload, the intent id of each sent unit, and the review entries of its
  conflicts and of the units already under review (refreshed to the read). It
  flows unchanged from `classify` through the pre-send record to the
  acknowledgement, and the request is dispatched from the recorded copy.
- **Attempt:** the pre-send record of one save (§3.3). There is at most one
  per observation (decision b). It carries its classification: the only one
  its answer can acknowledge.
- **Review:** the units awaiting the user's choice. Each holds what the
  dialog shows: the cloud value (or "not read yet") and the dependency values
  the save would leave.
- **Held:** a unit that a full read must still reconcile: the row does not
  hold a cloud value an acknowledgement saw, an answer did not cover it, a
  settlement ran, an acknowledgement was ignored, or its base is unknown or
  differed at migration.
- **Pending:** a row with a live intent, an attempt, a review or a held unit,
  or a pending child. A pending row is read on the next sync. "Blocked" is a
  separate state.

## 3. Rules

`B` is the base, `L` the local value, `R` the remote value.

### 3.1 Classification of a unit

**A row with an outstanding attempt is not classified;** it waits for the
attempt's acknowledgement or settlement (§3.3).

Dependencies are classified before their dependents. The **installed value**
of a dependency is the value the save will leave on the row: what its planned
operation installs if it is decided `send` (for `annotate_point`, the cloud's
coordinates with the new pair), otherwise `R`.

1. **Preserve-only:** `unchanged` if `R = B`, else `apply_remote`.
2. **No intent.**
   - Under review, or `B` unknown (§6): `shared_same` if `L = R`, else
     `conflict`.
   - Otherwise: `unchanged` if `R = B`, else `apply_remote`.
3. **Intent `I`:**
   1. A dependency whose installed value differs from `I`'s context:
      `conflict`, even when `R = I.value`. The intent was decided for another
      value.
   2. `R = I.value`: `shared_same`. It converged, whatever happened.
   3. The unit is under review: `conflict`.
   4. `B` known and `R = B`: `send`.
   5. Otherwise: `conflict`.
4. **Review.** A classification with any `conflict` is **under review**. Under
   review nothing is sent except a narrowing (§4.4); its acknowledgement
   settles only the sent narrowing and converged (`shared_same`) units
   (§3.4).

### 3.2 What a save carries

- The `send` units.
- **A replacement carries every dependent.** A replacement is a sent identity
  or a sent point that moves (`set_point`, §4.2). Each dependent travels with
  it: its live intent (a companion, even if alone it would be
  `shared_same`), otherwise the dependent's **default**: an explicit clear of
  the assessment, no country for a moved point. D0 refuses a taxon
  replacement without the assessment (§4.4) and clears an omitted country on a
  move (§5.1). By §3.1, a dependent's intent can only travel with the value
  it was decided for.
- **A country sent without its point** is bound to the cloud point's exact
  coordinates, as D0 §5.2's `annotate_point.at`; the server refuses it if the
  point moved.
- Nothing else: never `region_id` (the server refuses a preserve-only unit),
  and never an unchanged column unless it is a replacement's dependent.
- **The save's precondition is the read's row version.** The server refuses
  the save if the row changed since, even back to equal values (D0 §3.1 step
  8). A web write between the read and the save can never be overwritten; a
  refusal leaves the attempt unresolved (§3.3). Before D3, B2 must give its
  writes the same precondition (see §9).

### 3.3 Attempts, and outcomes that are unknown

- **Before dispatch,** in its own commit, the attempt records its
  classification (its read revision, and each sent unit with its intent id,
  none for a default, and sent value). **The same commit records the
  classification's conflicts in review.** The record is refused if the
  revision moved since the read started: the row is classified again, so a
  superseded or newly ineligible value is never dispatched.
- **The handoff** of the recorded request to the transport is serialised
  with the user writers. If the revision moved since the record, the request
  is never handed off: the attempt is abandoned and the row held.
- **A crash, a lost answer or a refusal** leaves it unresolved.
- **Before D3, an unresolved attempt is settled read-only,** by a read that
  started after its request could no longer commit (the client's dispatch
  window after the record, retries included, plus the server's statement
  timeout, plus a margin) and after the row's last local commit. Until then
  the row waits. The deadline is a stated pre-D3 assumption (§9).
- **Settlement,** for each attempt unit with a live intent, dependencies
  first:
  - if the cloud value equals the intent, the cloud's dependencies equal its
    context, and no dependency still has a live intent, the unit converges:
    it takes the cloud value, the intent is consumed, and it leaves review;
  - otherwise it goes to review (a companion waits for its parent).

  Every unit is then held: settlement and the classification that follows
  use the same read, as **one step** (`settle_and_classify`), and that
  classification's acknowledgement reconciles the rest. A matching cloud value never proves who wrote it, so
  settlement never infers agreement from "cloud equals what we sent"
  (revision 5's inference is withdrawn).
- **In D3,** the server receipt makes the outcome exact (D0 §6), and the
  attempt is acknowledged by its replay, except where D0 §6 omits the
  original evidence (an oversized acknowledged image): that replay is
  settled read-only, as above.

### 3.4 Acknowledgement

Each classification has at most one acknowledgement.

- **The answer** is the server's row after the save; a classification that
  sent nothing is acknowledged with its own read. By the save's
  precondition, the answer's unsent units equal the read except for the
  server's own effects of the save (a cleared region).
- **It is ignored** if it belongs to another row; if the revision moved since
  the read started (for a pull) or since the pre-send record (for a save); if
  the attempt is not the current one or carries another classification; if
  the answer does not cover every sent unit, or lacks a unit it claims (the
  attempt then stays for settlement); or, for a pull, if its answer is not
  its own read, or while an attempt is outstanding. **An ignored
  acknowledgement holds the row,** so a read that lost a race is never the
  last word: the next sync reads again.
- **`evidence`** is the set of units the answer covers: before D3, only the
  sent units; in D3, the whole returned row. **Units outside `evidence` are
  never touched**, and are held.
- The classification's conflicts enter review (if the pre-send record has not
  already recorded them).

For each unit in `evidence`, with `A` its acknowledged value, a unit that
**takes** `A` sets base to `A` and local to `apply(L, A)`, and its intent and
review retire:

| Unit | Takes `A` |
|---|---|
| sent (a sent intent, or a default) | always |
| `shared_same` | if it has no intent, or `A` equals the intent and no dependency of it still has a live intent (a companion waits for its parent) |
| `unchanged`, `apply_remote` | unless the classification is under review |
| `conflict` | never |

Afterwards, a unit in `evidence` with no intent, not under review, whose base
or local value differs from `A`, is held; any other unit in `evidence` is no
longer held.

### 3.5 Resolving a review

The dialog shows the local value and the review entry (§2): the cloud value
and the dependency values. The resolution carries what the dialog showed, and
**is rejected if the row no longer holds exactly that,** if no classification
has read the cloud value since the review began or the unit was last edited,
or while an attempt is outstanding.

The chosen value (the local one, or the shown cloud value) becomes local and
a fresh intent whose context is the shown dependency values; the base takes
the shown cloud value. The next sync then sends a local choice, consumes a
cloud choice, carries either with a pending replacement as a companion, or
conflicts again if the cloud has moved since.

A unit also leaves review when both sides converge (§3.1), and when its
intent is consumed (§3.3, §3.4).

## 4. Unit policies

### 4.1 Assessment and identity

- An assessment intent's context is the identity the editor showed.
- A taxon replacement carries the assessment (§3.2): the user's companion,
  otherwise an explicit clear, as the web clears it on a free-text
  reidentification.
- A live assessment intent decided for another taxon conflicts (§3.1), and
  holds the new identity with it: there are no writes beside manual work.

### 4.2 Point and geography

- A geography intent's context is the **coordinates** of the point the user
  chose or the editor showed, compared with the merge tolerance; a provenance
  change is not a move. The dialog already remembers which coordinates
  produced a country lookup (`ui/observation_details_dialog.py:4155`).
- **A point intent records whether the user moved the point:** whether the
  submitted coordinates differ exactly from the coordinates the editor
  showed, or a superseded live intent had moved it. It is never inferred by
  comparing values across the tolerance. A local resolution keeps the
  reviewed intent's operation; with no intent, choosing local coordinates
  that differ exactly from the shown cloud point is a move. A migration
  candidate moves if its local coordinates differ from a usable base, or the
  base is unknown.
- **A moved point is compared exactly:** the cloud holds it only if its
  coordinates are exactly the intent's (and the pair equal). An unmoved
  point intent compares with the tolerance.
- **A sent point is one of two operations** (D0 §5.1, §5.2):
  - **`set_point`** when the user moved or cleared the point and the cloud's
    coordinates are not exactly the new ones: the desktop's NULL altitude
    and accuracy. It is a replacement (§3.2).
  - **`annotate_point`** otherwise: the pair at the cloud's exact
    coordinates; the server keeps the coordinates, altitude, accuracy and
    geography, and refuses it if the point has moved.
- Because contexts compare local projections, editing the country of a
  phone-recorded point (one with altitude and accuracy) is not a dependency
  move.

### 4.3 Identity evidence

- Intents and bases hold the wire identity: the name, `common_name`, and the
  complete tuple with `raw` exactly as received.
- The local proof projection is separate and is never an intent value.
- First import and update share one projection, which never promotes
  suggestion text into a name.
- The model represents the identity as one opaque value. C1 implements the
  projections and tests them.

### 4.4 Visibility narrowing during review

Under review, a `visibility` intent is sent **alone** only when:
- its decision is `send` (so `R = B` literally, and it is not under review);
- its value is strictly narrower than `R`.

Only visibility is sent; its acknowledgement settles it and any converged
units (§3.4), and nothing else. Outside review, visibility is an ordinary
unit. A local narrower value without an intent is
evidence of nothing.

## 5. Lossless apply

`apply(L, A)` changes only what the wire carries:

- **`date`:** the day only. The local time of day is kept. If the days are
  equal, local is unchanged.
- **Point:** coordinates and the pair only. Local holds no altitude or
  accuracy.
- **Identity:** the wire identity. The proof projection is recomputed locally.

## 6. Migration (B2)

`migrate()` in the model is the executable rule. Migration never invents an
edit and never discards one:

- **A unit whose base is missing or unusable,** including a key absent from a
  partial snapshot (absent is not NULL) and a value of the wrong shape or
  with unusable members, gets the base `UNKNOWN`.
- **Each unit with an unknown base, or whose local projection differs from a
  usable base** (a legacy dirty row, or a row stamped synced over an
  in-flight edit, the B4 scenario), becomes a **candidate**: an intent for
  its local value, with the local dependency values as context, under
  review, and held so the row is read first. It is sent only after
  the user resolves it, and a legacy dependent stays bound to its legacy
  dependency (a legacy country travels with its legacy point). A difference
  that disappears under projection, such as a time of day, media-only
  dirtiness or the point's cloud-only members, is not a difference.
- **Preserve-only units** never go to review; a differing one is held until
  a full read applies the cloud's value.
- **The hold** covers the reviewed units and whatever the review holds
  (§3.1); the §4.4 narrowing may still be sent beside it.
- **Clean rows:** no intents, no review.
- **Unlinked rows:** the create path sends them.
- **The `settings` key/value snapshots** move to the baseline table in one
  transaction, with their child sections and accepted decisions (a B2 test,
  outside the model).

The owner is the only desktop user, so a one-time review of legacy
differences is accepted (owner decision, 2026-12-14: no compatibility code).

## 7. What the model does not cover

(The open pre-D3 assumptions are listed in §9.)


These stay in D0 and are checked by their own tests:
- the server's answers, receipts and replay (D0 §3, §6);
- deletion (D0 §9);
- the D1 items of D0 §14.2.

C1 tests these local parts separately:
- the identity projections (§4.3);
- child units;
- AI selection;
- `spore_statistics`.

## 8. Review history

- **Revision 5:** the Codex challenge held the oracle. Every trace it gave is
  now a named test in `test_intent_model.py`:
  - a pre-send match that cannot establish authorship;
  - a partial answer that nulled the omitted units;
  - context taken from the current row instead of what the user saw;
  - companions dropped from the payload;
  - reviews that never cleared;
  - a missing attempt guard;
  - the narrowing scope;
  - migration;
  - the point context;
  - a vacuous enumeration.
- **Revision 5.1:** the enumeration checks the exact decision and outcome of
  every scalar state, and both resolutions of every review. A mutation test
  proves it rejects a model that sends every intent to review.
- **Revision 5.1 challenge** (Codex `gpt-6.2-astra`, 2026-12-14): the oracle
  was held. Every finding below was reproduced on the 5.1 model before
  revision 5.2 fixed it, and each is now a named test in
  `test_intent_model.py`.

  | Finding | Rule in 5.2 | Test |
  |---|---|---|
  | 1. A pull acknowledgement had no guard; a delayed one lowered the base, and a narrowing intent then widened the web's private choice | every acknowledgement checks its classification's base revision (§3.4) | `test_a_delayed_pull_acknowledgement_is_ignored`, `test_out_of_order_classifications_acknowledge_only_the_first` |
  | 2. `begin_send` read the current intents; an edit between `payload` and `begin_send` was consumed | one frozen classification (§2) | `test_an_edit_between_classification_and_the_pre_send_record_is_never_consumed` |
  | 3. An unanswered write could land after read-only settlement, undoing the user's choice | settlement waits for the dispatch window, statement timeout and margin (§3.3) | `test_an_attempt_is_not_settled_while_its_request_could_still_commit` |
  | 4. "Travels together" compared the context with the old remote taxon; a replacement could omit the assessment | dependencies against the installed value (§3.1); a replacement carries every dependent (§3.2) | `test_an_assessment_decided_for_the_old_taxon_never_travels_with_the_new_one`, `test_a_taxon_replacement_clears_the_assessment_by_default` |
  | 5. A review consumed a companion before its parent moved; a lost narrowing answer lost the conflicts | under review only the narrowing is acknowledged (§3.1, §3.4); conflicts recorded with the attempt (§3.3) | `test_a_review_never_consumes_a_companion_before_its_parent_moves`, `test_a_conflict_is_recorded_before_the_narrowing_is_dispatched` |
  | 6. A provenance edit erased the phone's altitude and accuracy; the server kept the region on a country change and compared moves with a tolerance | `annotate_point` (§4.2); the simulated server follows D0 §5 | `test_a_provenance_edit_keeps_the_phone_altitude_and_accuracy`, `test_a_country_change_clears_the_region`, `test_the_server_compares_a_move_exactly` |
  | 7. A stale editor or dialog authorised a change the user never saw | the writer compares the shown value (§2); resolutions carry the shown values (§3.5) | `test_an_editor_left_open_across_a_pull_never_overwrites_the_value_it_did_not_show`, `test_a_stale_review_dialog_is_rejected` |
  | No executable migration | `migrate()` (§6) | the migration tests |
  | A preserve-only unit entered review | §3.1 rule 1 | `test_a_preserve_only_unit_never_enters_review` |
  | An unknown base compared full points | local projections (§2) | `test_a_missing_base_compares_local_projections` |
  | Held cloud values left the row clean | held units keep it pending (§3.4) | `test_a_cloud_only_change_held_by_a_review_keeps_the_row_pending_and_lands_after_the_choice` |
  | The acknowledgement's dependency check fell back to `None` | it falls back to the classified read (§3.4) | `test_the_acknowledgement_takes_an_omitted_dependency_from_the_read` |
  | `shared_same` consumed an intent the answer did not equal | §3.4 table | `test_a_converged_intent_is_consumed_only_by_an_answer_equal_to_it` |

  Test gaps closed: `_row_for` honours `local` without an intent; synthetic
  attempts carry their own intent ids; the enumeration adds unknown bases and
  reviews, and checks decisions and outcomes separately, each against three
  mutants; new cases cover out-of-order classifications, review plus
  narrowing plus a lost answer, and dependency edits on both sides of the
  pre-send record. The B2 revert e2e test also checks the cloud value and that
  the review survives later syncs.

  Child units and identity projections stay C1 obligations with their own
  tests (§7), including retaining the local proven concept after
  `preserved_unresolved`.
- **Revision 5.2, challenge round 1** (Codex `gpt-6.2-astra`, 2026-12-14):
  the oracle was held, with 19 findings. Each was reproduced on the round's
  commit (`ed72143`) before it was fixed. Each is answered below, by a rule
  and a named test.

  | # | Finding | Rule now | Test |
  |---|---|---|---|
  | 1 | An older `shared_same` acknowledgement cleared a newer stale-editor review, and the next sync widened private to friends | a unit whose intent is not the classified one keeps its review (§3.4) | `test_an_older_acknowledgement_never_clears_a_newer_review` |
  | 2 | A web write between the read and the save was overwritten (audience, taxon, point) | the save's precondition is the read (§3.2); B2's pre-D3 means are open (§9) | `test_a_web_write_between_the_read_and_the_save_refuses_the_save` |
  | 3 | A superseded widening was dispatched | the pre-send record is refused when a sent intent changed (§3.3) | `test_an_edit_between_classification_and_the_pre_send_record_is_never_sent_or_consumed` |
  | 4 | Evidence for one sent unit retired the attempt | an answer must cover every sent unit (§3.4) | `test_an_answer_that_misses_a_sent_unit_keeps_the_attempt` |
  | 5 | A dialog that showed another taxon resolved the assessment | the resolution carries the whole shown entry (§3.5) | `test_a_dialog_that_showed_another_taxon_cannot_resolve_the_assessment` |
  | 6 | Choosing the cloud's assessment was replaced by the default clear | every resolution is an intent bound to the shown dependencies (§3.5) | `test_choosing_the_cloud_assessment_keeps_it_beside_the_new_taxon` |
  | 7 | A converged unit kept offering an obsolete cloud value while another unit conflicted | converged units are acknowledged under review (§3.1, §3.4) | `test_a_converged_unit_leaves_review_while_another_still_conflicts` |
  | 8 | A companion bypassed the stale-editor guard | the guard covers every unit written (§2) | `test_a_companion_written_from_a_stale_value_goes_to_review` |
  | 9 | Tolerance drift turned a pair edit into a destructive `set_point`; an unproven `shared_same` advanced the base | the operation follows the user's edit (§4.2); an answer that does not equal the intent leaves the base (§3.4) | `test_a_pair_edit_is_an_annotation_even_when_the_coordinates_drifted_inside_the_tolerance`, `test_a_converged_intent_is_consumed_only_by_an_answer_equal_to_it` |
  | 10 | A country was checked against the intent's coordinates, but annotate keeps the cloud's | the installed value follows the planned operation (§3.1) | `test_a_country_is_checked_against_the_coordinates_the_annotation_keeps` |
  | 11 | A sent-only answer and a settlement left divergent rows clean | held units (§2, §3.3, §3.4) | `test_a_sent_only_answer_holds_what_it_cannot_see`, `test_a_settlement_holds_a_default_it_cannot_decide` |
  | 12 | A stale editor's day edit overwrote a newer time | the writer takes only the edited parts (§2) | `test_a_day_edit_from_a_stale_editor_keeps_the_newer_time` |
  | 13 | A read taken before the deadline could settle | the settling read must start after it (§3.3) | `test_an_attempt_is_not_settled_while_its_request_could_still_commit` |
  | 14 | A sent-only answer during an edit followed D3 rather than the audit plan's generation rule; a resolution made an outstanding answer stale | the first is intended (§2, base revision); resolutions wait for the attempt (§3.5) | `test_an_older_acknowledgement_never_consumes_a_newer_intent`, `test_a_review_cannot_be_resolved_while_an_attempt_is_outstanding` |
  | 15 | A missing or partial base started clean; an absent key read as NULL | §6 | `test_a_row_without_a_base_is_read_before_it_counts_as_clean` |
  | 16 | The enumeration accepted a broken base | it checks base, intents, attempt, review, held and a later edit, with attempts under review; acknowledgement mutants | `test_the_outcome_check_rejects_a_wrong_acknowledgement` |
  | 17 | Nothing checked that `region` is never written | the server refuses it (§3.2) | `test_the_server_refuses_a_preserve_only_unit_and_no_payload_carries_one` |
  | 18 | The e2e "durable review" could pass before a review exists | today's code has no review store; the test names what B2 must add when it removes the marker | the e2e docstring |
  | 19 | §3.2 both required and forbade an unchanged companion | §3.2 reworded | — |

  Found while round 1 ran: a provenance change made a pending country
  conflict. A point dependency's context is now its coordinates
  (`test_a_provenance_change_never_makes_a_country_conflict`).

- **Revision 5.2, challenge round 2** (Codex `gpt-6.2-astra`, 2026-12-14):
  the oracle was held, with 19 findings. Each was reproduced on `487a213`
  before it was fixed. Round 2 replaced several narrow guards by four general
  rules: one local **revision** guarding every commit derived from a read;
  reviews end only by resolution or convergence; reads are complete; and
  settlement holds every unit.

  | # | Finding | Rule now | Test |
  |---|---|---|---|
  | 1 | A read that started before an edit consumed it (pull and settlement) | revision at read start (§2, §3.3, §3.4) | `test_a_read_that_started_before_an_edit_never_consumes_it`, `test_a_settling_read_that_started_before_an_edit_never_consumes_it` |
  | 2 | A web change and revert passed the simulated precondition | row version (§3.2) | `test_a_web_change_and_revert_between_the_read_and_the_save_refuses_the_save` |
  | 3 | An ordinary edit dismissed a privacy review | only resolution or convergence ends a review (§2) | `test_an_ordinary_edit_never_dismisses_a_review` |
  | 4 | A conflict created after the read left a widening eligible | the pre-send record checks the revision (§3.3) | `test_a_conflict_created_after_the_read_stops_the_widening` |
  | 5 | An older acknowledgement restored a stale dialog | revision guard; an edit under review resets the entry (§2) | `test_an_edit_under_review_invalidates_the_open_dialog` |
  | 6 | Settlement left divergent unsent units on a clean row | settlement holds every unit (§3.3) | `test_a_settlement_holds_every_unit_until_a_full_read` |
  | 7 | An absent key read as NULL | complete reads (§2) | `test_an_incomplete_read_is_never_evidence` |
  | 8 | A pair edit became `set_point` (composed coordinates; a superseded move) | moved from the submission; `set_point` only when the cloud lacks the exact new coordinates (§4.2) | `test_a_pair_edit_from_an_editor_behind_a_tiny_pull_move_is_an_annotation`, `test_a_move_back_to_the_cloud_point_keeps_the_measurements` |
  | 9 | A stale editor's country was rebound to the pulled point | a companion's context is chosen or shown, never taken from the row (§2) | `test_a_stale_editors_country_stays_bound_to_the_point_it_showed` |
  | 10 | The tolerance discarded an explicit move | a moved point compares exactly (§4.2) | `test_an_explicit_move_inside_the_tolerance_is_a_move` |
  | 11 | A legacy country converged with the old point and was then cleared | migration candidates (§6) | `test_a_legacy_country_travels_with_its_legacy_point` |
  | 12 | A sent companion kept an obsolete review | a taken unit's review retires (§3.4) | `test_a_sent_companion_retires_its_review` |
  | 13 | An unusable legacy unit raised; a preserve mismatch started clean | §6 | `test_an_unusable_legacy_unit_is_unknown_and_a_preserve_mismatch_is_held` |
  | 14 | An answer acknowledged a crossed classification | the attempt carries its classification (§2) | `test_an_answer_for_another_classification_is_ignored` |
  | 15 | A country alone had no point binding | §3.2 | `test_a_country_alone_is_bound_to_its_point` |
  | 16 | The installed-coordinate test passed with its rule removed | a distinguishing fixture, and its mutant | `test_the_installed_coordinate_test_rejects_the_intent_coordinates` |
  | 17 | The enumeration accepted dropped conflict intents; no live sent attempts; the later edit used the default classifier | the enumeration checks the live intent, has live and superseded attempts, and uses the candidate throughout | `test_the_outcome_check_rejects_dropping_a_conflicting_intent`, `test_the_later_edit_uses_the_candidate_classifier` |
  | 18 | The ambiguous-narrowing test sent before the review existed; the e2e date test passed without a sync | both rewritten | `test_an_ambiguous_narrowing_under_review_is_not_resent`, `test_a_notes_only_sync_keeps_the_local_time_of_day` |
  | 19 | §4.4, §6 and §3.3 disagreed with §3.4, the narrowing exception and D0 §6 | reworded | — |

  Consequence, intended: an edit made during a push now makes the push's
  answer stale; before D3 the attempt settles read-only, and an edit to a
  sent unit is reviewed. This is the audit plan's accepted B2 rule ("can show
  a spurious conflict, but never loses data").

- **Revision 5.2, challenge round 3** (Codex `gpt-6.2-astra`, 2026-12-14),
  the last round the task allowed: the oracle was held, with 20 findings,
  all reproduced on `975fd4f`. 16 were fixed; findings 1 and 9 are owner
  decisions (§9); finding 12 is a recorded limitation.

  | # | Finding | Disposition | Test |
  |---|---|---|---|
  | 1 | A web change and revert completed before the read let a widening through, by value | **owner decision** (§9, item 3) | — |
  | 2 | A withdrawn widening was dispatched after the record | the handoff is serialised with writers (§3.3) | `test_an_edit_before_the_handoff_abandons_the_recorded_request` |
  | 3 | Two pull answers left the row clean at an old version | an ignored acknowledgement holds the row (§3.4) | `test_two_pull_answers_never_leave_the_row_clean_at_an_old_version` |
  | 4 | Settlement consumed a companion before its parent | companions wait in settlement too (§3.3) | `test_a_settlement_keeps_a_companion_while_its_parent_waits` |
  | 5 | A legacy country with a missing base converged with the old point | unknown-base units are candidates (§6) | `test_a_legacy_country_without_a_base_stays_bound_to_the_legacy_point` |
  | 6 | Keeping a refused annotation made a `set_point` | a resolution keeps the operation (§4.2) | `test_keeping_a_refused_annotation_keeps_it_an_annotation` |
  | 7 | A small web move at the origin, and a second local coordinate edit, went unseen | cloud-to-cloud and coordinate-editor comparisons are exact (§2) | `test_a_web_move_inside_the_tolerance_conflicts_with_a_desktop_move`, `test_a_coordinate_edit_from_a_stale_editor_is_reviewed_exactly` |
  | 8 | A re-read revalidated a dialog from before an edit | review generations (§2) | `test_a_reread_review_never_revalidates_a_dialog_from_before_an_edit` |
  | 9 | A half-applied legacy location sequence (moved point, old region) was certified clean | **owner decision** with §9 item 1: the model's saves are atomic, as D3's are; how B2 makes its compound saves atomic, or detects a partial one, is the pre-D3 transport choice | — |
  | 10 | A malformed legacy point raised | members are validated (§6) | `test_a_malformed_legacy_point_is_unknown` |
  | 11 | A waiting companion offered an obsolete cloud value | entries of units under review are refreshed by every read (§2) | `test_a_waiting_companion_shows_the_current_cloud_value` |
  | 12 | A chosen cloud assessment shows beside the held local taxon until the review ends | **limitation**, not fixed: transient local display, no wrong write; making the dependency and dependent apply together locally is left to C1's UI | — |
  | 13 | A truncated answer read as NULL | answers must hold what they claim; a pull acknowledges only its own read (§3.4) | `test_an_answer_must_hold_what_it_claims_and_a_pull_only_its_own_read` |
  | 14 | A mutable payload; identity-only comparison | immutable classification, compared by value, dispatched from the record (§2) | `test_a_classification_is_immutable_and_compared_by_value` |
  | 15 | A classification was accepted by another row | bound to its row (§2) | `test_an_acknowledgement_for_another_row_is_ignored` |
  | 16 | Reads without a version; a country with no point unbound | §2, §3.2 | `test_a_read_needs_its_version_and_a_country_without_a_point_is_bound_to_none` |
  | 17 | The public functions could not compose settlement and classification | `settle_and_classify` (§3.3) | `test_settlement_and_classification_are_one_step` |
  | 18 | Equivalent JSON was written; a no-change save bumped the version | structural JSON; D0 `no_change` (§2) | `test_equivalent_wire_values_are_not_written` |
  | 19 | The enumeration missed unrelated cloud writes and explicit clears | whole-row outcome checks, `None` as a value, two new mutants | `test_the_enumeration_rejects_a_wrong_model` |
  | 20 | The e2e assessment test passes with sync disabled | today's code has no review store; the test names what B2/C1 must assert when it removes the marker | the e2e docstring |

  Side effect of round 3's exact cloud comparison: annotate's installed
  coordinates can no longer differ from the intent's beyond the tolerance,
  so round 2's installed-coordinate mutant became unobservable and was
  removed. The planned-operation rule stays as the definition.

## 9. Open decisions for the owner

**Owner decision, 2026-12-14: D1 and D3 come before B2 changes the push**
(parent plan §9, "Order"):
- **Decision 1** is resolved as option (b). Before D3, the push is not changed
  and no interim precondition is built. The affected saves move to
  `save_observation` in D3.
- **Decision 2** is resolved by D3's receipts. No client settlement deadline
  is built.
- **Decision 3** stays open, with a recommendation to accept comparing the
  base by value (the ordinary three-way behaviour).

B2 implements only the local half of this specification: intents, review,
the one-transaction commit, and migration. The pushing half (§3.2–§3.4 on the
wire) lands in D3 against the receipts.

The model encodes the target behaviour. These pre-D3 points are not the
model's to decide:

1. **The save's precondition before D3 (§3.2).** D3's `save_observation`
   checks the row version. Today's push is a plain PATCH, and some saves are
   several requests (a name PATCH then the identity RPC; the location RPC
   then a PATCH). B2 can:
   - (a) filter each write on the version it read (for example a PATCH
     conditioned on the read `updated_at`), with multi-request saves
     re-chained or collapsed; or
   - (b) hold the affected saves until D1/D3; or
   - (c) accept the read-to-write window for some units.

   Option (c) means a web change made between the read and the write can be
   overwritten, including an audience narrowing.
2. **The settlement deadline (§3.3).** Read-only settlement is safe only if
   a dispatched request can no longer commit after the client's dispatch
   window plus the server's statement timeout plus a margin. That needs a
   bounded client retry window and a known statement timeout for the API
   role, and it assumes that no proxy queues a request beyond that. D3's
   receipts remove the assumption.
3. **A web change and revert before the desktop's read (round 3, finding
   1).** The desktop compares the cloud with its base **by value**. If the
   web widens and then narrows back to exactly the value the desktop last
   saw, all before the desktop's read, a pending desktop widening is sent:
   the desktop user decided against that same value. Making it a review
   instead needs a per-unit cloud history (for example a per-unit version, or
   the row version recorded with each base), and turns every unrelated web
   edit into a review unless it is per unit. The owner decides whether
   visibility (or every unit) needs that.
