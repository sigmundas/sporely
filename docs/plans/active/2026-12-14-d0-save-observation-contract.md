# D0: the `save_observation` server contract (revision 4.1, 2026-12-14)

Revision 4.1 closes the D1 server items of §14.2 (see §15). It changes only
the server and recovery rules D1 implements. §7 and the C1 items of §14.1 are
unchanged.

Milestone D0 of `2026-12-14-sync-integrity-audit.md`. This fixes the server
contract that B2 (local edit generation and sync commit), C1 (field registry)
and D1 (the RPC in an isolated stack) build on. Production migration,
deployment and privilege changes stay owner-gated.

The client-visible parts are summarised in `docs/supabase-sync-contract.md`
("Version-checked observation saves"), identical in both repositories, which
keeps the implemented server capability apart from what released clients use
(owner decision 10, 2026-12-15). This document stays the normative text.

**D1 approved in principle (owner, 2026-12-15),** with the decisions recorded
in `2026-12-14-sync-integrity-audit.md` §0 (fourth round).

**Gates (owner, 2026-12-14: the gate is split):**
- **B2** builds on §0, §7.0 and §11, after a focused Codex check of that part.
- **C1 and D1** build on everything else, after this revision's challenge
  finds no blocker.

## 0. Decisions

**Owner, 2026-12-14:**
- Atomic identification is part of `save_observation`, with no interim
  desktop protocol.
- Version-checked deletion has its own design (§9).
- No compatibility code for older desktop installations.
- The five simplifications:
  - **(a)** no acknowledgement retention before D3, except the
    unconfirmed-write record of §7.0;
  - **(b)** one outstanding save per observation;
  - **(c)** minimal receipts;
  - **(d)** no automatic narrowing retry;
  - **(e)** no deletion lifecycle columns in D1.

**Design (revision 3):** the location pair is kept by two UPDATEs inside the
call, as `set_observation_location` already does. There is no privileged
setting. Other clients only see the committed final version, and they compare
versions only for equality.

## 1. Column sets and units

C1's registry is the single source and exports explicit physical lists. A
pgTAP test compares the migration's embedded lists with that export, and a
coverage test fails if any physical column of `public.observations` has no
disposition. Inputs are a positive allow-list. Every column has exactly one
write owner.

### 1.1 Versioned columns

| Write owner | Columns | Unit (§7.1) |
|---|---|---|
| Scalar input | `date`, `uncertain`, `unspontaneous`, `determination_method`, `interesting_comment`, `location`, `location_public`, `location_precision`, `is_draft`, `visibility`, `habitat`, `habitat_nin2_path`, `habitat_substrate_path`, the three `habitat_host_*` columns, the three habitat note columns, `notes`, `open_comment`, `publish_target`, `artsdata_id`, `artportalen_id`, `inaturalist_id`, `mushroomobserver_id`, `auto_threshold`, `source_type`, `citation`, `data_provider`, `author`, `spore_data_visibility` | one unit per column |
| Scalar input, grouped | the five `ai_selected_*` columns | **AI selection**: all five or none, enforced by the RPC |
| Scalar input, taxon-dependent | `red_list_category`, `red_list_categories_json` | **assessment**: both or none, enforced by the RPC (§4.4) |
| Scalar input, derived by the client | `spore_statistics` | its own unit (§1.3) |
| Identity operation | `genus`, `species`, `common_name`, `selected_sporely_taxon_id`, `taxon_identity_state`, `taxon_identity_source_system`, `taxon_identity_namespace`, `taxon_identity_external_id`, `taxon_identity_raw_external_id` | **identity** |
| Server, derived from the identity operation | `species_guess` | acknowledged with the identity (§1.4) |
| Location operation | `gps_latitude`, `gps_longitude`, `gps_altitude`, `gps_accuracy`, `location_source`, `location_status` | **point** |
| Location operation | `country_code`, `region_id` | **geography**, always classified together with the point (§5.3) |

C1 confirms the exact names of the habitat host and note columns against the
schema.

### 1.2 Not versioned and not inputs

- **Server-owned:** `id`, `user_id`, `created_at`, `updated_at`,
  `media_version`, `image_key`, `thumb_key`, `sync_key`, `desktop_id`,
  `resolved_sporely_taxon_id`, `row_version`.
- **Outside desktop sync:** `captured_at`, `private_comment`, `ai_state_json`,
  and a cloud `synced_at` column if present. Their writers are unchanged, and
  C1 records each one's owner.
- **The deletion lifecycle columns** do not exist in D1 (§9).

### 1.3 `spore_statistics`

The desktop sends only the value recomputed from its own measurements. It never
sends it when it holds no measurements, or when the measurement sets are
deliberately split between the sides (`cloud_sync.py:6213`, `:6226`–`:6251`).
In both cases the cloud value is kept.

### 1.4 `species_guess`

- It is never an input.
- When the identity operation changes the identity unit (§4.1), the server
  sets `species_guess := "<genus> <species>"`, or NULL when either is empty
  after trimming. The value is derived only from the accepted name in the
  operation.
- Without an identity operation, or when the operation leaves the unit as it
  was (a no-op, `enrichment_refused`), it is untouched. A legacy guess-only
  row keeps its guess.
- On INSERT the creating client sends the derived value or none.
- No sync path promotes suggestion text into a name (§4.5).

## 2. Version column and trigger

- `row_version bigint NOT NULL DEFAULT 1`.
- **The trigger** is `zzx_observations_row_version`, `BEFORE INSERT OR UPDATE
  FOR EACH ROW`, and `ENABLE ALWAYS`.
  - On INSERT it sets `row_version := 1`.
  - On UPDATE it sets `OLD.row_version + 1` if any §1.1 column of the final
    `NEW` is distinct from `OLD`, else `OLD.row_version`.
  - A supplied value is always overwritten.
- **Ordering.** For both events the trigger sorts after every trigger that
  rewrites `NEW`:
  - `trg_observations_updated_at`;
  - `trg_observation_media_version_bump_own`;
  - `trg_location_provenance_invalidate`;
  - the taxon rate row guard.

  It sorts before `zzy_media_key_retirement_guard` and
  `zzz_sync_identity_guard_obs`, which existing tests require to come last
  (`media_key_retirement_test.sql:204`, `sync_key_identity_test.sql:131`).
- **pgTAP asserts:**
  - the ordering, for each event;
  - the `ENABLE ALWAYS` state;
  - a supplied version being overwritten;
  - a content change bumping the version;
  - a non-content update not bumping it;
  - a replica-mode UPDATE still bumping it.
- **Repair rule** for a migration that disables the trigger: in the same
  transaction, bump the touched rows while it is disabled, then end with
  `ENABLE ALWAYS TRIGGER`.

## 3. `save_observation`

```
save_observation(
  p_observation_id        bigint,
  p_expected_row_version  bigint,
  p_mutation_id           uuid,
  p_changes               jsonb,                -- a JSON object of §1.1 scalar inputs; {} allowed
  p_identity              jsonb DEFAULT NULL,   -- §4; omitted and NULL both mean "none"
  p_location              jsonb DEFAULT NULL    -- §5; omitted and NULL both mean "none"
) RETURNS jsonb
```

- `SECURITY DEFINER`, `search_path = ''`, owned by `postgres`. An empty
  search path still searches the caller's temporary schema first for type
  names, so every type name in the bodies D1 runs as the definer is
  schema-qualified (`pg_catalog.jsonb`, …), and D1 does not call helpers
  that cast to unqualified types (it has its own 429 helper). Existing
  triggers the UPDATE fires and Supabase's `auth.uid()` still use unqualified
  `jsonb`, `uuid` and `text` and run as the definer (among them the taxon
  rate trigger's call to the old 429 helper); that needs a direct SQL
  session with the `TEMP` privilege, which end users do not get through the
  API, and is an owner decision for the whole project (§3.5).
- **Floats** are rendered round-trip (`SET extra_float_digits = 1` on the
  function), so the `row` and receipt image carry the exact stored values
  whatever the session's setting, and a client can bind `annotate_point` to
  the point it was given.
- **ACL.** `REVOKE ALL … FROM PUBLIC, anon, authenticated, service_role`, then
  `GRANT EXECUTE … TO authenticated`. pgTAP checks the effective ACL. An
  anonymous call is refused by the ACL, before the function runs.
- **The UPDATE** uses a fixed column-to-input mapping and bound values only.
- **Isolation.** It runs at `READ COMMITTED` (PostgREST's default), so each
  statement sees what was committed before that statement started. It checks
  this on entry, before step 1, and otherwise fails with `P0001` /
  `sporely_requires_read_committed`, as the media-key code does
  (`20261126120000:197`).

### 3.1 Order of operations

All of this runs in one transaction.

1. **Authenticate.** `auth.uid()` must not be NULL, otherwise `42501` /
   `not_owner`.
2. **Type-check every input**, before reading any row:
   - non-null `p_expected_row_version` and `p_mutation_id`;
   - `p_changes` is a JSON object, with keys within the scalar inputs, values
     of their column types, and complete groups (the AI selection and the
     assessment). Temporal values use absolute wire forms only: a `date` is
     `YYYY-MM-DD`, a `timestamptz` is ISO 8601 with an explicit offset or
     `Z`. Relative words (`today`, `now`) are refused, so a retransmission
     always means the same value;
   - `p_identity` and `p_location` match their typed shapes (§4, §5);
   - unknown nested keys and invalid action combinations are rejected;
   - nested key presence is kept.

   Any of these fails with `22023` / `invalid_input`, except a `p_identity`
   that does not match its shape (§4.1), which fails with `22023` /
   `invalid_identity`.
3. **Lock.**
   `SELECT … FROM public.observations WHERE id = p_observation_id AND user_id =
   auth.uid() FOR NO KEY UPDATE`. A missing row and another user's row get
   the same `42501` / `not_owner`. `NO KEY UPDATE` serialises saves on the
   row (it is the lock the UPDATE takes anyway) but does not block a child
   INSERT's foreign-key check (`KEY SHARE`), which would close a deadlock
   cycle with the reference-use sync (§3.7).
4. **Serialise the mutation id.**
   `pg_advisory_xact_lock(hashtextextended(auth.uid()::text || ':' ||
   p_mutation_id::text, 7741))`: one `bigint` key.
5. **Writer checks** (§3.5), in the order the same triggers fire for direct
   DML:
   1. the desktop write stop (blocked client version), then the sync brake:
      `P0001` / `sporely_upgrade_required`;
   2. suspended or missing profile: `42501` / `sporely_account_suspended`;
   3. account being deleted: `P0001` / `sporely_account_deleting`.
6. **Replay.** A new statement, run after step 4's lock was granted, so it sees
   a winner that committed meanwhile, reads the receipt by
   `(auth.uid(), p_mutation_id)`. Receipts live as long as their observation
   (§6), so this answer never expires.
   - **A receipt for another observation:** `22023` / `mutation_id_reused`,
     whatever its status. A receipt is never returned beside another
     observation's row.
   - **An `abandoned` receipt** (§3.6): return the replay envelope with
     `original.status = 'abandoned'`. Nothing is written, whatever the
     payload.
   - **Another receipt:** compare the fingerprint. A match returns the replay
     envelope (§6). A mismatch fails with `22023` / `mutation_id_reused`.
   - **No receipt:** the request is treated as new. The server makes no claim
     about an earlier delivery that left no receipt.
7. **Budget check** (§6). Create the caller's budget row empty if it is
   missing (`INSERT … ON CONFLICT DO NOTHING`), then lock it (`SELECT … FOR
   UPDATE`). A concurrent first insert makes the second caller wait for the
   first to commit, so there is always a row to lock. Check that one more
   receipt fits the window; if it does not, answer `rate_limited`. The check
   charges nothing: the budget is charged only together with a receipt insert
   (steps 9, 10 and 11.3). The row lock is held to the end of the call, so a
   check and its charge are atomic. An empty budget row left by a call that
   recorded nothing is not a charge. A replay never reaches this step.
8. **Version check.** A different `row_version` returns
   `{status: 'conflict', row}`. Nothing is written, recorded or charged.
9. **Resolve** the identity (§4) and location (§5) operations into final
   values, in this order, so that exactly one terminal answer applies:
   1. **The assessment requirement** (§4.4). A replacement without the
      assessment fails with `22023` / `invalid_input`.
   2. **The point binding** (§5.2). A failure returns `{status: 'conflict',
      row, reason: 'point_moved'}`. Nothing is recorded or charged.
   3. **The release decision** (§4.2). The active taxonomy release is read
      **once**, and that single value decides membership and is reported as
      `release_id`. A refusal records its receipt, charges the budget and
      returns `refused`.
10. **Change set.** If no column differs from the locked row, record the
    receipt, charge the budget and return `no_change` with the locked row.
11. **Write, in a fixed order:**
    1. **The first UPDATE** names exactly the changed columns: scalars,
       identity (taxon columns included), the derived `species_guess` and the
       location values, the pair included. Before it runs, the RPC clears the
       taxon guard's own verdict setting (`sporely.reference_rate_limited`)
       and reads it afterwards. On entry the RPC also sets a
       `response.status` or `response.headers` left by an earlier statement
       of the transaction to `200` and `[]`, so an admitted save never
       inherits a 429.
       - **Zero rows with `response.status = '429'`:** the taxon rate guard
         suppressed it. The only write the call has made is the shared
         limiter's own bucket count, which a direct UPDATE makes too. No
         receipt is recorded and the budget is not charged. Return
         `rate_limited`, with HTTP 429 and `Retry-After`.
       - **Zero rows otherwise:** `P0001` / `sporely_save_suppressed`.
    2. **The pair reattachment UPDATE** runs only when the pair the row holds
       after the first UPDATE differs from the pair the operation set. That
       happens when the invalidation trigger nulled it because a coordinate
       changed. It sets only `location_source` and `location_status`, names
       no taxon column, and so the rate guard never suppresses it.
    3. **Record the receipt, charge the budget,** and return `updated` with
       the final row.
12. **Guard errors** raised by an UPDATE propagate with their SQLSTATE and
    hint. The transaction rolls back and nothing is recorded or charged.

### 3.2 Answers

| `status` | When | Written | Receipt | HTTP |
|---|---|---|---|---|
| `updated` | applied | yes | yes (§6) | 200 |
| `no_change` | the values were already present | no | yes | 200 |
| `refused` | identity refused, with no fallback (§4.2) | no | yes | 200 |
| `conflict` | the version differs, or a point binding failed (`reason: 'point_moved'`) | no | no | 200 |
| `rate_limited` | the taxon rate guard, or the receipt budget | no | no | 429 with `Retry-After` |
| `replay` | step 6 found a receipt (§6) | no | — | 200 |

- `updated`, `no_change` and `conflict` carry the complete current `row`,
  including `row_version` and every derived effect.
- `updated`, `no_change` and `refused` also carry
  `identity_outcome ∈ {none, applied, preserved_unresolved,
  enrichment_refused, refused}` and the active `release_id` (read once,
  step 9). `release_id` is NULL when no release is active.
- `rate_limited` carries `retry_after_seconds`, the same value as the
  `Retry-After` header, and `reason ∈ {taxon_rate, save_budget}`.
- The budget is charged exactly when a receipt is recorded: `updated`,
  `no_change` and `refused` here, and the `abandoned` marker of
  `settle_save_attempt` (§3.6).

### 3.3 Errors

| SQLSTATE | Hint | Source |
|---|---|---|
| `42501` | `not_owner` | this RPC |
| `42501` | `sporely_account_suspended` | the ban check (`20261125233000:87`) |
| `P0001` | `sporely_account_deleting` | the erasure fence (`20261126120000:543`) |
| `P0001` | `sporely_upgrade_required` | the client block and the sync brake (`20261014120000:67`, `20261015090000:134`) |
| `P0001` | `sporely_save_suppressed` | this RPC |
| `P0001` | `sporely_requires_read_committed` | this RPC, on entry |
| `23514` | `sporely_privacy_quota` | the quota check. D1 adds this hint at the source (`20260626110000:128`); other CHECK failures keep their constraint names. |
| `22023` | `invalid_input`, `mutation_id_reused`, `invalid_identity` | this RPC |
| `40P01`, `40001` | — | a transaction abort; nothing is recorded |

### 3.4 Client retry rules

- **`rate_limited`:** retry the same request with the same id after
  `Retry-After`, unless an earlier delivery of that id is ambiguous; then the
  settle rule below comes first, and its result is authoritative. The client
  persists the next-eligible time, because waits can be longer than the
  desktop's 60-second sleep cap (`cloud_sync.py:1870`).
- **A transport failure, `40P01` or `40001`:** retry the same request with the
  same id, up to 3 times. After that the attempt has an unknown outcome
  (§3.6).
- **An attempt sent before an ambiguous failure** (a transport error or lost
  answer) **has an unknown outcome.** If a retry then answers with a writer
  refusal (`sporely_account_suspended`, `sporely_account_deleting`,
  `sporely_upgrade_required`), that does **not** prove the original failed.
  The upgrade latch is kept, and the attempt is resolved by §3.6 rule 1 once
  the writer is allowed again.
- **Every other answer** is final for that id, with one exception. An answer
  that records no receipt and whose cause can change later (a writer
  refusal, `sporely_privacy_quota`, `rate_limited`,
  `sporely_save_suppressed`, another guard error) does not end the attempt
  while an **earlier** delivery of the same id is still ambiguous: that
  delivery could still run once the cause is gone, for example after the
  owner frees a privacy slot. The scheduler first settles the id (§3.6),
  and the settle result is authoritative: a receipt is consumed as the
  attempt's outcome; `abandoned` (in either form, §3.6) ends the attempt,
  which is never resent. If the edit is still due, it is classified again
  and sent as a new attempt with a fresh id. `conflict` needs no settle
  (versions only grow, so the earlier delivery would conflict too), nor do
  `invalid_input` and `invalid_identity`.
- **`mutation_id_reused`** means the client reused an id, which is a client
  defect: every attempt gets a fresh random UUID. The attempt is not treated
  as not-applied, because the receipt that caused the answer can later
  cascade away with its own observation. It goes to recovery as an unknown
  outcome and is decided unit by unit (§3.6 rule 3, second branch), never
  cleared as "nothing happened".
- **The budget is per owner** (owner decision 5, 2026-12-15). A
  `save_budget` 429 stops every save of that owner, not only the
  observation that got it: the scheduler persists one owner-wide
  next-eligible time, sends nothing for that owner before it, keeps every
  other pending edit pending (not failed, not a conflict), reports the
  pause, and resumes on its own. A bulk desktop sync of more than 600 edits
  must converge this way without a tight retry loop. A `taxon_rate` 429 is
  per observation and waits only that observation.
- **Who retries.** The attempt scheduler of D3 owns every retry and every
  `Retry-After` wait for `save_observation`. The shared HTTP helper sends a
  `save_observation` request exactly once and never retries it or sleeps on
  a 429 itself (today it does both, `cloud_sync.py:1933`–`:1966`).
- **From delivery to recovery.** A request is *delivered* until it gets an
  answer. While its deadline (§6) holds, the scheduler may resend the
  identical request (same id, same payload) after a transport failure, a
  lost answer, `40P01`, `40001` or a 429, at most 3 times for the
  ambiguous failures. Once those are exhausted, or the deadline or the send
  time is unknown, the attempt moves to recovery (§3.6) and the payload is
  never sent again. `40P01` and `40001` are confirmed aborts: they count
  against the 3 resends but do not by themselves make the outcome unknown.
- **Before any scheduled resend,** the scheduler checks that the attempt is
  still the current intent for each unit it carries. If the user changed one
  of them since (for example restored the visibility a narrowing would
  remove, §8), the old attempt is not resent: it is settled (§3.6), and the
  new intent gets its own attempt after that.

### 3.5 Writer-check predicates

- **New predicates, triggers untouched.** The RPC calls new `private`
  predicate functions owned by `postgres`. They are not granted to API roles;
  the definer RPC calls them. The existing triggers stay exactly as they are,
  with their invoker or definer context, their nested-write and tombstone
  exceptions, and their privileges.
- **The predicates mirror the latest trigger definitions:**
  - the desktop write stop of `20261014120000` (a listed
    `x-sporely-client-version` with an `x-sporely-sync-identity` header);
  - the sync brake as redefined by `20261126120000` §11: an API request
    with an `authenticated` or `anon` JWT, an `x-sporely-sync-identity` that
    is neither `2` nor `3`, and a `python-requests/` User-Agent;
  - the ban check of `20261125233000`;
  - the erasure fence of `20261126120000` (the marker in
    `private.reference_account_deletions`).
- **Equivalence tests.** pgTAP runs the trigger and the predicate over the
  same matrix of cases (suspended, missing profile, account deleting, blocked
  client header, the brake's user agent with identity absent, `2` and `3`,
  and two refusals at once) and asserts they agree on whether the write is
  refused, with which SQLSTATE and hint. That includes precedence: the
  predicates run in the order the triggers fire (step 5).
- **Exceptions, by design.** The trigger and the predicate differ only in
  these cases, and the pgTAP matrix asserts each difference explicitly:
  - **Nested writes and tombstones.** The ban trigger lets any write issued
    by another trigger pass. The fence trigger lets a nested UPDATE pass only
    when it is key-neutral (a nested INSERT, or a nested UPDATE that attaches
    a media key, is still refused; `20261126120000:531`, `:622`). The ban
    trigger also lets a tombstone
    UPDATE pass. The RPC is never a nested write, and it writes no tombstone.
  - **A banned or profile-less caller's no-op.** The ban trigger lets an
    UPDATE pass when the row it writes equals the old row. The RPC refuses
    the caller at step 5, before it knows whether the save changes anything,
    so a suspended account never records a receipt.
  - **Checks that are not writer checks.** For direct DML the quota trigger,
    the identity guard and the taxon rate guard sort before the sync brake.
    So a direct UPDATE from a braked client can be answered with a quota
    error or a 429. The RPC runs all writer checks first, so the same client
    gets `sporely_upgrade_required`.
  - **The RPC's own UPDATE** still passes through every trigger. The
    predicates add a check before any write; they do not replace one.
- **The definer context.** The UPDATE runs as `postgres`, which some
  existing triggers treat as a trusted writer or which bypasses RLS inside
  invoker triggers. D1 closes the two cases where that changes the answer:
  - **The sync-identity guard's rule 2** (a row with both `sync_key` and
    `desktop_id`) exempts trusted roles. The RPC mirrors the caller-facing
    rule after the version check and refuses with the guard's
    `P0001` / `sporely_sync_identity_refused`, recording nothing.
  - **The media-version cascades** (`_media_bump_child_images_on_obs`,
    `_media_bump_mosaics_on_obs`) are invoker triggers. An authenticated
    PATCH reaches only the owner's children through RLS; inside the definer a
    visibility change would reach a foreign-owned legacy child, whose
    ownership guard then refuses the save and names the other owner. Inside
    a save (a transaction-local marker naming the owner, the observation and
    the transaction, set by the RPC around its first UPDATE; an ownership
    change never takes this branch)
    D1 scopes both cascades to the observation's owner, which is what every
    authenticated writer already got. Outside a save they are unchanged, so a
    trusted ownership transfer still bumps the previous owner's children.
  - **Caller-defined triggers.** A trigger runs as the current user, which
    inside the definer is `postgres`. D1 revokes `TRIGGER` on
    `spore_measurement_mosaics` from `anon` and `authenticated` (the only
    table the save writes that granted it); pgTAP asserts no API role can
    attach a trigger to the tables a save writes. Because a trigger attached
    earlier would survive the revoke (and a trigger's `WHEN` predicate runs
    too), the migration locks the table and refuses to install the RPC
    unless the complete trigger definitions on the tables the save writes
    match the reviewed set, including each trigger's firing mode and its
    function's owner. D1's expected value never changes, so fresh installs
    keep working; a later migration that changes a trigger on those tables
    asserts its own value and updates the pgTAP expectation, which prompts a
    review of that trigger under the definer. Twelve other public tables
    still grant `TRIGGER` to those roles; that, like `TEMP`, is a
    project-wide owner decision.
  - **The owner's own children** under a cascade. When the save changes
    `visibility` or `is_draft`, an authenticated PATCH's cascade is refused
    by the image sync-identity guard (a child image with both keys) and by
    the image policy's `WITH CHECK` (a child whose `storage_path` is neither
    the owner's prefix nor a NULL microscope path). The RPC refuses the same
    cases, in that order, on the image rows the cascade actually changes:
    inside a save the cascade checks the rows its own UPDATE returned, so the
    parent's triggers (the quota first) keep their precedence and a child
    committed meanwhile is still checked. An error rolls the save back. The
    principle: the RPC never accepts what an authenticated PATCH of the same
    columns refuses. The
    legacy blank-path images this refuses also block an authenticated
    visibility change today, which is an existing problem for the owner.
- **The account-deleting predicate** reads the marker without a lock, as the
  fence trigger does. Revision 4 had it take the fence's advisory key
  `hashtextextended(user_id::text, 7301)` in shared mode; revision 4.1 drops
  that, because it closes a deadlock cycle with the reference sync (§3.7).
  Without it a save can commit in the instant after the marker commits, as a
  direct UPDATE already can. That is safe: the fence trigger still refuses
  the save's UPDATE once the marker is visible, and whatever slipped in
  before is erased by the later delete stages, receipts and budget included
  (next point).
- **Erasure of receipts and budgets.** Both private tables reference
  `public.profiles(id) ON DELETE CASCADE`, and receipts also cascade from
  their observation. The erasure plan already deletes the profile
  (`delete-account/plan.js`, stage `delete_profile`), so both go with the
  account and the plan needs no new stage. pgTAP asserts the cascade.

### 3.6 Recovery and `settle_save_attempt`

**The settle call.** `settle_save_attempt(p_observation_id bigint,
p_mutation_id uuid) RETURNS jsonb` ends an attempt for good, without its
payload. It has `save_observation`'s security, ACL and isolation (§3). It runs
step 1, then checks that both arguments are non-null (`22023` /
`invalid_input`), then steps 3, 4 and 5 of §3.1 in the same order, with the
same answers. Then:
- **A receipt for the id exists for another observation:** `22023` /
  `mutation_id_reused`, as in step 6.
- **A receipt for the id exists for this observation:** it returns
  `{status: 'receipt', original: {…as in the replay envelope…}, row}`. This
  writes nothing, so it also recovers a lost `refused` or `no_change` answer
  with its `identity_outcome` and `release_id`. Receipts live as long as the
  observation, so this holds however old the attempt is.
- **No receipt:** it checks and charges the budget like a receipt (§6; a
  full budget answers `rate_limited`), records an `abandoned` receipt
  (no fingerprint, `identity_outcome = 'none'`, the current `row_version`)
  and returns `{status: 'abandoned', row}`. From then on a delivery of that
  id writes nothing, at any later time: step 6 answers it with a replay of
  `abandoned`. Because both calls take the same mutation lock (step 4), a
  delivery still in flight either committed first (and settle returns its
  receipt) or finds the `abandoned` receipt.
- **Settle is a writer.** It records a receipt and charges the budget, so
  it runs only in a sync run that may write. A pull-only run (Download from
  Cloud, which makes zero cloud writes) leaves an observation with an
  outstanding attempt pending and does not settle it.
- A repeated settle finds the `abandoned` receipt and returns it as a
  `receipt`. Settle is therefore safe to retry on a transport failure.

**The rules.** None re-sends a payload whose outcome is unknown.

1. **Unknown outcome** (the delivery retries of §3.4 are exhausted, or a
   retry was answered by a writer refusal). The scheduler calls settle,
   retrying settle itself on transport failures and `40P01`/`40001`:
   - **`receipt`:** handled exactly as a replay of that original (§7.3).
     A `receipt` whose `original.status` is `abandoned` (the answer to a
     repeated settle, for example after a lost settle response) is handled
     exactly as `abandoned` below. Clients always branch on the original's
     status, never on `receipt` alone.
   - **`abandoned`:** the attempt never applied and never will. It is
     discarded, and the row is classified again from its base.
   - **`not_owner` for an observation this client owns:** the row is gone.
     The local row keeps its content and enters the existing missing-remote
     review flow (`docs/supabase-sync-contract.md`, "missing remote"). A
     failed lookup (transport) is not this case; the attempt stays pending.
   - **A writer refusal:** the attempt stays pending, its upgrade latch kept,
     and settle runs again once the writer is allowed.
   - **`rate_limited`** (the receipt budget): the attempt stays in recovery.
     The scheduler persists `Retry-After` and retries only settle, never the
     payload. The observation's next save waits behind it (one outstanding
     save per observation).
2. **Unknown age** (a restored queue, a clock that went back, or no
   trustworthy send time). Its deadline cannot be checked, so it is never
   delivered again; it is settled under rule 1. Settle's answer does not
   depend on the attempt's age, because receipts live as long as the
   observation.
3. **A missing image** (a replay or a settle `receipt` of `updated` whose
   receipt stored no `acknowledged_image`, §6). The original applied, but `A`
   is not known:
   - **The current `row_version` equals `acknowledged_row_version`:** `A` is
     the current row.
   - **Otherwise,** for each unit the attempt sent, the rule of §7.0 decides:
     local equals cloud is converged; cloud equals the sent unit, compared on
     the whole unit, is agreed; anything else goes to review.

### 3.7 Lock order

`save_observation` and `settle_save_attempt` take, in this order: the
observation row (step 3), the mutation lock (step 4), the budget row
(step 7), and inside the first UPDATE the locks its triggers take (the
shared-reference rate bucket for a taxon change, the quota key). Two existing
writers take the rate bucket first:
- **`set_observation_identification_v2`** and a direct taxon PATCH: the
  statement trigger takes the bucket, then the UPDATE locks the row. A save
  that changes the taxon on the **same** observation at the same moment can
  therefore deadlock with them. PostgreSQL aborts one transaction with
  `40P01`, which writes nothing; a save is retried (§3.4). The inversion goes
  away when D2 moves the web to `save_observation` and D5 revokes the old
  writers.
- **The reference sync RPCs** take the bucket, then the owner key `7301`
  exclusively (`20261002120000:410`). A save no longer takes `7301` (§3.5),
  so no cycle remains with them.
- **`sync_observation_reference_use`** takes the bucket, then inserts a child
  row whose foreign key takes `KEY SHARE` on the observation
  (`20260828143513:787`). The save's `NO KEY UPDATE` (step 3) does not
  conflict with `KEY SHARE`, so no cycle remains there either. A
  two-session test covers this interleaving.

## 4. Identity operation

Omitting `p_identity` means no identity operation. A rejected or unusable AI
candidate always omits it, and records suggestion history only in the AI
selection unit.

### 4.1 Actions and the columns they write

Every action writes the whole identity unit. Columns the action does not set
become NULL.

| `action` | Name (`genus`, `species`, `common_name`; each nullable) | `selected_sporely_taxon_id` | `taxon_identity_state` | Provider tuple |
|---|---|---|---|---|
| `set_sporely` | the accepted name | required; release-checked | `'sporely_v2'` | optional. If given, `source_system`, `namespace` and `external_id` are non-blank and `raw_external_id` may be NULL. If omitted, all four are NULL. |
| `set_external_unresolved` | the accepted name | NULL | `'external_unresolved'` | required: the same three non-blank, `raw_external_id` may be NULL (the CHECK of `20260922120000:43`) |
| `clear` | the accepted name, or all NULL | NULL | NULL | all NULL |

Those are the only states the cloud allows (`20260922120000:40`). The server
stores the tuple exactly as sent.

**Input shape.** `p_identity` is a JSON object with exactly these keys:
- `action`: one of the three above. Required.
- `genus`, `species`, `common_name`: all three required, each a string or
  null.
- `sporely_taxon_id`: a positive integer. Required for `set_sporely`,
  forbidden otherwise.
- `provider`: an object with exactly `source_system`, `namespace`,
  `external_id` (non-blank strings) and `raw_external_id` (a string or null).
  Required for `set_external_unresolved`, optional for `set_sporely`,
  forbidden for `clear`.
- `fallback`: the string `external_unresolved`. Allowed only for
  `set_sporely` with a `provider`.

Any other key, a missing required key or a wrong type fails with `22023` /
`invalid_identity` at step 2.

### 4.2 Release refusal and enrichment

The release decision is taken once per call (step 9): one read of the active
release decides membership and is the `release_id` reported. Under
`set_sporely` with a concept absent from that release, the cases are tried in
this order:

1. **The locked row already holds that concept**
   (`selected_sporely_taxon_id` equals the requested id), whatever else
   differs: the name, the provider tuple, or both. The RPC never applies a
   fallback here, which would clear a selection the cloud holds. It leaves
   the whole identity unit unchanged and reports
   `identity_outcome: 'enrichment_refused'`. The rest of the save proceeds.
   This extends today's rule (`identity_push.py:139`–`:160`) to a name
   change made together with the enrichment: the client keeps its own name
   as part of the accepted pair (§4.3).
2. **Otherwise, with a provider tuple** and `fallback: 'external_unresolved'`
   in the request, the RPC writes `set_external_unresolved` with that tuple and
   the name, in the same call. It reports
   `identity_outcome: 'preserved_unresolved'`. The client asks for the fallback
   exactly where #112's policy does: the identity has external evidence that is
   not Sporely's own.
3. **Otherwise** it answers `refused`, writing nothing, with reason
   `not_in_release`.

**Malformed input** fails with `22023` / `invalid_identity`.

**Learning of a new release without writing.** D1 adds the read-only
`public.get_active_taxonomy_release()`: `STABLE SECURITY DEFINER`, owned by
`postgres`, `search_path = ''`, reading only `public.taxonomy_v2_releases`
fully qualified. It returns `{release_id}` (NULL when none is active) and
nothing else. Its ACL follows §3: revoked from `PUBLIC`, `anon`,
`authenticated` and `service_role`, then `EXECUTE` granted to
`authenticated`; pgTAP checks the effective privileges. A client re-sends an
accepted pair or a refusal (§4.3) when this value differs from the release
recorded with it.

### 4.3 What the desktop keeps after a refusal or fallback

The desktop **keeps its local proven concept** in every case. This is #112's
invariant: the desktop keeps the stronger proof, and the cloud keeps the
preserved tuple (`test_cloud_identity_cloud_release_refusal.py:184`).

- **`preserved_unresolved`.** The acknowledgement never installs the cloud's
  external tuple locally. It records an **accepted identity pair**: the local
  concept, the cloud tuple and the release id, in #112's refusal record. The
  identity unit's base becomes the cloud tuple, and classification reads that
  local/cloud pair as settled.
- **`enrichment_refused`.** The pair "local concept with tuple, cloud concept
  without tuple" is accepted the same way.
- **`refused`.**
  - The identity unit stays pending and is recorded.
  - The rest goes in a new save with a new mutation id and no `p_identity`,
    withholding the assessment (§4.4).
  - Before any follow-up, a replayed refusal is reclassified against the
    current identity.
  - **The reduced save never takes a newer version on trust.** It is sent
    with the refused request's expected version, so a web edit made since
    turns it into a `conflict`. It may use a newer version (for example the
    `row` of a replay) only after **every** surviving unit has been
    classified again against that row; a unit the cloud changed is then
    decided by classification, never overwritten by the reduced save.
- **Re-sending.** An accepted pair, or a refusal, is re-sent only when the
  local identity, the cloud identity or the active release changes.

### 4.4 Assessment dependency

- **A taxon replacement** is any identity operation whose requested unit (as
  sent, before any release decision) differs from the locked row's identity
  unit. The server compares all nine identity columns exactly, after the
  NULL mapping of §4.1. That includes name-only, provider-to-provider and
  `clear` changes, not only a concept change. Deciding on the request rather
  than the outcome makes the rule independent of the release: a request that
  ends `refused` or `enrichment_refused` must still carry the assessment if
  it asked for a replacement.
- **The assessment is applied whenever the save writes,** whatever the
  identity outcome. Under `enrichment_refused` it belongs to the concept the
  row still holds. Under `preserved_unresolved` it belongs to the name that
  is written.
- **A save that makes a replacement must carry the assessment unit:** both
  members (values, or both NULL for an explicit clear). Otherwise the RPC
  rejects it with `22023` / `invalid_input`. This also applies to creation
  phase 2 (§10).
- **Outside a replacement,** the assessment changes only as a deliberate edit.
- **After a refusal,** the assessment that belongs to the refused taxon is
  withheld.
- **A rejected AI candidate** writes the AI selection unit only.

### 4.5 Wire evidence and local projections

Sync apply and payload building keep stored wire evidence apart from local
display and proof projections:

- **No suggestion is promoted into a name.** Today the pull passes
  `ai_selected_scientific_name` to `resolve_observation_taxon_fields`, which
  can manufacture genus and species when the name and guess are empty
  (`cloud_sync.py:3890`, `taxon_text.py:115`–`:125`). C1 removes that input
  from the sync projection.
- **Legacy guess-only rows.** Promoting their own stored guess is decided by
  C3's audit (plan §5).
- **The raw identifier is never filled for sending or baselining.** The local
  proof may fill `raw` from the normalised id, but that projection is never
  sent and never baselined (`identity.py:113`–`:129`). The wire tuple is stored
  as received.

## 5. Location operations

`p_location` is a JSON object whose `op` key names the operation. Each
operation's other keys are listed below; any other key, a missing required
key or a wrong type fails with `22023` / `invalid_input`. Numbers are JSON
numbers, the pair members and `country_code` JSON strings or null.

### 5.1 `set_point`

Shape: `{op: 'set_point', latitude, longitude, altitude, accuracy, source,
status, country_code?}`. All keys are required except `country_code`.

**It replaces all four coordinate values.** Any of them may change:
- altitude-only and accuracy-only updates at the same latitude and longitude;
- a full clear (all four NULL), with the pair NULL or `('none','skipped')`.

**Validation** holds whatever the provenance:
- `latitude` and `longitude` are both NULL or both set;
- latitude is in `[-90, 90]` and longitude in `[-180, 180]`;
- `altitude` and `accuracy` only beside a point;
- `accuracy ≥ 0`;
- the pair is both set or both NULL, and a non-NULL pair passes the CHECKs of
  `set_observation_location`;
- the desktop sends NULL altitude and accuracy for its own point.

**Effects:**
- **The pair ends as supplied.** The first UPDATE writes it; if the
  invalidation trigger nulled it because a coordinate changed, the
  reattachment UPDATE (§3.1 step 11.2) restores it. A NULL pair stays NULL.
- **Geography,** with "moved" meaning latitude or longitude differs from the
  locked row, compared exactly:

  | | `country_code` key present | key absent |
  |---|---|---|
  | **moved** | `country_code :=` supplied; `region_id := NULL` | both NULL |
  | **not moved** (altitude-only, accuracy-only, pair-only or no change) | `country_code :=` supplied; `region_id := NULL` if the country changed, else kept | both kept |

  So an altitude change and a country correction at the same point go in
  one `set_point`, and the region survives unless the country changed.

### 5.2 `annotate_point`

Shape: `{op: 'annotate_point', at: {latitude, longitude}, pair?: {source,
status}, country_code?}`, with at least one of `pair` and `country_code`.
`at` holds two non-null numbers: annotating "no point" is a `set_point`
clear. A supplied `pair` must pass the provenance CHECK for the point at
`at`, so only an `acquired` pair can be annotated.

- **Same-point provenance and country corrections, in one operation.** This
  covers a pair change, a country correction after a reverse lookup
  (`cloud_sync.py:2322`), or both together.
- **Bound to its point.** Unless the locked row's latitude and longitude equal
  `at` exactly, it answers `conflict` with `reason: 'point_moved'` and writes
  nothing. A country or pair meant for point A therefore never lands on the
  web's point B.
- **What it keeps.** Coordinates, altitude and accuracy are kept. `region_id`
  is kept unless `country_code` changes; then it becomes NULL.
- **When the client may send a pair.** Only when the user's own edit changed
  the pair (recorded by the edit generation), never because the local and
  cloud pairs differ. That is the existing rule (plan §2 intentional
  asymmetries).

### 5.3 Classification

- **Geography is classified together with the point.**
  - When the point is cloud-only, the cloud's geography comes with it.
  - A local geography change on a point the cloud has moved is a conflict,
    and goes to review.
  - A local move's geography effects are decided, sent and acknowledged with
    the move.
- **Only one location operation per save.**
- **D1 pgTAP:**
  - an attributed horizontal move;
  - a move of unknown origin;
  - an altitude-only update (geography kept);
  - an altitude update with a country correction (region kept when the
    country is unchanged, cleared when it changes);
  - a full clear;
  - the reattachment UPDATE skipped when the pair survived the first
    UPDATE;
  - `annotate_point` with the pair, with the country, and with both;
  - `annotate_point` refused after a move;
  - range and pairing rejections;
  - one committed version visible after the two UPDATEs.

## 6. Mutation ids and receipts

**The table.** `private.observation_save_receipts(user_id uuid REFERENCES
public.profiles(id) ON DELETE CASCADE, mutation_id uuid, observation_id bigint
REFERENCES public.observations(id) ON DELETE CASCADE, fingerprint bytea
(NULL only for `abandoned`), original_status text (`updated`, `no_change`,
`refused` or `abandoned`), original_reason text, identity_outcome text, release_id
text, acknowledged_row_version bigint, acknowledged_image jsonb NULL,
image_bytes integer, created_at timestamptz, PRIMARY KEY (user_id,
mutation_id))`, with indexes on `observation_id` (the cascade),
and partial indexes on `(user_id, created_at)` and `created_at` where an
image is stored (the image cleanups).

- **Contents.** `acknowledged_image` (the §1.1 columns as written) is stored
  for `updated` only, when it fits both byte bounds below, and is served for
  30 days. Otherwise it is not stored or no longer served, and its replay is
  resolved by §3.6 rule 3. `no_change`, `refused` and `abandoned` store no
  content.
- **Lifetime.** The minimal receipt (status, outcome, release, version)
  lives as long as its observation: owner decision (c), "minimal receipts
  deleted with the observation". That is what makes replay and settle
  answers independent of age (§3.6). Only the image expires. The receipt
  count is not bounded: it grows by at most 600 per owner per hour, all of
  which could sit on one observation (5.3 million a year at the full
  rate). A receipt without an image is about 200 bytes, so the full rate is
  about 1 GB a year, and deleting such an observation cascades over every
  receipt. Normal use is a few receipts per edit. Whether to cap receipts
  per observation is an owner decision; compacting them is not safe,
  because settle would then report an applied save as never applied.
- **Erasure.** Receipts go with the observation and with the profile (both
  cascades, §3.5).
- **Privileges.** RLS enabled with no policies, and no grants to any API
  role, `service_role` included. pgTAP checks the effective privileges.
- **Budget.** `private.observation_save_budget(user_id uuid PRIMARY KEY
  REFERENCES public.profiles(id) ON DELETE CASCADE, window_start timestamptz,
  admitted integer, image_window_start timestamptz, image_bytes bigint)`,
  with the same privileges as the receipts. It is per owner and independent
  of receipt deletion.
  - **Check** at step 7 under the row lock (`SELECT … FOR UPDATE`); a missing
    row counts as an empty window. The lock is held to the end of the call.
  - **Charge** together with the receipt insert: `INSERT … ON CONFLICT DO
    UPDATE` that starts a new window when the hour has passed and otherwise
    adds one. A call that records no receipt (`conflict`, `rate_limited`, an
    error) charges nothing. This is the shape of the shared-reference
    limiter (`20260830193144:91`), with the charge moved to the receipt.
  - **The limit** is 600 receipts per owner per hour. The `Retry-After` of a
    budget refusal is the time to the end of the window, at least 1 second.
    A replay is free.
- **Byte bounds.** An image is stored only if it is at most 64 KiB, and only
  while the owner's stored image bytes in the current 30-day image window
  stay at or below 8 MiB. Images are served for at most 30 days, so the
  images an owner can be served span at most two image windows: at most
  16 MiB.
- **Image expiry.** An image older than 30 days is never served (replay and
  settle omit it). Physically, every receipt insert looks at most at 100 of
  the caller's own oldest expired images and at most 100 of anyone's, chosen
  from the partial index **before** any row is locked, and clears those it
  can lock (`SKIP LOCKED`; a locked candidate is skipped, not replaced). So
  each call's scan and writes are bounded. Between those, the private
  `purge_observation_save_receipt_images(p_batch_size, p_max_batches)`
  clears expired images in bounded batches (at most 500 x 20 per call,
  oldest first, `SKIP LOCKED`). pg_cron runs it hourly
  (sporely-web `20261214130000`; owner decision 6, 2026-12-15: the schedule
  is required for production), and `admin_sync_health` warns when the job is
  missing, its last run failed, or an image is kept past 30 days plus three
  hours. Backups keep a cleared image until the backup expires (sporely-web
  `docs/plans/active/2026-12-15-d1-follow-ups.md` §3).
- **Fingerprint.** SHA-256 over a canonical encoding of the operation name,
  `p_observation_id`, `p_expected_row_version` and the typed inputs, with
  nested key presence kept. Canonical means every JSON number without
  trailing zeros, a `date` as its validated `YYYY-MM-DD` string, and a
  `timestamptz` by its epoch, so `1` and `1.0` or two spellings of one
  instant are the same request, while an omitted key and an explicit null
  still differ. Nothing in the fingerprint depends on the session's
  DateStyle or time zone.
- **Durations** are exact: "30 days" is 720 hours and "1 hour" is 3,600
  seconds, so serving, cleanup and the budget windows do not shift with the
  session's time zone.

**Replay envelope.**
`{status: 'replay', original: {status, reason, identity_outcome, release_id,
acknowledged_row_version, acknowledged_image?}, row: <current row, authorized
by step 3>}`. `original.status` is `updated`, `no_change`, `refused` or
`abandoned` (§3.6).

**Client rules.**
- **One id per request.** A retransmission reuses the id. A changed payload or
  expected version uses a new id.
- **One outstanding save per observation** (b).
- **Expiry.** The attempt deadline is 25 days, for the client's own hygiene.
  An attempt past it, or of uncertain age (a restored queue, a clock that
  went back, an unknown outcome per §3.4), is never delivered again: it is
  settled (§3.6). A copy already dispatched that arrives later still cannot
  write after a settle, because the `abandoned` receipt lives as long as the
  observation.
- **The deadline is hygiene, not the safety argument.** A late execution
  writes onto the exact version the client classified. The user's intent or
  the release may have changed meanwhile, so the client never re-sends such
  an attempt; anything not settled read-only goes to review.

## 7. Acknowledgement rules

### 7.0 Before D3 (B2)

B2 applies no acknowledgement retention (decision a). It settles a row only
when its generation did not move during the push; otherwise the row stays
pending. B2 never baselines from a re-read.

**Pre-send record (replaces revision 4's "unconfirmed write").** The focused
B2 check showed that a record written after a successful request comes too
late. If the process dies, or the answer is lost, after the server applied `B`
but before SQLite commits, the same-field revert is still lost. So:

- **Before dispatch,** in its own local commit, B2 records the **intent units**
  of the push. These are only the units whose local value differs from the base
  at classification, not every column of the shaped PATCH: today's PATCH also
  carries unchanged fields, and those never count as intent. For each intent
  unit, the record holds the complete unit value being sent (the complete
  identity tuple and name, the complete point and geography), plus the request
  sequence of today's legacy push: name PATCH then identity RPC; location RPC
  then PATCH.
- **A clean outcome:** every request of the push succeeded and the generation
  did not move. Then the record is cleared in the same guarded transaction that
  settles the row.
- **Any other outcome** keeps the record, durably: a crash, a lost answer, a
  partial sequence, or a moved generation.
- **The next classification of that row,** for each recorded unit:
  - **Local equals cloud:** converged, so it is cleared with no review. This
    covers both sides being back at `A`.
  - **Cloud equals the sent unit, compared on the whole unit:** agreed. The
    unit's base becomes the sent value, and classification runs normally. A
    same-field revert (sent `B`, local back to `A`) is then a local change, and
    is pushed.
  - **Otherwise:** review. This includes a half-applied compound unit, where
    the name landed but the identity did not, or the point moved but the old
    region was not cleared. Such a unit is never applied automatically.
- **Consuming the record:** only in the transaction that durably records the
  unit's new base or its review state.
- **Comparing identity:** on the complete tuple and name, not on the
  `sporely:<id>` key of today's comparator (`identity.py:94`).

D3 replaces this record with the attempt record of §7.2. The two have the same
shape and the same lifetime.

### 7.1 Units and their three definitions

The units are those of §1.1. For each unit, C1 defines:

- **Wire image:** the canonical value as stored and returned. Cloud-only
  members are included.
- **Local projection:** the locally stored columns, compared **exactly** (or
  through a per-unit local generation) to detect an edit made since
  classification. Never compared with a tolerance. The point projection has no
  altitude or accuracy.
- **Merge comparator:** classification equality, for example the GPS
  tolerance `1e-6`, the canonical JSON form, and timestamp normalisation
  (`values.py:214`).

The identity comparator covers the name and the complete tuple, not the
concept id alone (`identity.py:85`). The merge comparator is not transitive,
which §7.3 accounts for.

### 7.2 The attempt record (D3)

Persisted before sending:
- the mutation id, the deadline and the expected version;
- the canonical payload;
- the generation `s` and the link generation;
- the predecessor baseline's acknowledged version and local baseline
  revision;
- the **complete remote wire image read at classification**;
- for every unit: the captured local projection, the base, the decision and
  the comparator.

The decisions are: `send`, `apply_remote`, `shared_same`, `unchanged`,
`conflict`, `withheld`.

**Serialisation.** While an attempt for an observation is unresolved, **no
other baseline writer advances that observation's baseline.** That includes
pulls, Download from Cloud and review commits. They leave the row pending, and
the attempt is resolved first, by its answer, a replay, or a read-only
resolution.

**Consumption** happens exactly once, in one transaction that writes values,
flags and counters. It is conditional on the local baseline revision and the
link generation. The acknowledged version and `synced_edit_seq` only ever move
forward.

### 7.3 Applying an acknowledgement

The acknowledged image `A` depends on the answer:

| Answer | `A` |
|---|---|
| a live `updated` | `row` |
| a replay of `updated` | `original.acknowledged_image` |
| a live `no_change` | `row` |
| a replay of `no_change` | the remote image captured at classification: a `no_change` proves it was still current at the expected version when the save ran |

`P` is the live local projection, read inside the acknowledging transaction.

| Decision | Baseline becomes | Local row |
|---|---|---|
| `send` | the unit in `A` (but see §4.3 for identity outcomes) | takes `A`'s canonical form only if `P` equals the captured projection; otherwise `P` stays and reads as a local change against `A` |
| `apply_remote` | the unit in `A` if applied, else its previous value | applied only if `P` equals the captured projection; otherwise kept, a real two-sided change |
| `shared_same`, `unchanged` | the unit in `A`, **only if `P` is merge-equal to it** | if `P` equals the captured projection, it takes `A`'s canonical form, so the next comparison is exact. Otherwise baseline and local are kept, and the row stays reconcile-pending. |
| `conflict` | its previous value | unchanged; the review stays open |
| `withheld` | its previous value | unchanged; pending |

Then:
- **The synced mark.** `synced_edit_seq := s` only if every unit at `s`
  settled. A unit kept at its previous value marks the row reconcile-pending.
- **A replay** settles the original once, then the current row is classified
  before the row can be clean.
- **All of it is conditional** on the `cloud_id`, the link generation and the
  local baseline revision.

**Worked example.** The desktop sends notes `B` at generation `s`, the server
answers `updated`, and the user has meanwhile edited notes to `C`. Result:
cloud `B`, baseline `B`, local `C`, the row pending, and no conflict.

## 8. Visibility narrowing during review

- **When an intent exists.** A narrowing intent is created only when both hold:
  - the user's own edit set the visibility, as recorded by the edit
    generation;
  - the target is strictly narrower than the cloud audience on the classified
    version.

  The intent, with that observed audience and version, is persisted before
  sending. If the cloud is already at or below the target, it is settled as
  convergence and nothing is sent.
- **Send once:** `save_observation(p_changes => {visibility},
  p_expected_row_version => observed version)`.
  - **`updated`, or a replay of it:** only the visibility unit is acknowledged.
    The current audience is reported. If a replay shows the audience has since
    widened, that is a new cloud change, classified normally.
  - **`no_change`:** settled.
  - **`conflict`:** the intent moves to a terminal **stopped** state with the
    audience found. The review asks the user, and the same edit never restarts
    it automatically.
  - **Quota refusal** (`23514` / `sporely_privacy_quota`): stopped, reported
    with the last observed audience and version.
- **A superseded intent** (the user changed visibility again) is replaced, not
  retried.
- **Regression coverage:**
  - the three existing Case F tests;
  - `test_cloud_sync_privacy_narrowing_under_review.py`.

  Under D3, its concurrent-notes test flips: the narrowing stops instead of
  landing, and the still-public state is shown to the user. D3 updates that
  expectation in the same change.

## 9. Deletion: a separate design, not in D1

D1 installs no lifecycle columns and has no `deleting` answer. The deletion
design is its own owner-gated document with its own Codex challenge. It
installs, atomically at activation:
- the lifecycle columns;
- server-only enforcement on INSERT and UPDATE;
- claims;
- recovery work;
- the `deleting` behaviour of `save_observation`;
- a versioned registry and receipt format.

Its obligations:

1. **Children.** A reviewed child manifest or an aggregate child revision, and
   a fence on parent and child writes (adds, updates, reparenting, restores,
   covers, in-flight uploads, which are drained or rejected before finish), in
   the existing lock order (`20261126120000:810`).
2. **Activation conditions:**
   - the web and installed app builds use the claim flow;
   - direct `DELETE` is closed;
   - the media worker enforces the claim before deleting bytes.
3. **Claim and finish.**
   - Both are idempotent and scoped to the owner.
   - Each object gets a terminal outcome: deleted, retained as shared, or
     failed and retrying.
   - A worker lease that can be taken over, and an operator recovery path.
   - The recovery work is created in the same transaction as the claim.
     Abandoned claims are picked up automatically, and finish checks the
     lease generation it was given (§14.2 item 14).
   - The parent deletion commits atomically with a **separate completion
     receipt** that survives it, looked up by owner, claim id and observation
     id under a stated retention.
   - A row whose bytes may be gone never becomes editable again just because
     time passed.
4. **The banned owner's deletion path,** and backup and restore of a pre-claim
   intent versus a committed claim.
5. **The desktop** persists the reviewed version, the child evidence and the
   claim mutation id before deleting anything locally. There is a recoverable
   pending-delete state. Offline deletes and old tombstones are handled.

## 10. Creation and adoption

1. **Before sending.** The client persists a **create marker** with
   `sync_key` and both phase payloads, frozen: the phase-1 INSERT payload and,
   when the observation has an identity to write, the phase-2 request (its
   identity operation, its assessment unit and its **mutation id**). The
   phase-2 mutation id is persisted before phase 2 is ever dispatched.
   - **What phase 1 carries.** When a phase 2 will run, the INSERT carries
     the identity unit and the assessment unit **empty** (all NULL,
     `species_guess` NULL too). Both are written only by phase 2, so a
     phase 2 that ends `refused` leaves no assessment (§4.4) and no half of
     an identity in the cloud. An observation whose identity is a plain name
     (no concept, no tuple) needs no phase 2: its INSERT carries the name and
     the assessment.
2. **The INSERT** is a direct INSERT with `sync_key` and
   `Prefer: return=representation` (`id`, `row_version`, versioned columns).
   An observation INSERT is **never repeated automatically**:
   - not in the desktop's shared HTTP helper, which today retries on
     connection errors (`cloud_sync.py:1933`–`:1941`);
   - not in the web queue (`sync-queue.js:1415`).
3. **After an ambiguous failure,** the client first looks the row up by owner
   and `sync_key`:
   - **Found:** compare it with the **frozen create marker**, never with the
     current local row. The branch depends on whether the marker has a
     phase 2.
     - **A one-phase create** (no phase-2 request): every column of the
       frozen INSERT payload, the name, assessment and `species_guess`
       included, must equal the row's (merge comparator). Then it is adopted
       as settled, at whatever version it has: there is no later phase that
       could overwrite anything. Otherwise: review.
     - **A two-phase create:** every column of the phase-1 payload except
       the identity unit, the assessment unit and `species_guess` must equal
       the row's, else review.
       For the identity unit, the assessment unit and `species_guess`, taken
       **together**:
       - **`row_version = 1` and all three as phase 1 left them** (empty):
         nothing has updated the row since the INSERT. It is adopted at
         version 1 and phase 2 runs against version 1.
       - **All three equal what phase 2 writes** (the identity under the
         identity comparator, the marker's assessment, and the
         `species_guess` derived from the phase-2 name, §1.4): phase 2 may
         have applied. Before recording any outcome-dependent identity pair
         (§4.3), the client settles the persisted phase-2 mutation id
         (§3.6) and branches on the original's status. `updated` or
         `no_change` gives the outcome and the deciding release; the client
         rechecks that the row settle returned still holds the phase-2
         values, and adopts it as settled. `abandoned` (either form) means
         phase 2 never ran and someone else wrote these values: the row is
         adopted with the current row as its base and classified normally,
         with no deciding release invented.
       - **Anything else,** including the empty units at a version above 1
         (a web edit that changed them and changed them back) and any
         mixture of phase-1 and phase-2 values: review.

     Comparing only `selected_sporely_taxon_id` is never enough; the web
     queue already compares the full identity
     (`sync-queue.js:1097`–`:1114`).

     The row is never PATCHed on adoption. The adopted link persists the
     row's version and complete classified identity. Local edits made after
     the marker was frozen are ordinary local changes against that base.
   - **The lookup succeeded and found nothing:** the observation is
     **create uncertain**. It is never re-INSERTed automatically; the user
     chooses whether to recreate it.
   - **The lookup failed:** retry the lookup later; nothing is decided.
4. **Phase 2, identity.** `save_observation(p_identity, p_changes => the
   assessment unit, p_expected_row_version => 1)`, with the frozen phase-2
   request and its own mutation id. It runs automatically only against
   version 1, the version the INSERT proved (point 3). Any other version
   means someone else wrote the row first: classification and review decide.
   It is skipped when the row already holds the phase-2 result (point 3).

## 11. What each gate covers

- **B2** (opened after its focused check):
  - the edit generation, `commit_sync_result`, and review, reconcile-pending,
    child-pending and blocked as separately selectable states;
  - consuming once, with monotonic counters;
  - settling only when the generation did not move;
  - the pre-send record (§7.0).

  B2 stores no `save_observation` attempt; that is D3's (§7.2).
- **C1:**
  - §1, the units and their three definitions (§7.1);
  - the identity actions, outcomes and projections (§4);
  - the location operations and their classification (§5);
  - the `shared_same` and `unchanged` rule (§7.3);
  - the coverage test.
- **D1:** §2, §3, §4, §5, §6 and §10, with their pgTAP obligations.

## 12. Review history

1. **Revision 1:** 21 findings from the first challenge.
2. **Revision 2:** the second challenge confirmed the core and found 17 more.
   The owner accepted simplifications (a) to (e).
3. **Revision 3:** the third challenge confirmed the trigger, authorization,
   coverage and the simplifications. It found one B2 blocker (the same-field
   revert, answered by §7.0) and the C1 and D1 items below.
4. **Revision 4** answers them and goes to a fourth challenge for the C1 and
   D1 gate.
5. **Revision 4.1** closes the D1 items of §14.2 (§15) and goes to a focused
   challenge of the D1 part before the D1 migration starts.

### 12.1 Third-challenge findings and their resolution

| Finding | Resolution |
|---|---|
| B2: the same-field revert under (a) | the unconfirmed write (§7.0) |
| C1: #112's fallback downgrades the local proof; enrichment failure | §4.2, §4.3: accepted identity pairs, `enrichment_refused`, outcome and release in answers and receipts |
| C1: taxon replacement and assessment completeness | §4.4: comparator-based replacement, the whole assessment unit, the AI selection enforced, creation phase 2 |
| C1: altitude-only, clear, ranges | `set_point` (§5.1) |
| C1: country and pair bound to their point | `annotate_point` with `at` (§5.2); geography classified with the point (§5.3) |
| C1: comparator transitivity | the `shared_same`/`unchanged` row (§7.3) |
| C1: suggestion and raw promotion; literal states | §4.5, §4.1 |
| D1: no `no_change` acknowledgement | §7.3: a live `no_change` uses `row`; a replay uses the captured remote image |
| D1: baseline writers versus an unresolved attempt | serialisation (§7.2) |
| D1: an invalid lock call, snapshot visibility, the scope of the reuse claim | §3.1 steps 4 and 6; `READ COMMITTED`; the deadlock claim withdrawn (`40P01` is retried) |
| D1: 429 atomicity | the fixed statement order (§3.1 step 11) |
| D1: an atomic budget, a byte bound, long `Retry-After` | §6, §3.4 |
| D1: a rejected retry after an ambiguous failure | unknown outcome, resolved read-only (§3.4) |
| D1: guard extraction and erasure locking | new predicates with triggers untouched, equivalence tests, the erasure lock (§3.5) |
| Narrowing: intent evidence, the stopped state, the test flip | §8 |
| Creation: transport repeats | the create marker, no automatic repeat, lookup outcomes (§10) |
| Deletion activation | §9.1 to §9.3 |

## 13. Status of the B2 gate (focused check, 2026-12-14)

The focused Codex check of B2 found that the guarded transaction closes D3 and
S1 for the writes it encloses. The separate review state closes D7, removing
the cheap stamp closes S5, and atomic reviewed adoption closes S6's original
failure. B2 should not start as specified, though:

1. **The crash-time same-field revert.** Answered above by the pre-send record
   (§7.0).
2. **"Sent" for today's PATCH.** Answered by intent units only, convergence
   clearing, and no baseline from a GET.
3. **Half-applied compound units.** Answered by request-level outcomes and
   whole-unit comparison, with review.
4. **S4 needs more than a pending flag.** A Download from Cloud that applies
   all images can still overwrite a local child edit made before
   classification (`image_pull.py:348`). Download must keep locally changed
   child fields and their prior signatures until settled, with zero cloud
   writes. A materialized file is staged and published only after the row
   guard passes (`image_pull.py:684`).
5. **Writer ownership, in both directions.**
   - User changes that today commit child content without touching the parent
     must bump `edit_seq` in the same transaction: gallery rotation
     (`ui/main_window.py:17990`), crop and resample measurement geometry
     (`database/models.py:4763`), EXIF capture-time backfill (`:3871`).
   - Sync paths that use the ordinary dirtying writers must not: image
     materialization (`image_pull.py:367`) and child-create recovery
     (`child_identity.py:203`). Their retries go through child-pending.
6. **A complete state mapping and migration.**
   - Every row state is defined: clean, blocked, review-marked, child-pending,
     new, unlinked, and after a reset.
   - The selection rules are shared by the push, the pull pruning and both UI
     selectors (`ui/main_window.py:5599`).
   - Valid `settings` snapshots migrate atomically with their child sections
     and accepted decisions.
   - A linked, divergent row with a missing or invalid baseline enters
     reconciliation rather than wholesale apply (`cloud_sync.py:12322`).
7. **Lifetime guards.**
   - Operations on one observation are serialised, or also compare a local
     baseline revision, so that a slow materializer cannot restore an older
     baseline (`cloud_sync.py:13574`).
   - Cloud-origin creation keeps its source link or a durable import intent at
     insertion (`cloud_sync.py:12784`, `ui/observations_tab.py:12732`).
   - Unlink and reset invalidate outstanding work for the old binding,
     including child links; single-row unlink leaves measurement cloud ids
     today (`cloud_sync.py:3374`).

**Proposal.** Points 4 to 7 are B2's own implementation specification, not
server contract. B2 therefore starts with a design stage, B2.0. It writes these
rules into a B2 specification, adds failing tests for each on the B4 harness
(PR #116), and goes to a Codex challenge. Production code changes only in
B2.1.

## 14. Status after the fourth challenge (C1 and D1 still held)

**Confirmed sound:**
- authorization and replay privacy (the owner lock, uniform `not_owner`,
  receipts cascading with the observation);
- the single-`bigint` mutation lock with a fresh lookup at `READ COMMITTED`.
  D1 enforces the isolation on entry, as the media-key code does
  (`20261126120000:197`);
- the version trigger's placement and physical column coverage;
- no location bypass setting;
- the writer-check locking;
- the replay resolution of `no_change`, for versioned content;
- serialising baseline writers behind an attempt;
- the narrowing stop on `conflict`;
- deletion as a separate gate.

### 14.1 Open: C1

1. **An assessment can be applied to the wrong taxon.** A local Red List edit
   for taxon A can be saved after the web changed the identity to B, and the
   version check passes. The AI-selection gap-fill can also assemble five
   valid keys from two selections (`cloud_sync.py:4037`).
2. **Point and geography can separate on the desktop.** A country decided for
   point B can be acknowledged beside a later local point C.
3. **Canonicalising an unchanged unit can destroy local data.** The desktop
   `date` holds a time (`2026-12-14 15:20:00`), but the push projection sends
   only the day (`push_payloads.py:93`), and the cloud stores a `date`. Taking
   `A`'s form would erase the time. Initial import also reads `captured_at`
   (`cloud_sync.py:12736`). Each unit needs a lossless local apply rule.
4. **The non-transitive comparator** needs one joint decision for all four
   combinations of exact captured equality and merge equality.
5. **A row generation cannot show which field the user edited.** That evidence
   is needed by:
   - the visibility-narrowing intent;
   - same-point provenance changes;
   - "the cloud is already narrower".
6. **Identity evidence.**
   - First import has the same suggestion promotion as updates
     (`cloud_sync.py:12729`).
   - An accepted pair needs the full captured local identity, the acknowledged
     cloud identity and the deciding release. Today's refusal record and
     comparison key are too coarse.

### 14.2 D1 (closed in revision 4.1, see §15)

7. **The budget debit.** A normal `conflict` or `rate_limited` return commits
   the debit without a receipt. Check the budget first, and charge it with the
   receipt insert.
8. **Fallback can still clear a concept the cloud already holds.** This
   happens when the name changes too. Equal selected ids are handled before
   any fallback. The release decision is taken once per call, and clients need
   a way to learn of a new release without writing.
9. **A replayed refusal followed by a reduced save can overwrite a newer web
   edit.** Reclassify every surviving unit before the new request.
10. **Recovery needs three separate rules:** for an unknown outcome, for
    unknown age, and for a missing image. The attempt scheduler, not the
    shared HTTP helper, owns retries and 429s (`cloud_sync.py:1966`).
11. **Creation adoption.** Compare the frozen create marker, the complete
    identity and the assessment, not only `selected_sporely_taxon_id`, as the
    web queue already does (`sync-queue.js:1108`).
12. **The budget table** is included in account erasure, and receipts get an
    owner-level byte bound.
13. **Smaller D1 items:**
    - the pair reattachment is conditional on the actual pair after the first
      UPDATE;
    - an altitude change and a country correction in one call;
    - the predicate equivalence exceptions (a banned no-op, and precedence
      versus direct DML);
    - the latest brake definition.
14. **Deletion activation also needs:** recovery work created with the claim,
    automatic pickup of abandoned claims, and a lease generation checked at
    finish.

### 14.3 Assessment

Four challenge rounds have removed every structural defect in the server core.
What remains is one missing concept that recurs in findings 1, 2, 5 and 6 and
in B2's open points: **per-unit edit intent**. The local side has to record,
at the writer, which unit the user changed and the context the change depends
on:
- the identity an assessment describes;
- the point a country or provenance describes;
- the audience a narrowing targets.

A per-row generation cannot carry that. With per-unit intent:
- the dependency checks become local comparisons;
- the narrowing and provenance evidence becomes explicit;
- B2's "intent units" and D3's attempt record share one representation.

**Proposed next step.** Revision 5 is built around per-unit edit intents, as a
B2 and C1 design stage rather than another paper round. The rules are written
as an executable specification, failing tests on the B4 harness (PR #116), and
Codex challenges the tests and the specification together. The D1 items above
are independent server details, and are fixed in the same revision.

## 15. Revision 4.1: the D1 items of §14.2

| §14.2 item | Resolution |
|---|---|
| 7. The budget debit | The budget is checked at step 7 under its row lock and charged only with a receipt insert (steps 10, 11.3, `refused`). `conflict`, `rate_limited` and errors charge nothing (§3.1, §3.2, §6). |
| 8. Fallback clearing a held concept; one release decision; learning of a release | For a concept **absent from the active release**, equal selected ids are tried first and give `enrichment_refused`, whatever else differs (§4.2 case 1). A concept present in the release is applied as usual, metadata changes included. One read of the active release per call (step 9). `get_active_taxonomy_release()` lets clients see a new release without writing (§4.2). |
| 9. A replayed refusal followed by a reduced save | The reduced save keeps the refused request's expected version, or reclassifies every surviving unit before using a newer one (§4.3). |
| 10. Recovery | `settle_save_attempt` ends an attempt for good: it returns an existing receipt, or records `abandoned` so a late delivery writes nothing (§3.6). Rules for an unknown outcome, unknown age, a missing image and a deleted observation (§3.6). The D3 scheduler owns retries and 429 waits, and moves from delivery to recovery by a stated rule (§3.4). |
| 11. Creation adoption | Compared with the frozen create marker, on the identity and assessment units together; automatic phase 2 only at version 1; phase 1 carries neither unit when a phase 2 will run (§10). |
| 12. Budget in erasure; a byte bound | Both private tables cascade from the profile, which the erasure plan deletes; receipts also cascade from their observation (§3.5). Images are bounded per receipt (64 KiB) and per owner (8 MiB per 30-day window, so at most 16 MiB servable); images older than 30 days are never served and are cleared in bounded batches (§6). |
| 13a. Pair reattachment on the actual pair | The second UPDATE runs only when the pair after the first UPDATE differs from the requested pair (step 11.2). |
| 13b. Altitude change with a country correction | `set_point` may carry `country_code` without a horizontal move; the region is kept unless the country changes (§5.1). |
| 13c. Predicate equivalence exceptions | Listed in §3.5: nested writes (the fence only for key-neutral UPDATEs) and tombstones, the banned or profile-less no-op, and checks that are not writer checks. Precedence follows the direct-DML trigger order (step 5). The predicate no longer takes the `7301` key (§3.5, §3.7). |
| 13d. The latest brake definition | `20261126120000` §11: identity `2` or `3` passes (§3.5). |
| 14. Deletion activation | Added to the deletion design's obligations (§9.3). Not part of D1. |

Other changes in this revision, needed to implement D1:
- the `p_identity` shape (§4.1) and the `p_location` `op` key (§5);
- `species_guess` is derived only when the identity unit changes (§1.4);
- the replacement that requires the assessment is decided on the request,
  not on the release outcome (§4.4);
- the READ COMMITTED check on entry (§3);
- `rate_limited` carries `retry_after_seconds` and a `reason` (§3.2);
- one order for the terminal answers of step 9 (§3.1);
- the lock order and its two inversions (§3.7).

### 15.1 First challenge of revision 4.1 (2026-12-14)

| Finding | Severity | Disposition |
|---|---|---|
| 1. A missing budget row cannot be locked | high | Fixed: the row is created empty, then locked (step 7). |
| 2. Recovery can discard a save still in flight | high | Fixed: `settle_save_attempt` records `abandoned` under the mutation lock (§3.6). |
| 3. Adoption can overwrite a web edit that restored the INSERT values | high | Fixed: automatic phase 2 only at version 1; units judged together (§10). |
| 4. A refused creation already published the assessment | high | Fixed: phase 1 carries neither unit when a phase 2 runs (§10). |
| 5. Identity refusal and `point_moved` disagree about the receipt | high | Fixed: one order in step 9. |
| 6. Two lock-order inversions | medium | Partly fixed: the predicate no longer takes `7301`. The same-row inversion with the old identification writers remains, aborts atomically with `40P01`, and ends with D2 and D5 (§3.7). |
| 7. Retry versus never-send conflict; superseded narrowing | medium | Fixed: delivery-to-recovery rule and an intent check before every resend (§3.4). |
| 8. An unchanged version cannot recover a refusal | medium | Fixed: settle returns the existing receipt (§3.6). |
| 9. No branch for a deleted observation | medium | Fixed: `not_owner` from settle enters missing-remote review (§3.6). |
| 10. The 30-day lifetime is not enforced | medium | Fixed: expired receipts are never served, and inserts purge (§6). Scheduling a full purge is an owner decision. |
| 11. The release reader's grants | medium | Fixed: definer, empty search path, revoke then grant (§4.2). |
| 12. §15 omitted the release-miss condition | low | Fixed in §15. |
| 13. Two hints for a malformed identity | low | Fixed: step 2 names `invalid_identity`. |
| 14. The fence's nested-write exception overstated | low | Fixed: key-neutral nested UPDATEs only (§3.5). |

### 15.2 Second challenge of revision 4.1 (2026-12-14)

The second round confirmed round-1 findings 1, 3, 4, 5, 9 and 11 to 14
closed, and found:

| Finding | Severity | Disposition |
|---|---|---|
| 1. Settle could call a committed save abandoned once its receipt expired | high | Fixed: receipts live as long as the observation (owner decision c); only the image expires (§6). |
| 2. An `abandoned` marker stopped a late delivery for only 30 days | high | Fixed by the same change: the marker lives as long as the observation. |
| 3. A receipt could be returned beside another observation's row | high | Fixed: a receipt for another observation always answers `mutation_id_reused` (step 6, §3.6). |
| 4. A receiptless, changeable refusal after an ambiguous delivery | high | Fixed: the scheduler settles the id before acting on such an answer (§3.4). |
| 5. Reference-use insert versus a taxon save | medium | Fixed: step 3 takes `FOR NO KEY UPDATE`; a two-session test (§3.7). |
| 6. A plain-name create could never be adopted | medium | Fixed: one-phase and two-phase branches, `species_guess` compared (§10). |
| 7. A matching phase-2 row does not tell the deciding release | medium | Fixed: the phase-2 mutation id is persisted and settled before an identity pair is recorded (§10). |
| 8. No transition for a settle 429 | medium | Fixed (§3.6 rule 1). |
| 9. Settle is a writer | medium | Fixed: never in a pull-only run (§3.6). |
| 10. Unbounded purge work | medium | Fixed: at most 200 images cleared per call, best-effort physical removal, strict 30-day serving (§6). |
| 11. Settle skipped input validation | low | Fixed: non-null check after step 1 (§3.6). |

### 15.4 The D1 migration challenges (sporely-web)

Seven Codex rounds on the migration and its tests found 16, 9, 6, 7, 5, 5 and
6 issues. Every high-severity finding was fixed; the seventh round found none.
Their dispositions are listed in the sporely-web D1 pull request. The rules
they added to this contract are in §3 (qualified types, round-trip floats),
§3.1 step 2 (absolute temporal forms), §3.5 (the definer context) and §6
(canonical fingerprint, exact durations).

### 15.3 Third challenge of revision 4.1 (2026-12-14)

The third round confirmed round-2 findings 1 to 3, 5, 6, 8, 9 and 11 closed,
and 4, 7 and 10 partly closed. Its findings:

| Finding | Severity | Disposition |
|---|---|---|
| 1. A visibility change can miss a concurrent first reference use | high | **Pre-existing, not D1.** A direct visibility PATCH takes the same `NO KEY UPDATE` and races the reference-use insert in the same way today (`20261001113007:355`, `:652`). The save behaves like a direct PATCH here. A follow-up in sporely-web, outside D1. |
| 2. A save 429 had two incompatible retry rules | high | Fixed: with an ambiguous earlier delivery, settle first; its result is authoritative; a fresh id afterwards (§3.4). |
| 3. A lost settle answer changed the adoption decision | high | Fixed: branch on `original.status`; both forms of `abandoned` are the same; recheck the row (§3.6, §10). |
| 4. The first comparison rejected a successful phase 2 | medium | Fixed: `species_guess` is exempt with the two units (§10). |
| 5. A cross-observation `mutation_id_reused` can stop holding | medium | Fixed: that answer never clears an attempt; it is decided unit by unit (§3.4). |
| 6. Image cleanup scanned past locked rows | medium | Fixed: candidates are capped before locking (§6). |
| 7. The receipt count is not bounded | low | Fixed in the text: a growth rate and size estimates; a cap per observation is an owner decision (§6). |
