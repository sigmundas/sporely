# D0: the `save_observation` server contract (revision 2, 2026-12-14)

Milestone D0 of `2026-12-14-sync-integrity-audit.md`. This fixes the server
contract that B2 (local edit generation and sync commit) and C1 (field
registry) build on, before either is implemented. D1 implements it in an
isolated local Supabase stack. Production migration, deployment and privilege
changes stay owner-gated.

When D1 lands, the parts that describe client-visible behaviour move into
`docs/supabase-sync-contract.md`, in both repositories in the same work item.

**Owner decisions this follows (2026-12-14):**
- atomic identification is part of `save_observation`, with no interim desktop
  protocol;
- version-checked deletion has its own design (§9 lists its obligations);
- no compatibility code for older desktop installations.

**Revision 2** answers the Codex challenge of revision 1 (§11). Revision 1 held
the gate: it had the wrong id type, a replay that answered before
authorization, a privacy retry that could overwrite a concurrent decision, and
a field-by-field acknowledgement that could put together a location neither
side chose.

## 1. Column sets

C1's registry is the single source. It exports these sets as explicit
physical-column lists, and a pgTAP test compares the migration's embedded
lists with that export.

Two rules keep the sets unambiguous:
- **Version membership and input permission are independent.** Input
  permission is a positive allow-list; it is never derived as "versioned minus
  something".
- **Every column has exactly one write owner:** scalar input, the identity
  operation, the location operation, server derivation, or server-only.

### 1.1 Versioned columns

A change to a versioned column invalidates a desktop baseline. The rule: every
column the desktop baselines, plus the server-owned lifecycle state.

- **Scalar-owned:**
  - `date`;
  - `uncertain`, `unspontaneous`, `determination_method`,
    `interesting_comment`;
  - `location`;
  - `location_public`, `location_precision`;
  - `is_draft`, `visibility`;
  - the five `ai_selected_*` columns;
  - `red_list_category`, `red_list_categories_json`;
  - `habitat`, `habitat_nin2_path`, `habitat_substrate_path`, the three
    `habitat_host_*` columns and the three habitat note columns;
  - `notes`, `open_comment`;
  - `publish_target`;
  - `artsdata_id`, `artportalen_id`, `inaturalist_id`, `mushroomobserver_id`;
  - `spore_statistics`;
  - `auto_threshold`, `source_type`, `citation`, `data_provider`, `author`;
  - `spore_data_visibility`.
- **Identity-owned:** `genus`, `species`, `common_name`,
  `selected_sporely_taxon_id`, `taxon_identity_state`,
  `taxon_identity_source_system`, `taxon_identity_namespace`,
  `taxon_identity_external_id`, `taxon_identity_raw_external_id`.
- **Location-owned:** `gps_latitude`, `gps_longitude`, `gps_altitude`,
  `gps_accuracy`, `location_source`, `location_status`, `country_code`,
  `region_id`.
- **Server-derived:** `species_guess`.
- **Server-only lifecycle:** `deletion_state`, `deletion_claim_id`,
  `deletion_claimed_at`. They are reserved here; the deletion design (§9)
  activates them.

C1 confirms the exact names (the habitat host and note columns) against the
schema. The membership above is fixed.

### 1.2 Scalar inputs (`p_changes` allow-list)

Exactly the scalar-owned columns of §1.1.

`spore_statistics` is a scalar input with a fixed writer rule:
- the desktop sends it only as the value recomputed from its own measurements;
- with no local measurements it never sends it, so the cloud value is kept, as
  the current executor does (`cloud_sync.py:6237`).

### 1.3 Not versioned (server-owned or never baselined)

`id`, `user_id`, `created_at`, `updated_at`, `media_version`, `image_key`,
`thumb_key`, `sync_key`, `desktop_id`, `resolved_sporely_taxon_id`,
`row_version`.

### 1.4 `species_guess`

- It is never an input.
- When `save_observation` writes the identity operation's name, it also sets
  `species_guess := "<genus> <species>"` (or NULL when either is empty), the
  rule of `resolve_observation_taxon_fields`.
- Otherwise it is left untouched, so a legacy guess-only row keeps its guess.
- On INSERT the creating client sends the derived value. The web sends none,
  which stays NULL as today.
- C3's audit may move derivation into a server trigger. That trigger would
  have to sort before the version trigger.

## 2. Version column and trigger

- `row_version bigint NOT NULL DEFAULT 1`.
- **The trigger** is `zzx_observations_row_version`, `BEFORE INSERT OR UPDATE
  FOR EACH ROW`, and `ENABLE ALWAYS`.
  - On INSERT it sets `row_version := 1`.
  - On UPDATE it sets `OLD.row_version + 1` if any versioned column (§1.1) of
    the final `NEW` is distinct from `OLD`, else `OLD.row_version`.
  - A supplied value is always overwritten.
- **Ordering.** The name sorts after every trigger that rewrites `NEW`:
  - `trg_observations_updated_at`;
  - `trg_observation_media_version_bump_own`;
  - `trg_location_provenance_invalidate`;
  - the taxon rate row guard.

  It also sorts before the two final guards the existing tests pin:
  `zzy_media_key_retirement_guard` (`media_key_retirement_test.sql:204`) and
  `zzz_sync_identity_guard_obs`, which must be last
  (`sync_key_identity_test.sql:131`). Neither guard rewrites versioned content.
- **pgTAP asserts:**
  - that ordering, for INSERT and UPDATE;
  - the `ENABLE ALWAYS` state;
  - a supplied version being overwritten;
  - a content change bumping the version;
  - a non-content update (`updated_at`, `media_version`) not bumping it.
- **Repair rule** for a migration that disables the trigger: bump the touched
  rows (`row_version = row_version + 1`) while the trigger is still disabled,
  then re-enable it. Once re-enabled, the trigger would overwrite a
  version-only repair with `OLD.row_version`.

## 3. `save_observation`

```
save_observation(
  p_observation_id        bigint,
  p_expected_row_version  bigint,
  p_mutation_id           uuid,
  p_changes               jsonb,                -- §1.2 keys only; {} allowed
  p_identity              jsonb DEFAULT NULL,   -- §4; NULL = no identity operation
  p_location              jsonb DEFAULT NULL    -- §5; NULL = no location operation
) RETURNS jsonb
```

- `SECURITY DEFINER`, `search_path = ''`, owned by `postgres`.
- **ACL.** `REVOKE ALL … FROM PUBLIC, anon, authenticated, service_role`, then
  `GRANT EXECUTE … TO authenticated`. The baseline's default privileges grant
  new public functions to all three roles (`baseline:2502`), so the revoke must
  be explicit. pgTAP checks the effective ACL.
- **The UPDATE** uses a fixed column-to-input mapping and bound values; it never
  interpolates a client-supplied name.

### 3.1 Order of operations

All of this runs in one transaction.

1. **Authenticate.** `auth.uid()` must not be NULL, otherwise `42501`.
2. **Type-check every input** before touching any row:
   - non-null `p_expected_row_version` and `p_mutation_id`;
   - `p_changes` keys within §1.2;
   - `p_identity` and `p_location` against their typed shapes (§4, §5), with
     unknown nested keys and invalid action combinations rejected;
   - omission is distinguished from explicit NULL;
   - a key owned by two inputs, such as `country_code` in both `p_changes` and
     `p_location`, is rejected.

   Any of these fails with `22023` and hint `invalid_input`.
3. **Lock.**
   `SELECT … FROM public.observations WHERE id = p_observation_id AND user_id =
   auth.uid() FOR UPDATE`. A missing row and another user's row get the same
   `42501` with no row or receipt, so existence is never disclosed.
4. **Writer checks**, explicitly, before anything can be recorded:
   - the banned or missing profile guard;
   - the account-deletion fence;
   - the old-client block;
   - the sync brake.

   The function calls the same private checks those triggers use, so they also
   cover outcomes that write no row (`no_change`, `refused`). Errors keep their
   SQLSTATE and hint (§3.4).
5. **Lifecycle.** If `deletion_state` is set, return `{status: 'deleting'}`.
   This comes after authorization and before the version check (§9).
6. **Replay** (§6). Look up the receipt by `(auth.uid(), p_mutation_id)`.
   - If it exists, compare its server-computed fingerprint with this request's.
     A match returns the replay envelope. A mismatch fails with `22023`, hint
     `mutation_id_reused`.
   - The lock in step 3 serialises same-observation deliveries, so this check
     happens after any earlier delivery has committed.
7. **Version check.** A different `row_version` returns
   `{status: 'conflict', row}`. Nothing is written and nothing is recorded.
8. **Resolve** the identity operation (§4) and the location operation (§5)
   into final column values. A release refusal returns `refused` (step 10).
9. **Change set.** Compare the final values with the locked row, column by
   column.
   - If nothing differs, record the receipt and return `no_change`. No UPDATE
     runs, which keeps the no-op-write rule.
10. **One UPDATE** naming only the changed columns (a notes-only save never
    names a taxon column), `RETURNING *`.
    - **Zero rows**, with `current_setting('response.status', true) = '429'` set
      by the taxon rate guard, returns `rate_limited`. The HTTP status stays 429
      with `Retry-After`, and nothing is recorded.
    - **Zero rows for any other reason** raises `P0001`, hint
      `save_suppressed`. It is never reported as success.
    - **Otherwise** record the receipt and return `updated`.
11. **Guard errors** raised by the UPDATE propagate with SQLSTATE and hint. The
    transaction rolls back and nothing is recorded.

### 3.2 Answers

| `status` | When | Written | Receipt | HTTP |
|---|---|---|---|---|
| `updated` | applied | yes | yes | 200 |
| `no_change` | already present | no | yes | 200 |
| `refused` | identity concept not in the active release (§4) | no | yes | 200 |
| `conflict` | `row_version` differs; `row` is current | no | no | 200 |
| `deleting` | the row is claimed for deletion | no | no | 200 |
| `rate_limited` | the taxon rate guard suppressed the update | no | no | 429 with `Retry-After` |
| replay | step 6 found a receipt; see §6 | no | — | 200 |

- `updated`, `no_change` and `conflict` carry `row`: the complete current row,
  `RETURNING *` or the locked row, including `row_version`.
- For `updated` and `no_change`, `row` is the **authoritative
  acknowledgement**.

### 3.3 Retry behaviour

- `rate_limited`: the client waits for `Retry-After`. It retries with the same
  mutation id, which is safe because nothing was recorded. It stops after the
  existing bounded retry count, leaving the work pending.
- A transport failure (no answer) is retried with the same id (§6).
- Every other answer is final for that id.

### 3.4 Errors (SQLSTATE plus hint)

`P0001` and `23514` each have several meanings, so the contract always carries
a hint as well.

| SQLSTATE | Hint | Meaning |
|---|---|---|
| `42501` | `not_owner` | not authenticated, or not the owner's row |
| `22023` | `invalid_input`, `mutation_id_reused`, `invalid_identity` | rejected input |
| `23514` | `privacy_quota`, `invalid_location`, `invalid_identity_tuple` | a CHECK or quota |
| `P0001` | `client_blocked`, `sync_brake`, `writer_banned`, `account_deleting`, `save_suppressed` | guard refusals |

D1 aligns each hint with the guard that raises it, keeping each guard's
existing hint where it has one.

## 4. Identity operation (`p_identity`)

A typed object, one of three actions. Omitting `p_identity` means no identity
operation. That is also the web's AI path for an unusable candidate: it skips
the identity operation and records suggestion history only in the
`ai_selected_*` scalars (`find_detail.js:1535`).

| `action` | Shape | Effect |
|---|---|---|
| `set_sporely` | `{name: {genus, species, common_name}, sporely_taxon_id, provider?: {source_system, namespace, external_id, raw_external_id}}` | name and a proven Sporely concept. The concept must be in the active release (the RPC checks membership; the definer passes the selected-taxon guard); proof remains a client rule. |
| `set_external_unresolved` | `{name, provider: {source_system, namespace, external_id, raw_external_id}}`, all four required | an accepted external identification with no Sporely concept; the complete tuple is preserved, with the CHECKs of `20260922120000:43` |
| `clear` | `{name}` | an explicit removal of the identity; writes the given name |

**Release refusal.** Under `set_sporely`, a concept absent from the active
release returns `{status: 'refused', reason: 'not_in_release'}` and writes
nothing. A malformed tuple, or an unresolved identity carrying a concept, is
`22023` / `invalid_identity`. So the two existing `22023` cases are kept apart.

**After a refusal**, the client keeps the local identity and #112's refusal
record pending. It sends the other work in a new save with a new mutation id,
no `p_identity`, and **without the Red List columns that belong to the refused
taxon**. That keeps the cloud from holding the new taxon's category beside its
old identification (the existing rule at `cloud_sync.py:4016`).

## 5. Location operation (`p_location`)

A complete typed object:
`{latitude, longitude, altitude, accuracy, source, status, country_code?}`.
- All of `latitude` through `status` are required keys; their values may be
  NULL.
- `source` and `status` are both set or both NULL.
- **Attributed** (a non-NULL pair): the pair CHECKs of
  `set_observation_location` apply. The desktop sends NULL altitude and
  accuracy.
- **Unknown origin** (NULL pair): the final pair is NULL.
- **Horizontal move:** latitude or longitude changes. Only a horizontal move
  touches geography:
  - `region_id := NULL`;
  - `country_code :=` the supplied `country_code` if the key is present,
    otherwise NULL.
- An altitude-only, accuracy-only or pair-only change leaves geography alone.
- **Keeping the pair against the invalidation trigger.** The trigger nulls the
  pair when any bundle member changes, even an identically resent pair
  (`20261012105630:44`). The save keeps the supplied, validated pair through a
  **privileged write context**. The invalidation trigger keeps a supplied pair
  only when both of these hold:
  - `current_user` is the function owner (`postgres`), which an
    `authenticated` client can never be;
  - the transaction-local `sporely.location_write` equals the per-call nonce
    the RPC set.

  The RPC sets the setting just before its UPDATE and resets it right after,
  including on error, so it never outlives the call. A client that sets the
  setting in its own transaction still fails the `current_user` check.
- **D1 pgTAP:** an attributed move, a move of unknown origin, a pair-only
  change, an altitude-only change (geography kept), a supplied replacement
  country, the setting set by a client (ignored), and the setting not leaking
  after the call.
- The acknowledged `row` includes the derived geography effects.

## 6. Mutation ids, receipts and replay

**Receipts.**
`private.observation_save_receipts(user_id uuid, mutation_id uuid,
observation_id bigint, fingerprint bytea, original_status text,
original_reason text, acknowledged_row_version bigint, acknowledged_image
jsonb, created_at timestamptz, PRIMARY KEY (user_id, mutation_id))`.
- It lives in the `private` schema, with no grants to any API role; only the
  definer function touches it.
- An index on `created_at` serves the purge.
- Receipts are deleted with the account, in the existing account-erasure path.
- **`acknowledged_image`** is the versioned-column image of the row as
  acknowledged by that save (§1.1 columns only).
- **`fingerprint`** is SHA-256 over a canonical encoding of: operation name,
  `p_observation_id`, `p_expected_row_version`, the typed `p_changes`,
  `p_identity` and `p_location`, keeping omission distinct from NULL. It is
  computed by the server.

**Replay envelope.**
`{status: 'replay', original: {status, reason, acknowledged_row_version,
acknowledged_image}, row: <current row, authorized by step 3>}`.
- §7 applies only when `original.status` is `updated` or `no_change`.
- A replayed `refused` keeps the identity pending, exactly as the original
  refusal did.

**Client rules.**
- **One id identifies exactly one request.** Retransmitting the same request
  uses the same id. Any change of expected version or payload, after
  reclassification for example, uses a new id.
- **An unrecorded outcome reserves nothing.** `conflict`, `rate_limited`,
  `deleting` and a rolled-back guard error leave no receipt. So the server
  cannot detect an earlier, different payload that was never recorded, and the
  client must not reuse ids.
- **Expiry.** The purge window is 30 days. The client persists an attempt
  deadline of 25 days after it created the attempt, and never sends an attempt
  past its deadline. An expired or uncertain-age attempt is resolved
  **read-only**: the client reads the row and compares it with the attempt,
  unit by unit (§7.1). Exact canonical agreement settles the current values;
  any disagreement goes to review before a new mutation is sent. An old
  attempt is never re-sent, so a refusal that has meanwhile become valid
  cannot turn into a late write. Agreement shows convergence, not authorship,
  and the rule only relies on convergence.

**Why server receipts rather than a client-only attempt.** The client persists
the attempt in either design, because it must retry. The receipt turns a lost
answer into an exact outcome:
- a web revert after the lost answer becomes an ordinary cloud-only change,
  not a review prompt;
- the web queue, on mobile networks, can use the same mechanism.

The cost is one private table, about 30 lines of SQL, a purge job and its
tests.

## 7. Acknowledgement rules (desktop, B2 and D3)

### 7.1 Reconciliation units

A **unit** is one scalar field, the location bundle (§1.1 location-owned
columns, altitude, accuracy and the pair included), or the identity bundle
(the name with the complete tuple). The identity bundle is compared on the
full tuple, not on the concept id that `identity.py:85` uses today.

Acknowledgements and withholding apply to whole units only. A field-by-field
rule could install a cloud longitude and pair beside a newer local latitude, a
point neither side chose.

### 7.2 The attempt record

B2 persists the attempt before sending. It holds:
- the mutation id and the attempt deadline;
- the expected version;
- the canonical payload;
- the local generation `s`;
- the link generation;
- for **every unit**: the captured local value, the base, the remote value
  read, the decision (`send`, `apply_remote`, `shared_same`, `unchanged`,
  `conflict`) and the canonical comparison rule.

Comparing canonically matters: desktop JSON text against cloud JSONB, and `Z`
against `+00:00` timestamps (`values.py:214`).

Each attempt is consumed exactly once. A later acknowledgement can never
regress the baseline's acknowledged version or `synced_edit_seq`: both only
move forward.

### 7.3 Applying an acknowledgement

This applies to `updated`, `no_change`, or a replay of either. `A` is the
acknowledged image (`row` for a live answer, `original.acknowledged_image` for
a replay). `L` is the live local unit, read inside the acknowledging
transaction. For each unit:

| Decision at classification | Baseline becomes | Local row |
|---|---|---|
| `send` (the desktop wrote it) | the unit in `A`: agreed, since it came from this desktop | takes `A`'s canonical form only if `L` still equals the captured local value; otherwise `L` (a newer edit) stays and reads as a local change against `A` |
| `apply_remote` (cloud-only) | the unit in `A`, if applied | applied only if `L` equals the captured local value (whole unit); otherwise not applied, and the baseline keeps its previous unit, a real two-sided change the next sync shows |
| `shared_same` (both sides already agreed on `B`) | the unit in `A` (`B`) | unchanged; a newer local `C` reads as a local change against `B`, never a conflict over the agreed `B` |
| `unchanged` | the unit in `A` | unchanged |

Then, in the same transaction:
- **`synced_edit_seq := s`** only if every unit at generation `s` was settled.
  Otherwise it stays below `edit_seq`, so the row stays pending.
- **A retained unit**, one that kept its previous baseline, marks the row
  reconcile-pending. A pending row is selected for the next sync even when its
  last-seen server version matches.
- **All of it is conditional** on the `cloud_id` and the link generation the
  save used. If either changed (unlink or account reset), only the attempt is
  discarded.

This replaces the parent plan's earlier "the whole transaction rolls back"
rule for B2: an authoritative acknowledgement is never discarded because of a
later local edit.

**Worked example.** At generation `s` the desktop sends notes `B`. The server
answers `updated`. The user meanwhile edits notes to `C`. Result: cloud `B`,
baseline notes `B`, local `C`, `synced_edit_seq = s < edit_seq`. The row is
pending and no conflict is reported. B4 gets this exact interleaving test,
plus versions for the location bundle and the identity bundle.

### 7.4 Before D3: evidence only

Until D3 sends `save_observation`, today's push gives no whole-save
acknowledgement: the PATCH uses `return=minimal`, the identity is a separate
call, and `push_observation` returns only the id (`cloud_sync.py:7854`,
`:8220`).

So B2 settles only what it has evidence for:
- B2 switches the observation PATCH to `return=representation`. The returned
  row then acknowledges the units that PATCH wrote.
- A successful identity RPC acknowledges the identity unit as sent.
- A unit with no evidence stays pending. That includes a server-canonicalised
  value it did not see, and a step that did not complete.

The full returned-row rule waits for D3. B2 never baselines from a re-read
(D2).

## 8. Visibility narrowing during review

While an observation waits for review, a strictly narrower `visibility` is
sent alone, as `save_observation(p_changes => {visibility},
p_expected_row_version => observed.row_version)`.

- **`updated`**: only the visibility unit is acknowledged. The review and
  every other pending unit stay as they were.
- **`conflict`**: compare the cloud visibility with the **originally
  observed** visibility.
  - **It still equals the observed value**, and the local narrowing is still
    current: retry once, with the new version and a new mutation id. That
    covers a concurrent edit to another field.
  - **It changed**: never retry. The cloud decision stands, even when it is
    wider than the local choice; for example, the desktop wants `private` and
    the web chose `friends`. The review keeps the observed cloud audience on
    record, so a restart does not retry it again automatically.
- **A second `conflict`, or a quota refusal** (`23514` / `privacy_quota`):
  report it with the actual cloud audience, as `privacy_narrowing_failed`
  does today.

**Regression coverage:**
- the three existing Case F tests;
- `test_cloud_sync_privacy_narrowing_under_review.py`: the concurrent
  other-field edit, the never-overwrite bound (`friends` survives), and P1.

## 9. Deletion: obligations for its own design

D0 reserves the lifecycle columns (§1.1) and the `deleting` answer (§3.1 step
5). The deletion design is a separate, owner-gated document with its own Codex
challenge. It must meet these obligations, from the challenge of revision 1:

1. **Children.** The content-scoped parent version does not cover children.
   Deletion needs a reviewed child manifest or an aggregate child revision, and
   it must fence the parent and child writes together: adds, updates,
   reparenting, restores, covers and in-flight uploads. It must keep the
   existing lock order used by media retirement (`20261126120000:810`).
2. **Server-controlled lifecycle.** The lifecycle columns are server-only on
   INSERT and UPDATE. The design specifies the write restrictions and read
   projections once a claim is active, including community and media
   predicates, and the deletion path for a banned owner, who may delete today
   (`20261125233000:65`).
3. **Durable recovery.** A claim can be abandoned. A server worker owns
   resuming it. A row whose bytes may already be gone never becomes editable
   again just because time has passed.
4. **Durable proof.** A server-owned manifest of every object, bound to owner,
   observation and claim, reusing the key-family and reference checks and the
   variant and bucket handling. Cleanup completion is recorded before finish. A
   minimal owner-scoped completion receipt survives the row, so a repeated
   finish after a lost answer succeeds.
5. **The desktop's order.** The desktop deletes local data before any cloud
   step today (`ui/observations_tab.py:13002`). Its tombstone records only the
   owner and the id, and the retry loop voids an intent when a link reappears
   (`observation_delete.py:124`).
   - The reviewed version, the child evidence and the claim mutation id must be
     persisted while the local originals still exist.
   - There is a recoverable pending-delete state.
   - A cancellable pre-claim intent is kept apart from a committed claim, which
     must be finished.
   - Offline deletes and old tombstones without a reviewed version are handled.

## 10. Creation and adoption

Creation has two durable phases, recorded separately.

1. **Create and link.** A direct INSERT with `sync_key` and
   `Prefer: return=representation` (`id`, `row_version` and the versioned
   columns). After a lost answer, `sync_key` adoption finds the row and runs
   the existing full comparison (`sync-queue.js:1096`), because the row may
   already hold an identity or a later edit.
2. **Identity.** A proven identity follows as `save_observation(p_identity,
   p_expected_row_version => <the version of the representation actually
   classified>)` with its own mutation id. It is skipped when the adopted row
   already holds that identity. If the row has changed, it is reclassified
   first.

## 11. What B2 and C1 may rely on

- **B2:**
  - the attempt record of §7.2, with its deadline, unit evidence and link
    generation;
  - the answer vocabulary of §3.2;
  - the replay envelope of §6;
  - the unit rules of §7.3 and the evidence-only rule of §7.4;
  - review and reconcile-pending as states of their own;
  - consuming each attempt once, with monotonic acknowledgement.
- **C1:**
  - the physical sets and write owners of §1;
  - the unit boundaries of §7.1;
  - the derived effects of §1.4 and §5;
  - `spore_statistics` as a scalar input with its writer rule.

## 12. Reviews

**Revision 1.** The Codex challenge (`gpt-6.2-astra`) held the gate. Every
factual claim was checked against sporely-web before revising:
- `observations.id` is a `bigint` (baseline schema `:1051`);
- both ordering tests pin `zzy_…` and `zzz_…` last;
- the rate guard answers 429 through `response.status`;
- default privileges grant functions to `anon`, `authenticated` and
  `service_role`.

All 21 findings are addressed above:
- the identifier type;
- authorization before replay;
- writer checks for receipts, and the ACLs;
- trigger placement;
- 429 and hints;
- request fingerprints;
- the replay envelope;
- expiry;
- whole-unit acknowledgement and `shared_same`;
- B2's evidence;
- the narrowing retry;
- the identity actions and Red List withholding;
- explicit sets with write owners, and `spore_statistics`;
- the horizontal-move geography;
- the creation phases;
- deletion's obligations.

**Revision 2** goes to a second Codex challenge. The gate opens only when that
challenge finds no blocker.

## 13. Status after the second challenge: gate held

**Revision 2 holds the gate.** The second Codex challenge (`gpt-6.2-astra`)
confirmed these parts as sound at design level:
- the owner-first authorization, including denial after a delete or an owner
  change;
- the `zzx` trigger placement: no existing trigger after it rewrites versioned
  content;
- the forced INSERT version;
- the changed-column UPDATE, which spares the taxon rate budget;
- the explicit function ACL;
- the separate original and current replay images;
- the unit and `shared_same` rules for the ordinary example.

### 13.1 Open findings, to resolve in revision 3

1. **Pre-D3 evidence.**
   - A legacy identity RPC cannot acknowledge the whole identity unit: the name
     PATCH and the `p_write_name = false` call can both succeed while the
     desired name and tuple never coexist on the server.
   - The same applies to location sent in several calls.
2. **Acknowledgement ordering.** A delayed replay can install an older value
   (v8) into a baseline already at v9. This needs one outstanding attempt per
   observation, or consumption conditioned on the predecessor baseline.
3. **Country-only correction.** The desktop sends `country_code` alone after a
   reverse lookup today (`cloud_sync.py:2358`). `p_location` needs a
   geography-only operation that keeps coordinates, pair, altitude, accuracy
   and region.
4. **Canonicalisation.**
   - Each unit needs three separate definitions: a wire image, a locally
     writable projection that detects an intervening edit, and a merge
     comparator. The GPS comparator's `1e-6` tolerance must not be used to
     detect an edit.
   - A pair-only operation reuses the locked server coordinates.
5. **Identity refusal with provider evidence.** #112 preserves an available
   provider tuple as `external_unresolved` after a release refusal and then
   settles (`identity_push.py:214`,
   `test_cloud_identity_cloud_release_refusal.py:152`). Revision 2 dropped
   that fallback.
6. **Identity representation.**
   - The exact columns and nullability per action, including
     `raw_external_id = NULL` from the web, and what an omitted provider does.
   - The raw server tuple is kept apart from local proof fallbacks.
   - Creation phase 2 also covers accepted unresolved selections.
7. **Taxon-dependent fields.**
   - An identity replacement needs an explicit Red List disposition.
   - A rejected AI candidate may update suggestion history only; the web
     currently writes the candidate's Red List columns
     (`find_detail.js:1382`, `:1568`).
   - The five `ai_selected_*` columns form one group.
8. **Derived fields and full coverage.**
   - `species_guess` is an explicit output of the identity unit.
   - The split-measurement exception for `spore_statistics`
     (`cloud_sync.py:6213`).
   - An explicit disposition for `captured_at`, `private_comment`,
     `ai_state_json` and `synced_at`.
   - A `conflict`/`withheld` row in the §7.3 table.
9. **The actual wire errors.**
   - A ban is `42501 sporely_account_suspended`.
   - The client block and the sync brake are `P0001 sporely_upgrade_required`.
   - The erasure fence is `P0001 sporely_account_deleting`.
   - The quota is `23514` without a hint.

   The guard checks are trigger functions. They need callable predicates for
   the RPC to reuse.
10. **The location context.** The trigger has no trusted source for the
    nonce. It needs a function-scoped context that is restored on every exit.
    Omitted and NULL top-level operations are equivalent, while nested key
    presence is kept.
11. **Receipt concurrency.** One mutation id used for two different owned
    observations at once ends in `23505` instead of `mutation_id_reused`. The
    `(user_id, mutation_id)` key must be serialised.
12. **Receipt storage.**
    - Bound new receipts per owner.
    - Store only what each outcome needs.
    - Delete receipts with the observation and the account.
    - Test the effective privileges, including `service_role`.
13. **Expiry and aborts.**
    - A restored queue or a clock rollback must not re-send: uncertain-age
      attempts are read-only.
    - A bounded same-request retry for `40P01`/`40001` (parent-then-image
      against image-then-parent lock order).
14. **Visibility intent.**
    - Persist the narrowing intent before sending, and send only on real local
      intent, not a rank comparison.
    - Equality with the observed value cannot exclude an A→B→A change in
      between.
15. **Lost create, then deletion.** The `sync_key` index cannot stop a retried
    INSERT from resurrecting a row the web deleted in between. This needs
    explicit recreation, or owner-scoped create/delete evidence.
16. **Lifecycle activation.** Installing the deletion columns in D1, under
    today's table grants, would let an owner mark a row `deleting`. They are
    installed with the deletion design, atomically with their enforcement.
17. **Parent-plan drift.** The plan now defers to this contract (done).

### 13.2 Proposed simplifications (owner decision before revision 3)

Each round so far has added machinery. These cuts keep the guarantees and
shrink both the contract and B2:

- **(a) No acknowledgement retention before D3.** B2 delivers the edit
  generation, the one transactional commit and the review state. When a local
  edit lands during a pre-D3 push, the row simply stays pending and the next
  sync reclassifies it. That rare window can show a spurious conflict until D3,
  but never loses data. This removes §7.4 and finding 1: an interim mechanism
  D3 would replace.
- **(b) One outstanding save per observation.** The desktop and the web queue
  send at most one unresolved save per observation. This removes finding 2 and
  most of finding 11's ordering cases.
- **(c) Minimal receipts.** Each receipt keeps the fingerprint, the original
  status and reason, and the acknowledged version, plus the acknowledged image
  only for `updated`. Receipts are cascade-deleted with the observation. This
  answers finding 12.
- **(d) No automatic narrowing retry.** A version conflict on a narrowing
  stops and asks. A persisted intent is still required. This answers finding
  14 with the simplest rule.
- **(e) No deletion columns in D1.** This answers finding 16.

With (a) to (e), revision 3 would resolve findings 3 to 10, 13 and 15, then go
to a third challenge.
