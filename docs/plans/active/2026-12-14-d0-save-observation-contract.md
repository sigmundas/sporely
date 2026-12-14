# D0: the `save_observation` server contract (revision 3, 2026-12-14)

Milestone D0 of `2026-12-14-sync-integrity-audit.md`. This fixes the server
contract that B2 (local edit generation and sync commit) and C1 (field
registry) build on, before either is implemented. D1 implements it in an
isolated local Supabase stack. Production migration, deployment and privilege
changes stay owner-gated.

When D1 lands, the parts that describe client-visible behaviour move into
`docs/supabase-sync-contract.md`, in both repositories in the same work item.

## 0. Decisions this revision follows

**Owner, 2026-12-14:**
- Atomic identification is part of `save_observation`, with no interim
  desktop protocol.
- Version-checked deletion has its own design (§9).
- No compatibility code for older desktop installations.
- The five simplifications proposed after the second challenge are accepted:
  - **(a) No acknowledgement retention before D3.** B2 delivers the edit
    generation, one transactional commit and the review state. A row edited
    during a pre-D3 push stays pending and is reclassified next sync. Until D3
    that can show a spurious conflict, but it never loses data.
  - **(b) One outstanding save per observation.** Each client sends at most
    one unresolved save per observation.
  - **(c) Minimal receipts.** A receipt keeps the fingerprint, the original
    status and reason, and the acknowledged version, plus the acknowledged
    image only for `updated`. Receipts are deleted with the observation.
  - **(d) No automatic narrowing retry.** A version conflict on a visibility
    narrowing stops and asks. The narrowing intent is persisted before
    sending.
  - **(e) No deletion lifecycle columns in D1.**

**Also simpler than revision 2:** the location pair is kept by doing two
UPDATEs inside the one call, as `set_observation_location` already does (§5).
The privileged write context is gone. Two version bumps inside one transaction
are harmless, because other clients only ever see the committed final version
and compare versions for equality.

## 1. Column sets

C1's registry is the single source. It exports these lists as explicit
physical columns, and a pgTAP test compares the migration's embedded lists
with that export.

- **Version membership and input permission are independent.** Inputs are a
  positive allow-list, never derived as "versioned minus something".
- **Every column has exactly one write owner.**

### 1.1 Versioned columns, by write owner and unit

| Write owner | Columns | Unit (§7.1) |
|---|---|---|
| Scalar input | `date`, `uncertain`, `unspontaneous`, `determination_method`, `interesting_comment`, `location`, `location_public`, `location_precision`, `is_draft`, `visibility`, `habitat`, `habitat_nin2_path`, `habitat_substrate_path`, the three `habitat_host_*` columns, the three habitat note columns, `notes`, `open_comment`, `publish_target`, `artsdata_id`, `artportalen_id`, `inaturalist_id`, `mushroomobserver_id`, `auto_threshold`, `source_type`, `citation`, `data_provider`, `author`, `spore_data_visibility` | one unit per column |
| Scalar input, grouped | the five `ai_selected_*` columns | **AI selection** unit, always sent and compared whole |
| Scalar input, taxon-dependent | `red_list_category`, `red_list_categories_json` | **assessment** unit (§4.4) |
| Scalar input, derived by the client | `spore_statistics` | its own unit (§1.3) |
| Identity operation | `genus`, `species`, `common_name`, `selected_sporely_taxon_id`, `taxon_identity_state`, `taxon_identity_source_system`, `taxon_identity_namespace`, `taxon_identity_external_id`, `taxon_identity_raw_external_id` | **identity** unit |
| Server, derived from the identity operation | `species_guess` | part of the identity unit's acknowledgement (§1.4) |
| Location operation | `gps_latitude`, `gps_longitude`, `gps_altitude`, `gps_accuracy`, `location_source`, `location_status` | **location** unit |
| Location operation | `country_code`, `region_id` | **geography** unit |

C1 confirms the exact names of the habitat host and note columns against the
schema. The membership is fixed.

### 1.2 Not versioned, and not an input

- **Server-owned:** `id`, `user_id`, `created_at`, `updated_at`,
  `media_version`, `image_key`, `thumb_key`, `sync_key`, `desktop_id`,
  `resolved_sporely_taxon_id`, `row_version`.
- **Outside desktop sync:** `captured_at`, `private_comment`, `ai_state_json`
  and a cloud `synced_at` column, if present. Their existing writers are
  unchanged. C1 records each one's owner from the schema, and a coverage test
  fails if a physical column has no disposition.
- **The deletion lifecycle columns** do not exist in D1. The deletion design
  (§9) installs them, together with their enforcement, and versions the
  registry and receipt format at that point.

### 1.3 `spore_statistics`

The desktop sends it only as the value recomputed from its own measurements.
It never sends it in two cases:
- it holds no measurements;
- the measurement sets are deliberately split between the sides (the existing
  exception at `cloud_sync.py:6213`).

In both cases the cloud value is kept.

### 1.4 `species_guess`

- It is never an input.
- When the identity operation writes a name, the server sets
  `species_guess := "<genus> <species>"`, or NULL when either is empty.
- It is derived from the **accepted** name in the operation only. Suggestion
  text (`ai_selected_*`) is never promoted into the name or the guess.
- Without an identity operation it is untouched, so a legacy guess-only row
  keeps its guess.
- On INSERT, the creating client sends the derived value or none. C3 may move
  derivation into a server trigger, which would sort before the version
  trigger.

## 2. Version column and trigger

- `row_version bigint NOT NULL DEFAULT 1`.
- **The trigger** is `zzx_observations_row_version`, `BEFORE INSERT OR UPDATE
  FOR EACH ROW`, and `ENABLE ALWAYS`.
  - On INSERT it sets `row_version := 1`.
  - On UPDATE it sets `OLD.row_version + 1` if any §1.1 column of the final
    `NEW` is distinct from `OLD`, else `OLD.row_version`.
  - A supplied value is always overwritten.
- **Ordering.** For both INSERT and UPDATE, the trigger sorts after every
  trigger that rewrites `NEW`:
  - `trg_observations_updated_at`;
  - `trg_observation_media_version_bump_own`;
  - `trg_location_provenance_invalidate`;
  - the taxon rate row guard.

  It sorts before `zzy_media_key_retirement_guard` and
  `zzz_sync_identity_guard_obs`. Existing tests require those two to come last
  (`media_key_retirement_test.sql:204`, `sync_key_identity_test.sql:131`), and
  neither rewrites versioned content.
- **pgTAP asserts:**
  - the ordering, for each event;
  - the `ENABLE ALWAYS` state;
  - a supplied version being overwritten;
  - a content change bumping the version;
  - a non-content update not bumping it;
  - a replica-mode UPDATE still bumping it.
- **Repair rule** for a migration that disables the trigger: in the same
  migration transaction, bump the touched rows while it is disabled, then end
  with `ENABLE ALWAYS TRIGGER`.

## 3. `save_observation`

```
save_observation(
  p_observation_id        bigint,
  p_expected_row_version  bigint,
  p_mutation_id           uuid,
  p_changes               jsonb,                -- a JSON object, §1.1 scalar-input keys only; {} allowed
  p_identity              jsonb DEFAULT NULL,   -- §4; omitted and NULL both mean "no identity operation"
  p_location              jsonb DEFAULT NULL    -- §5; omitted and NULL both mean "no location operation"
) RETURNS jsonb
```

- `SECURITY DEFINER`, `search_path = ''`, owned by `postgres`.
- **ACL.** `REVOKE ALL … FROM PUBLIC, anon, authenticated, service_role`, then
  `GRANT EXECUTE … TO authenticated`. pgTAP checks the effective ACL.
  - Default privileges have changed over time: the baseline granted public
    functions broadly (`baseline:2502`), and the later lockdown revoked some
    of that (`20260803120000:438`). So the grants are stated explicitly
    rather than inherited.
- **The UPDATE** uses a fixed column-to-input mapping and bound values; it never
  interpolates a client-supplied name.

### 3.1 Order of operations

All of this runs in one transaction.

1. **Authenticate.** `auth.uid()` must not be NULL, otherwise `42501`,
   hint `not_owner`.
2. **Type-check every input**, before reading any row:
   - non-null `p_expected_row_version` and `p_mutation_id`;
   - `p_changes` is a JSON object (not NULL), with keys within the scalar
     inputs of §1.1 and values of their column types;
   - `p_identity` and `p_location` match their typed shapes (§4, §5);
   - unknown nested keys and invalid action combinations are rejected;
   - nested key presence is kept, so an omitted key differs from an explicit
     NULL;
   - a column owned by two inputs at once is rejected.

   Any of these fails with `22023`, hint `invalid_input`.
3. **Lock.**
   `SELECT … FROM public.observations WHERE id = p_observation_id AND user_id =
   auth.uid() FOR UPDATE`. A missing row and another user's row get the same
   `42501` / `not_owner`, with no row or receipt.
4. **Serialise the mutation id.**
   `pg_advisory_xact_lock(<namespace>, hashtextextended(auth.uid()::text || p_mutation_id::text, 0))`.
   Two concurrent requests with one id on different observations then
   serialise, and the loser gets `mutation_id_reused` (step 6), never `23505`.
   - The row lock is always taken before the advisory lock, and each request
     takes one of each, so no lock cycle is possible.
5. **Writer checks.** Each guard's predicate is extracted into a callable
   `private` function. The existing triggers become thin wrappers around them,
   and the RPC calls the predicates directly. So the checks also cover
   outcomes that write no row (`no_change`, `refused`). Precedence, first
   match wins:
   1. suspended or missing profile: `42501` / `sporely_account_suspended`;
   2. account being deleted: `P0001` / `sporely_account_deleting`;
   3. old client blocked, or the sync brake: `P0001` /
      `sporely_upgrade_required`. The client keeps its existing upgrade latch.
6. **Replay.** Look up the receipt by `(auth.uid(), p_mutation_id)`.
   - If it exists, compare the server-computed fingerprint (§6). A match
     returns the replay envelope. A mismatch fails with `22023`, hint
     `mutation_id_reused`, and rolls back.
7. **Version check.** A different `row_version` returns
   `{status: 'conflict', row}`. Nothing is written and nothing is recorded.
8. **Resolve** the identity (§4) and location (§5) operations into final
   column values.
9. **Change set.** Compare the final values with the locked row.
   - If nothing differs, record the receipt and return `no_change`. No UPDATE
     runs.
10. **Write.** The UPDATEs name only the changed columns, so a notes-only save
    never names a taxon column. Before each UPDATE, the RPC resets
    `response.status` to the empty string.
    - **Zero rows, with `response.status` now `'429'`:** the taxon rate guard
      suppressed this statement. Return `rate_limited`, with HTTP 429 and
      `Retry-After` as the guard set them. Nothing is recorded.
    - **Zero rows for any other reason:** `P0001`, hint
      `sporely_save_suppressed`. This is never reported as success.
    - **Otherwise:** record the receipt and return `updated` with the final
      row.
11. **Guard errors** raised by the UPDATEs propagate with their SQLSTATE and
    hint. The transaction rolls back and nothing is recorded.

### 3.2 Answers

| `status` | When | Written | Receipt | HTTP |
|---|---|---|---|---|
| `updated` | applied | yes | yes, with the image | 200 |
| `no_change` | the values were already present | no | yes | 200 |
| `refused` | identity concept not in the active release, and no fallback (§4.2) | no | yes | 200 |
| `conflict` | `row_version` differs; `row` is current | no | no | 200 |
| `rate_limited` | the taxon rate guard suppressed the update | no | no | 429 with `Retry-After` |
| `replay` | step 6 found a receipt (§6) | no | — | 200 |

- `updated`, `no_change` and `conflict` carry the complete current `row`,
  including `row_version`.
- For `updated`, `row` is the **authoritative acknowledgement**, including
  every derived effect: `species_guess`, geography and the provenance pair.

### 3.3 Errors, with the actual wire pairs

| SQLSTATE | Hint | Source |
|---|---|---|
| `42501` | `not_owner` | this RPC: not authenticated, or not the owner's row |
| `42501` | `sporely_account_suspended` | the banned-writer check (`20261125233000:87`) |
| `P0001` | `sporely_account_deleting` | the erasure fence (`20261126120000:543`) |
| `P0001` | `sporely_upgrade_required` | the client block and the sync brake (`20261014120000:67`, `20261015090000:134`) |
| `P0001` | `sporely_save_suppressed` | this RPC: zero rows without a 429 |
| `23514` | `sporely_privacy_quota` | the quota check. D1 adds this hint at the source (`20260626110000:128` raises it without one today). Other CHECK failures keep their constraint names. |
| `22023` | `invalid_input`, `mutation_id_reused`, `invalid_identity` | this RPC |
| `40P01`, `40001` | — | transaction abort. Nothing is recorded, and the client retries the same request with the same id, up to 3 times. |

### 3.4 Client retry rules

- `rate_limited`: wait for `Retry-After`, then retry the same request with the
  same id, within the existing bounded count. After that the work stays
  pending.
- A transport failure (no answer) is retried with the same id (§6).
- `40P01` and `40001` are retried as in §3.3.
- Every other answer is final for that id.

## 4. Identity operation (`p_identity`)

Omitting `p_identity` means no identity operation. A rejected or unusable AI
candidate is always handled this way: suggestion history goes only into the
AI selection unit.

### 4.1 Actions and the columns they write

Every action writes the whole identity unit. Columns the action does not set
become NULL.

| `action` | Name | `selected_sporely_taxon_id` | `taxon_identity_state` | Provider tuple (`source_system`, `namespace`, `external_id`, `raw_external_id`) |
|---|---|---|---|---|
| `set_sporely` | required `{genus, species, common_name}` | required; checked against the active release | the Sporely state | optional. If given, the first three are non-blank and `raw_external_id` may be NULL. If omitted, all four become NULL. |
| `set_external_unresolved` | required | NULL | `external_unresolved` | required. The first three are non-blank (the CHECK of `20260922120000:43`); `raw_external_id` may be NULL, as the web sends it. |
| `clear` | required | NULL | the state the existing clear writes | all NULL |

The server stores the raw tuple exactly as sent. Local proof and display
fallbacks, such as filling `raw` from the normalised id, stay client-side and
are never sent as cloud data.

### 4.2 Release refusal

Under `set_sporely`, when the concept is absent from the active release:

- **With a provider tuple** and `fallback: 'external_unresolved'` in the
  request, the RPC applies `set_external_unresolved` with that tuple and the
  name, in the same call. It answers `updated` with
  `identity_outcome: 'preserved_unresolved'`. This is #112's behaviour made
  atomic and versioned: the provider evidence reaches the cloud
  (`identity_push.py:214`, `test_cloud_identity_cloud_release_refusal.py:152`).
  The client asks for the fallback exactly where #112's policy does today,
  that is, when the identity has external evidence that is not Sporely's own.
- **Without a tuple** (a picker-only concept), the RPC answers `refused`,
  reason `not_in_release`, and writes nothing.
- **Malformed input,** such as an unresolved identity that carries a concept,
  fails with `22023` / `invalid_identity`. So the two existing `22023` cases
  stay apart.

### 4.3 After a refusal

- The client records the refusal (#112's record) with the local concept, the
  cloud identity at refusal, and the release identifier.
- The identity unit is not re-sent until one of those changes: the local
  identity, the cloud identity, or the active release.
- The rest of the work goes in a new save with a new mutation id and no
  `p_identity`, withholding the assessment unit (§4.4).
- A replayed refusal is reclassified against the current identity before any
  follow-up save.

### 4.4 Assessment dependency

The Red List columns describe a taxon.

- A save that **replaces** the identity must carry an explicit assessment
  disposition for the new taxon, a value or a clear. The RPC rejects
  `set_sporely` and `set_external_unresolved` that change the concept without
  an assessment key in `p_changes`.
- A save that **does not change the identity** may change the assessment only
  as a deliberate edit.
- **After a refusal,** the assessment that belongs to the refused taxon is
  withheld.
- **A rejected AI candidate** writes the AI selection unit only, never the
  assessment.

## 5. Location operations (`p_location`)

`p_location` is one of three typed operations.

| `op` | Shape | Effect |
|---|---|---|
| `move` | `{latitude, longitude, altitude, accuracy, source, status, country_code?}`. Every key is required except `country_code`; the values of `altitude`, `accuracy`, `source` and `status` may be NULL. | **Coordinates change.** The final row holds the given coordinates, altitude and accuracy. The desktop sends NULL altitude and accuracy for its own point. `region_id := NULL`, and `country_code :=` the supplied value if the key is present, otherwise NULL. |
| `set_pair` | `{source, status}` | **Provenance only,** on the locked row's own coordinates. The coordinates are never re-sent, so rounding cannot fake a move. Geography is kept. |
| `set_country` | `{country_code}`, non-NULL | **Country only:** a correction after a reverse lookup, with coordinates unchanged (`cloud_sync.py:2322`). Coordinates, pair, altitude, accuracy and `region_id` are kept. |

- **Pair rules.** `source` and `status` are both set or both NULL. A non-NULL
  pair must pass the CHECKs of `set_observation_location`.
- **Keeping the pair.** `move` runs two UPDATEs inside the call: the bundle
  (with geography), then the pair, as `set_observation_location` does today
  (`20261012105630:118`, `:128`). The invalidation trigger therefore stays
  `SECURITY INVOKER` and unchanged.
- **A move is detected exactly.** The RPC applies `move` only when latitude or
  longitude differs exactly from the locked row. The client sends `move` only
  when its own comparator found a real coordinate change (§7.1), and otherwise
  uses `set_pair` or `set_country`.
- **The acknowledged `row`** carries the final bundle and geography.
- **D1 pgTAP:**
  - an attributed `move`;
  - a `move` of unknown origin;
  - `set_pair` keeps coordinates and geography;
  - `set_country` keeps everything else;
  - an altitude-only `move` keeps the cloud geography only if latitude and
    longitude are unchanged, so it is not a horizontal move;
  - two UPDATEs give one committed version visible to others.

## 6. Mutation ids and receipts

**Receipts.** The table is
`private.observation_save_receipts(user_id uuid, mutation_id uuid,
observation_id bigint REFERENCES public.observations(id) ON DELETE CASCADE,
fingerprint bytea, original_status text, original_reason text,
acknowledged_row_version bigint, acknowledged_image jsonb NULL, created_at
timestamptz, PRIMARY KEY (user_id, mutation_id))`.

- **Contents.** `acknowledged_image` (the §1.1 columns as acknowledged) is
  stored for `updated` only. `no_change` and `refused` store no content.
- **Erasure.** Receipts go with the observation (the `ON DELETE CASCADE`) and
  with the account (the delete-account plan deletes them by `user_id`).
- **Privileges.** No grants to any API role, `service_role` included; only the
  definer function touches the table. pgTAP checks the effective privileges.
- **Budget.** At most 600 new receipts per owner per hour (a counting index on
  `(user_id, created_at)`). A replay of an existing id does not count. Over
  budget, the RPC answers `rate_limited` with `Retry-After`. Clients skip the
  RPC when they already know nothing needs sending.
- **Purge.** A job deletes receipts older than 30 days, using an index on
  `created_at`.
- **Fingerprint.** The server computes SHA-256 over a canonical encoding of the
  operation name, `p_observation_id`, `p_expected_row_version` and the typed
  inputs. Nested key presence is kept.

**Replay envelope.**
`{status: 'replay', original: {status, reason, acknowledged_row_version,
acknowledged_image?}, row: <current row, authorized by step 3>}`.

**Client rules.**
- **One id per request.** A retransmission of the same request reuses its id.
  Any change of expected version or payload uses a new id.
- **One outstanding save per observation** (decision b): a new save waits until
  the previous one is resolved.
- **Expiry.** The client persists an attempt deadline of 25 days. It never
  sends an attempt past the deadline, or one of uncertain age, such as a
  restored queue or a clock that went back. Those are resolved read-only, by
  comparing the current row unit by unit (§7.1); any disagreement goes to
  review.
- **Why a late re-send would be harmless anyway.** An attempt can only execute
  against the exact version the client classified. A purged attempt that does
  reach the server writes what the user intended onto the row they saw. This
  includes a refused identity that a later release now accepts: a late write
  is never a lost edit. The deadline is hygiene, not the safety argument.

## 7. Acknowledgement rules (desktop, D3)

Before D3, B2 applies no acknowledgement retention (decision a). B2 settles a
row only when its generation did not move during the push; otherwise the row
stays pending. B2 never baselines from a re-read.

**Unconfirmed write (B2, added after the third challenge).** Decision (a)
alone loses a same-field revert:
- the desktop sends notes `B` over baseline `A`;
- the user changes notes back to `A` while the push runs;
- the next sync sees local `A`, base `A` and cloud `B`, and pulls `B` over the
  revert.

So when a push request succeeded but the row's generation moved during it, B2
records an **unconfirmed write** in the transaction that leaves the row
pending. The record holds the units the request carried and the values sent.
It survives restarts.

On the next classification of that row, for each recorded unit:
- **Cloud equals the sent value** (merge comparator, whole unit): treat it as
  agreed, so the unit's base becomes the sent value, and classify normally.
  Here local `A` against base `B` is a local change, and the revert is pushed.
  This needs no authorship claim: equality is convergence.
- **Otherwise:** the unit goes to review and is never applied automatically.

The record is consumed by that classification. D3 replaces it with the receipt
rules of §7.3. B4 adds the same-field revert interleaving for scalar,
location and identity units.

### 7.1 Units and their three definitions

The units are listed in §1.1. Each one defines three things independently:

- **Wire image:** the canonical value as the server stores and returns it,
  with cloud-only members (altitude, accuracy) included.
- **Local projection:** the locally stored columns of the unit, compared
  **exactly**, or through a per-unit local generation, to detect an edit made
  since classification. Tolerance comparators are never used for this. The
  location projection has no altitude or accuracy.
- **Merge comparator:** the classification equality, for example the GPS
  tolerance of `1e-6`, the JSON canonical form, and timestamp normalisation
  (`values.py:214`).

The identity unit is compared on the complete tuple plus the name, not on the
concept id that `identity.py:85` uses today. The raw server tuple is kept as
received.

### 7.2 The attempt record (D3)

D3 persists, before sending:
- the mutation id, the attempt deadline and the expected version;
- the canonical payload;
- the local generation `s` and the link generation;
- the predecessor baseline's acknowledged version;
- for every unit: the captured local projection, the base, the remote value
  read, the decision, and the comparator.

The possible decisions are: `send`, `apply_remote`, `shared_same`,
`unchanged`, `conflict`, `withheld`.

An attempt is consumed exactly once, in one transaction that writes values,
flags and counters. Consumption is conditional on the baseline still being at
the predecessor version. The acknowledged version and `synced_edit_seq` only
ever move forward.

### 7.3 Applying an acknowledgement

This applies to `updated`, or a replay of `updated` or `no_change`.

- `A` is the acknowledged image: `row` for a live `updated`, or
  `original.acknowledged_image` for a replay of `updated`.
- For a replay of `no_change`, only the sent units are acknowledged, with their
  sent values. Every other unit is classified against the current row.
- `P` is the live local projection, read inside the acknowledging transaction.

| Decision | Baseline becomes | Local row |
|---|---|---|
| `send` | the unit in `A` | takes `A`'s canonical form only if `P` equals the captured projection; otherwise `P` (a newer edit) stays and reads as a local change against `A` |
| `apply_remote` | the unit in `A` if applied, else its previous value | applied only if `P` equals the captured projection; otherwise kept, a real two-sided change the next sync shows |
| `shared_same` | the unit in `A` | unchanged. A newer `C` is a local change against the agreed value. |
| `unchanged` | the unit in `A` | unchanged |
| `conflict` | its previous value (never sent) | unchanged; the review stays open |
| `withheld` (no evidence, for example an assessment withheld after a refusal) | its previous value | unchanged; stays pending |

Then, in the same transaction:
- **The synced mark.** `synced_edit_seq := s` only if every unit at generation
  `s` was settled. A unit kept at its previous value marks the row
  reconcile-pending, and the row is selected next sync even when its server
  version matches.
- **A replay** settles the original image once. Then the returned current row
  is classified before the row can be marked clean.
- **All of it is conditional** on the `cloud_id`, the link generation and the
  predecessor version. If one changed, only the attempt is discarded.

**Worked example.** The desktop sends notes `B` at generation `s`, and the
server answers `updated`. The user has meanwhile edited notes to `C`. Result:
cloud `B`, baseline `B`, local `C`, `synced_edit_seq = s < edit_seq`. The row
is pending, and no conflict is reported. B4 has the interleaving; D3 makes it
pass.

## 8. Visibility narrowing during review

- **Intent.** A narrowing is sent only when the user actually changed the
  visibility to a strictly narrower audience. That is recorded as an intent,
  together with the observed cloud audience and version, **before** sending.
  A rank comparison with the cloud value alone never starts a narrowing.
- **Send once:** `save_observation(p_changes => {visibility},
  p_expected_row_version => observed version)`.
  - `updated`, or a replay of it: only the visibility unit is acknowledged.
    The review and every other pending unit stay. The current audience is
    reported.
  - `conflict`: **stop.** No automatic retry (decision d). If the cloud is
    already at the requested audience, that is convergence and the intent is
    settled. Otherwise the review records the cloud audience it found and asks
    the user.
  - Quota refusal (`23514` / `sporely_privacy_quota`): persisted and reported
    with the actual cloud audience, as `privacy_narrowing_failed` is today.
- **Regression coverage:**
  - the three existing Case F tests;
  - `test_cloud_sync_privacy_narrowing_under_review.py`: a concurrent edit to
    another field, the never-overwrite bound, and P1.

## 9. Deletion: a separate design, not in D1

D1 installs no lifecycle columns and has no `deleting` answer (decision e).
The deletion design is its own owner-gated document with its own Codex
challenge. It installs, **atomically at activation**:
- the lifecycle columns;
- server-only enforcement on INSERT and UPDATE;
- claim creation;
- recovery work;
- the `deleting` behaviour in `save_observation`;
- a versioned registry and receipt format.

It must meet these obligations:

1. **Children.** It needs a reviewed child manifest or an aggregate child
   revision, because the content-scoped version does not cover children. It
   must fence parent and child writes together (adds, updates, reparenting,
   restores, covers, in-flight uploads), in the existing lock order
   (`20261126120000:810`).
2. **Activation conditions:**
   - the web and installed app builds use the claim flow;
   - direct `DELETE` is closed;
   - the media worker enforces the claim before deleting bytes, since today it
     authorises only by owner prefix.
3. **Idempotent claim and finish, scoped to the owner,** with durable
   per-object outcomes (including shared-reference blockers), a worker lease
   and retry, and an operator recovery path. The parent deletion and its
   minimal completion receipt commit atomically. A row whose bytes may already
   be gone never becomes editable again just because time passed.
4. **The banned owner's deletion path,** and backup and restore of an
   uncommitted pre-claim intent versus a committed claim.
5. **The desktop.** It persists the reviewed version, the child evidence and
   the claim mutation id while the local originals still exist, before
   deleting anything locally. There is a recoverable pending-delete state.
   Offline deletes and old tombstones without a reviewed version are handled.
   Today the desktop deletes local data first (`ui/observations_tab.py:13002`).

## 10. Creation and adoption

1. **Create and link.** A direct INSERT with `sync_key` and
   `Prefer: return=representation` (`id`, `row_version` and the versioned
   columns). The client persists this phase separately from any identity
   save.
2. **A lost INSERT answer.** The client looks the row up by `sync_key`.
   - **Found:** adopt it, with the existing full comparison. The adopted link
     persists the row's version and complete classified identity.
   - **Not found:** possibly created and then deleted elsewhere. The client
     never re-INSERTs automatically. The observation is marked
     "create uncertain" and the user chooses explicitly whether to recreate
     it. This avoids resurrecting a row someone else deleted, with no server
     evidence store.
3. **Identity.** `save_observation(p_identity, p_expected_row_version => <the
   version of the representation actually classified>)`, for `set_sporely` or
   `set_external_unresolved`, with its own mutation id. It is skipped only
   when that same version already holds the same name and the complete tuple.
   If the row changed, it is reclassified first.

## 11. What B2 and C1 may rely on

- **B2** (with decision a):
  - the edit generation, `commit_sync_result`, and review and
    reconcile-pending as states of their own;
  - consuming an attempt once, with monotonic counters;
  - the rule of settling only when the generation did not move;
  - the unconfirmed-write record (§7).
  - B2 stores no attempt record for `save_observation`; that is D3's.
- **C1:**
  - the physical sets, write owners and units of §1;
  - the three definitions per unit of §7.1;
  - the derived effects of §1.4 and §5;
  - `spore_statistics` as of §1.3;
  - the coverage rule that every physical column has a disposition.

## 12. Reviews

1. **Revision 1:** the first Codex challenge held the gate on 21 findings,
   all addressed in revision 2. Its factual claims were checked against
   sporely-web:
   - the `bigint` id;
   - the two pinned ordering tests;
   - the 429 through `response.status`;
   - the default function grants.
2. **Revision 2:** the second challenge confirmed the core and held the gate
   on 17 findings. The owner then accepted simplifications (a) to (e).
3. **Revision 3** goes to a third challenge. The gate opens only when it finds
   no blocker.

### 12.1 How revision 3 answers the second challenge

| # | Finding | Resolution |
|---|---|---|
| 1 | Pre-D3 evidence for identity and location | (a): no acknowledgement retention before D3 (§7, §11) |
| 2 | A delayed replay regresses the baseline | (b), plus consumption conditional on the predecessor version (§6, §7.2) |
| 3 | Country-only correction | `set_country` (§5) |
| 4 | Canonicalisation, local edit detection, pair-only resend | three definitions per unit (§7.1); `set_pair` uses the server's coordinates (§5) |
| 5 | #112's preserved provider tuple | `fallback: 'external_unresolved'` in the same call (§4.2) |
| 6 | Identity columns and nullability, raw tuple, creation phase 2 | §4.1, §10 |
| 7 | Red List and AI selection dependencies | assessment and AI selection units (§1.1, §4.4) |
| 8 | Derived fields, `spore_statistics`, unlisted columns, `conflict` row | §1.2 to §1.4, §7.3 |
| 9 | The actual wire errors | §3.3, with the predicates extracted (§3.1 step 5) |
| 10 | The location context nonce | removed; two UPDATEs in the call (§0, §5) |
| 11 | Concurrent id reuse | the advisory lock (§3.1 step 4) |
| 12 | Receipt storage and privacy | (c): budget, cascade, privileges (§6) |
| 13 | Expiry and aborts | read-only resolution; late-execution argument (§6); retries for `40P01`/`40001` (§3.3) |
| 14 | Visibility intent | the persisted intent and (d) (§8) |
| 15 | A lost create, then a deletion | "create uncertain", no automatic re-INSERT (§10) |
| 16 | Lifecycle activation | (e), and atomic activation in the deletion design (§9) |
| 17 | Parent-plan drift | the parent plan defers to this contract |

## 13. Status after the third challenge

**The gate is held for C1 and D1.** The third Codex challenge confirmed:
- authorization and receipt privacy;
- the version trigger, its placement and membership;
- physical column coverage and the `spore_statistics` rules;
- removing the privileged location setting.

It also confirmed that the five simplifications can stay.

### 13.1 B2

Its one blocker was the same-field revert under decision (a). It is answered
by the unconfirmed-write rule in §7. Nothing else in the challenge concerns
B2's scope.

### 13.2 C1 (revision 4)

C1 needs these before its registry becomes authoritative:

1. **#112's fallback must not downgrade the local identity.** After
   `preserved_unresolved`, the desktop keeps its proven Sporely concept: the
   generic `send` acknowledgement must not install the cloud's external tuple
   locally (`test_cloud_identity_cloud_release_refusal.py:184`). A cloud row
   that already holds the selected id is never downgraded when only tuple
   enrichment fails. The identity outcome and the release identifier travel
   with live, `no_change` and replay answers.
2. **Taxon replacement covers every accepted identification.** That includes
   name-only, `clear` and provider-to-provider changes, not only concept
   changes. The assessment is a whole unit: both members, or an explicit whole
   clear. All five AI-selection columns, or none, are enforced at the RPC. The
   rule also applies to creation phase 2.
3. **Location writes are complete.**
   - Replacing all four coordinates, including altitude- or accuracy-only
     updates and a clear of both coordinates, is one operation.
   - Any change to the four values invalidates the pair; only a horizontal
     move clears geography.
   - Coordinate pairing and ranges hold even when the provenance is unknown.
4. **Country and pair stay bound to their point.** `set_country` and
   `set_pair` carry the coordinates they describe and are refused if those
   moved. A move's geography effects are decided and acknowledged with the
   move. A differing local pair alone is still no reason to send `set_pair`.
5. **The tolerance comparator is not transitive.** An `unchanged` or
   `shared_same` acknowledgement must leave the live projection merge-equal
   to the new baseline: either apply the canonical projection under the local
   guard, or keep the unit pending.
6. **Wire evidence and local projection stay apart.** Sync apply and payload
   building never promote suggestion text into a name, or display text into
   the raw identifier (`cloud_sync.py:3890`, `taxon_text.py:109`). The
   identity states are literal values, and name members may be NULL.

### 13.3 D1 (before the RPC is implemented)

- A live `no_change` baselines the returned row. A replayed `no_change` uses
  the remote image captured at the expected version.
- Every baseline writer for an observation waits behind its unresolved save,
  pulls included, or reconciles through a local baseline revision.
- A valid advisory-lock key (one `bigint`), a fresh receipt lookup after the
  wait, and `mutation_id_reused` promised only against an existing receipt.
  The blanket "no deadlock" claim is withdrawn.
- **Statement order under the taxon rate guard:** budget admission first; all
  changed taxon columns in the first UPDATE together with the other changes;
  only the pair reattachment after it. A 429 must never leave a partial save
  committed.
- **An atomic receipt budget per owner**, kept independent of receipt
  deletion, with a stated byte bound and a persisted next-eligible time.
- **A rejected retry does not prove the original failed.** A suspension or
  client block after a lost answer keeps the attempt's outcome unknown and
  pending. An expired attempt stays read-only; if a server deadline is ever
  needed, it is bound in the request.
- **Guard extraction keeps the existing behaviour:** the invoker wrappers'
  privileges, the ban guard's nested-write and tombstone exceptions, and the
  account-deleting check taken under the erasure marker's lock.
- **Narrowing** also needs the target to be strictly narrower than the
  audience on the classified version, and a terminal stopped state for an
  intent. Under D3 the Case F concurrent-notes test flips: the narrowing stops
  instead of landing, and the still-public state is surfaced.
- **Creation:** a durable pre-send create marker, and no automatic repeat of
  an ambiguously delivered observation INSERT, in the desktop's HTTP helper
  and in the web queue alike. A failed lookup is kept apart from a lookup that
  found no row.

### 13.4 Deletion activation

These are added to §9's obligations:
- terminal per-object outcomes (including "retain the shared object");
- lease takeover;
- draining in-flight uploads before finish;
- a completion receipt that survives the parent deletion, separate from save
  receipts.
