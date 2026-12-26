# Sporely Cloud Sync Contract and Repair Plan

## Shared reference contributions

A personal reference graph remains owner-private and owner-mutable. After an
authenticated sync stores an active observation-reference use whose observation
has an exact stable species identity, the server snapshots that source as an
immutable, attributed shared-contribution revision. Discovery is keyed only by
the exact `sporely_taxon_id`; DOI and other citation metadata are optional and
never identity, deduplication, or merge keys. Other users have read-only access
to the bounded public envelope and may copy it to fresh personal UUIDs.
Public envelopes replace all three owner-private graph UUIDs with stable public
contribution identities. Exact-taxon changes, use reassignment, soft detach,
and hard deletion withdraw an orphaned contribution; a service-owned taxonomy
resolution follows the same rule without requiring an end-user JWT subject.

Plotting a normalized library reference for an active desktop observation is
an explicit scientific use and must idempotently persist the existing frozen
observation-reference association, creating it with role `compared` only when
none exists. Plot visibility is display state and never attaches or detaches.
Desktop exact identity is forwarded only from a stored positive
`sporely_taxon_id` through an identity write (released desktops: the guarded
selected-taxon RPC; the D3 desktop: the identity operation of
`save_observation`); names and citation text are never taxonomy evidence.
Historical contribution backfill is limited to active owner-matched uses
with a valid source graph and an already-stored species-level exact taxon,
and is replay-safe.

The `curated_*` names retained in older storage and client compatibility code
are legacy implementation terminology, not scientific review or approval.
Reviewer, publisher, and attestation policy are not prerequisites for sharing.
Moderation may change public visibility for abuse, privacy, or legal reasons,
but does not select a scientifically preferred contribution. Moderation state
is independent of owner withdrawal, so an owner cannot reshare around a hide.
Account deletion withdraws and anonymizes retained immutable history. Withdrawal
hides catalogue discovery while previously frozen observation and Compare
evidence continues to reproduce its exact revision.

A personal copy of a shared contribution stores frozen provenance without the
contributor: the served envelope minus `contributor` and the live
`relationship_roles`, with `source_sha256` over its canonical JSON
(sporely-web `20261002150000`, owner decision 2026-10-02). Copies made before
still carry the contributor and remain valid; a new copy of the same revision
recognises them. The desktop resolves the contributor for display live from
`get_public_reference_contribution_v2` (cached per revision), showing a
neutral label when unavailable; stop sharing, moderation and account deletion
never invalidate a copy.

Production shared-reference policy uses a one-minute fixed window, allowing a
short burst up to 60 requests per authenticated user or 30 requests per
anonymous trusted-edge IP/session. Unauthenticated requests without the trusted
edge identity share one fail-closed fallback bucket rather than trusting
caller-supplied forwarding/session headers. Throttled responses are HTTP `429` with `Retry-After`;
clients treat them as retryable and preserve local work. Catalogue pages
default to 25 rows and accept at most 100. Scientific contribution revisions
are immutable and retained indefinitely. Withdrawal, source deletion, and
account deletion remove contributions from new discovery/use while retained
history remains available to already-frozen observation and Compare evidence;
account deletion anonymizes that history. Rate-limit/request-abuse metadata is
retained for 30 days and operational policy logs for 90 days through a daily
database job and the service-only retention routine. Abuse, privacy, or legal takedowns may hide a
contribution immediately, with an initial-human-review target of five business
days. These controls do not introduce scientific approval or attestation.

Status: required behavior; Stage 1 landed; Stage 2 pending.

This is the shared sync specification for `sporely` (desktop) and `sporely-web` (web, Android, Supabase, and cloud media). Keep an identical copy at:

- `sporely/docs/supabase-sync-contract.md`
- `sporely-web/docs/supabase-sync-contract.md`

Any change to sync behavior must update both copies in the same work item.

This contract is the behavioral specification. For implementation
navigation — entry points, canonical function ownership, cloud-write and
destructive boundaries, and the staged refactoring plan — see
[`cloud-sync-architecture.md`](cloud-sync-architecture.md) (desktop
repository only).

## Purpose

Sporely is local-first on desktop and cloud-connected across desktop, web, and Android. Sync should copy shared observation and scientific data without silently destroying local files, cloud photos, or work from another device.

A regression introduced on 3 August 2026 connected publication-gallery selection to cloud image deletion. Photos omitted from an upload list could be treated as unwanted cloud images. This document defines the intended behavior and the plan to repair and recover affected data.

## Plain-English vocabulary

Plain English comes first; technical terms are in parentheses.

- **Local record** (`SQLite row`): a desktop database entry.
- **Cloud record** (`Supabase/Postgres row`): a shared database entry.
- **Cloud file** (`R2 object`): uploaded image bytes.
- **Local-to-cloud link** (`cloud_id`): cloud record ID stored locally.
- **Cloud-to-local link** (`desktop_id`): desktop record ID stored in the cloud. Retired as an identity; see "Per-record sync keys (`sync_key`)".
- **Sync key** (`sync_key`): a random per-record uuid minted locally before the first upload; the only recovery identity.
- **Known-good baseline** (`sync snapshot`): the last state both sides agreed on.
- **Removal marker** (`tombstone`): durable evidence of an explicit user deletion.
- **Recoverable deletion** (`soft delete`): keep the record but mark it deleted, usually with `deleted_at`.
- **Permanent deletion** (`hard delete`): remove the database record.
- **Measurement-only image record** (`metadata-only anchor`): an image row retained for measurement links without cloud image bytes.
- **Retry-safe operation** (`idempotent operation`): repeating it produces the same correct result without duplicates or extra deletion.
- **Three-way comparison** (`three-way merge`): compare local state, cloud state, and the known-good baseline.
- **Cloud file address** (`storage_path`): the key pointing to a cloud file.
- **Prepared upload list** (`prepared_items`): images whose bytes were prepared for this sync.
- **Protected cloud list** (`kept_cloud_ids`): existing cloud image rows that must remain.
- **Cloud-storage-desired excluded set** (`sporely_cloud_image_storage_excluded_ids_<obs>`): the local image ids for one observation whose bytes are *not* desired in Sporely Cloud image storage. Everything else is desired.

## Non-negotiable safety rules

1. **The gallery "Keep image in Sporely Cloud" checkbox is desired Sporely Cloud image-storage state.**
   - Checked = a cloud image copy is desired.
   - Unchecked, local-only image = do not upload bytes.
   - Unchecking an already-uploaded image = explicit cloud-copy deletion intent, which queues the tombstone/delete-pending lifecycle.
   - Rechecking before the tombstone syncs cancels the pending deletion and preserves the existing cloud copy.
2. **Internal omission is never deletion intent.** Filtering, failed preparation, missing files, metadata-only sync passes, `prepare_images_cb`=None fallbacks, `include_image_ids` subsets, or any other implementation detail must never independently create deletion intent. Deletion only comes from an explicit uncheck or an explicit context-menu removal.
3. **Deletion requires an explicit transition.** Store checkbox uncheck or "Delete cloud copy" intent as a removal marker (`tombstone`) before sync performs the remote deletion.
4. **Image bytes and metadata-only microscope anchors are different things.** Unchecking a measured microscope image removes its cloud image bytes but may still retain a metadata-only microscope anchor so spore measurements and the public spore mosaic keep working. Never confuse the two: the byte-storage predicate governs bytes only.
5. **Normal sync must not permanently delete image rows.** Use recoverable deletion (`soft delete`) first. Permanent deletion belongs to verified maintenance, account deletion, or retention cleanup.
6. **Store deletion intent before removing bytes.** Confirm the database deletion state first, then clean up cloud files as a retry-safe follow-up.
7. **Local originals remain authoritative.** A smaller cloud copy never overwrites a better local original. Downloaded files are recovery copies (`cloud_recovery_cache`) until explicitly promoted.
8. **Failures remain retryable.** Do not mark an observation fully synced if required image, measurement, calibration, summary, or deletion work failed.
9. **Conflicts block automatic writes.** When local and cloud both changed since the known-good baseline, stop and ask for a choice.
10. **Stable IDs define identity.** Match by IDs, not dates, filenames, file paths, species names, or sort order.
11. **All clients share the same state meanings.** Desktop, web, Android, cloud functions, and media workers must distinguish active, measurement-only, broken, and deleted images consistently.
12. **Identity repair is checkbox-independent.** A lost `cloud_id` is reconciled by `sync_key`; rows that predate keys use the one-time legacy recovery, which never writes to the matched row. Reconciliation happens regardless of the current gallery checkbox. Repair restores identity; it does not upload bytes. Recovery of identity for an unchecked image lets the byte gate correctly refuse re-uploads and lets a pending tombstone complete instead of creating a duplicate.
13. **The legacy `artsobs_publish_excluded_image_ids_<obs>` setting is publication-only.** Its values must never automatically tombstone or otherwise remove cloud media. They may surface as audit hints in a later stage but never independently drive cloud-side change. Since 2026-11-15 desktop publishing no longer reads it either (see "External publication follows the cloud selection").
14. **A partial remote collection is never authoritative remote state.** PostgREST (and any bounded API) can silently cap a response at the server row limit while returning HTTP 200. A truncated collection must never be used to conclude that rows are absent, to compute deletions, or to drive any diff against local state.
15. **Bounded or paginated remote reads must be exhausted successfully before absence may be interpreted as deletion.** If any page fails, the whole read fails — the client must raise, not return the pages fetched so far. Absence of a row is meaningful only after a complete, successful paginated read of the relevant scope.
16. **Incomplete remote data must never be stored as a sync snapshot.** The known-good baseline may only be persisted from a complete, successful remote read (and after all required child work succeeds). A snapshot recorded from truncated data poisons every future three-way comparison for that observation.
17. **PostgREST pagination must use deterministic ordering.** Every paginated bulk read must include an explicit `order=` clause with a unique tie-breaker (`id.asc`); offset-based paging over an unstable order can silently skip or duplicate rows across pages.
18. **Download from Cloud is a strict zero-cloud-write mode.** A pull-only run must complete with `cloud_writes_completed == 0` and an empty blocked-write list. Every write path — PATCH, POST, DELETE, RPC mutations, storage upload, storage removal, and identity write-backs — is out of scope for this mode.
19. **Pull-only write blocking is defense in depth, not expected control flow.** The fail-closed pull-only client wrapper exists to catch mistakes, not to be exercised. Pull-side code must gate its own writes at the source; any blocked write attempt recorded during a Download-from-Cloud run is a defect to fix at the source, not a handled event. New client writer methods must be added to the pull-only blocklist; new read methods join the allowlist only as an explicit, reviewed choice.
20. **The local `cloud_id` is the primary direct local→cloud identity.** Once it verifies against an existing same-owner cloud row, that row is the push target. `sync_key` is the only recovery identity. Integer local ids are never cloud identities.
21. **No client writes an identity onto an existing cloud row.** Pull links by cloud id or `sync_key`. (Replaces the former rule that a missing remote `desktop_id` is healed by a later sync.)
22. **Direct and reverse identity links resolving to different objects is an identity conflict, not permission to create a third object.** The same applies to an ambiguous reverse-link match (multiple rows carrying one `desktop_id`). The push must fail safely — no update of either candidate, no creation, no snapshot — and the local observation stays dirty/retryable for review.
23. **POST only for a row with a key and no `cloud_id`.** A 23505 on the table's `*_user_sync_key_uidx` means adopt: parent check, then the fetched row as base, then a conflict on any difference. A tombstone goes to the deletion flow. Any other 409 or 4xx is an error. "Lookup failed" never automatically means "create" while the local row carries a direct cloud identity.
24. **No no-op cloud writes on sync paths.** `observation_images.updated_at` is trigger-bumped on EVERY update, for every role, regardless of whether values changed — so a value-identical PATCH is a real child-change cursor event, not a harmless idempotent write. Before any cloud write in a sync path, check whether the target value already matches and skip the request if so. (Live incident 2026-08-24: unconditional `desktop_id` relink PATCHes during pull rewrote ~2 500 image rows per sync and created a self-sustaining full child re-pull echo loop.)
25. **The child-change cursor must commit the true `MAX(updated_at, id)` tuple over every inspected row, with numeric id ordering.** Row ids compare numerically, never as strings (`'10000' > '9999'`), and the strict filter and the advancement comparison must use identical ordering. The cursor advances only after `pull_all` succeeds; a failed pull leaves the cursor untouched so the changes are re-detected next sync.
26. **Superseded: imports and other forks mint fresh keys.** Portable import, legacy bundle import and image move give every created row a fresh `sync_key`, so the imported graph becomes new cloud rows and never adopts the source's. The former rule follows for the record only: while an observation has `portable_cloud_identity_pending=1`, push and pull reconciliation for the observation, its images (including metadata anchors), and measurements must ignore remote `desktop_id` recovery and must not write a `desktop_id`. Verified destination-side `cloud_id` links remain authoritative. The marker clears only after the complete graph has fresh cloud IDs and collision checks have safely established reverse IDs from the new destination integer IDs; any collision leaves the guard active.
27. **Observation reference uses preserve frozen evidence.** Sync must transmit and
    reconcile the stored use UUID, role, note, selected revision, and
    `snapshot_json` verbatim. It must never rebuild a snapshot from the current
    library during transport. A live use waits for a verified observation cloud
    ID and an acknowledged, converged measurement set. Deletes use durable local
    intent and positive CAS tokens; a confirmed parent-observation delete is an
    authoritative terminal acknowledgement for its child-use tombstones.

28. **A Sporely taxon identity may be asserted only with recorded proof of its
    producer.** `set_observation_selected_taxon_v2` accepts a Sporely-owned
    `sporely_taxon_id`; a positive integer is not evidence that a value IS one.
    Every client must carry the identity as
    `(state, proof, source_system, namespace, external_id, raw_external_id)`
    alongside the integer, and may emit the integer only when the proof is
    either "the value came from a compiled taxonomy-v2 artifact whose identity
    contract states its `taxon_id` is the Sporely ID" or "a namespaced external
    identifier resolved through an authoritative mapping to exactly one
    concept". A pre-provenance legacy integer is *unverified*, not proven, and
    is withheld until re-verified against the taxonomy artifact. One
    restatement is not an assertion: when the local identity is a
    `sporely`-namespace tuple naming exactly the concept the cloud row
    already holds (a cloud ID the installed artifact cannot confirm), the D3
    desktop sends that cloud ID as `set_sporely` so a name edit travels
    without dropping the cloud's selection.

    The deployed RPC does validate active-release membership, so an arbitrary
    external integer is rejected server-side — but it cannot distinguish an
    external integer that numerically COLLIDES with a real Sporely ID in the
    active release, and no server-side check ever could. That residual case is
    why the proof standard is client-side.

    Refusing to emit is a skip, never a clear: an unproven or unresolved local
    identity is not evidence that the cloud's identity is wrong. Both the source
    evidence and any existing cloud selection survive. Equally, a failure to
    resolve an external identifier must not destroy the source prediction — an
    unresolved external identity is a STATE (`external_unresolved`) that is
    persisted with the observation, is still displayed by its name, and must
    never render as unidentified. "Unidentified" is reserved for an observation
    that carries no name at all. Identity-provenance columns are never pushed as
    ordinary observation fields; an identity write (the guarded RPCs, or the
    identity operation of `save_observation`) stays the only identity channel.

    Namespace-lost integers are legacy/audit evidence only. Stripping a
    provider prefix (`NBIC:53482`) does not convert a scientific-name id into a
    taxon id: the raw provider value must be retained, and any namespace hop
    must be a bridge declared in `database/taxonomy/docs/identity-contract.md`.

    **A provider-resolved identity reaches the cloud with its provider tuple.**
    When the desktop's proven identity was resolved from a non-Sporely
    provider identifier (`external_id_resolution` with a NorTaxa, Dyntaxa or
    Artsorakel tuple — including one a release name association resolves to
    its COL primary), the desktop sends it as the `set_sporely` identity
    operation of `save_observation` with that tuple, the verbatim
    `raw_external_id` and `fallback: 'external_unresolved'` (D0 §4.1, §4.2;
    sporely-py `build_identity_operation`,
    `utils/cloud_sync_impl/observation_save_push.py`). Every identity action
    writes the whole identity unit, the name included, so a new selection
    never leaves an old provider tuple beside a new species. When the cloud
    row already holds the same concept with a provider tuple, the save
    restates the cloud's tuple and never replaces it: that tuple is
    identification provenance too, even a `sporely`-namespace one a picker
    wrote (owner decision 2026-11-02); keeping both awaits separate
    historical identification evidence. A cloud row that holds the same
    concept and no tuple at all (read with its tuple columns, all empty)
    receives the desktop's tuple once (`tuple_enrichment_due`), only for a
    selection the desktop itself resolved from a non-Sporely provider
    identifier; an `enrichment_refused` answer is recorded and not resent for
    the same pair. Only this tuple-only enrichment needs a desktop-resolved
    provider tuple: a picker, unverified or legacy identity never triggers
    it, and once the tuple is there a resync writes nothing. When the
    identity unit is sent anyway (a name edit), a proven picker selection
    sends its own `sporely`-namespace tuple, unless the cloud row holds the
    same concept with a tuple, which is restated. The identity is
    sent only when its unit changed against the baseline (or for that
    enrichment), so unchanged observations are not swept. Re-picking the
    same species over an unverified cloud selection writes nothing, so the
    cloud keeps any provider tuple it held; locally the picker selection
    replaces the kept unverified tuple, because the single tuple slot beside
    a proven proof would read as verified. The desktop's own provenance text
    and proof are not sent (the cloud has no columns for them); a receiving
    desktop records its own verification. A released client that still
    changes the selection through `set_observation_selected_taxon_v2` alone
    can leave a stale tuple beside a new species; a receiving desktop then
    keeps it only as unverified, never as proof.

    **A proven concept the cloud release lacks is preserved, not failed.** A
    client's installed release can hold concepts the scoped cloud release does
    not (every NorTaxa-only concept). For such a concept `save_observation`
    takes one of three outcomes, in this order (D0 §4.2): where the cloud
    row already holds that concept it leaves the identity unit unchanged
    (`enrichment_refused`); otherwise, with a provider tuple and the
    fallback in the request (the server accepts any well-formed tuple; the
    desktop asks for the fallback only with a non-Sporely tuple), it
    preserves the tuple as
    `external_unresolved` with no `selected_sporely_taxon_id`, in the same
    call (`preserved_unresolved`); otherwise it answers `refused` and writes
    nothing. The client must not fail the observation's sync: after a
    `refused` identity the rest of the save is sent at the same expected
    version, and the name alone (a `clear` with the name) only where the
    cloud holds no concept. The local proven identity is kept in every case,
    and the desktop records the pair (D0 §4.3, see "Identity in change
    detection", rule 1b). Released clients meet the same refusal as `22023`
    "missing from the active taxonomy-v2 release" from the guarded RPCs, and
    preserve a non-Sporely tuple through `set_observation_identification_v2`
    as `external_unresolved`.

    **A cloud identity received on pull is kept, never proven by itself.** The
    server guarantees only that `selected_sporely_taxon_id` was in the active
    release when it was written; it records no producer and no release, and
    pre-Stage-2 desktops asserted unproven integers through the same RPC. A
    desktop therefore stores a pulled Sporely ID as `sporely_v2` with proof
    `cloud_selected_unverified` — only when its installed taxonomy artifact
    contains the concept, with the artifact's canonical name/rank as the
    snapshot and provenance naming the cloud and the local release. That
    proof is outside the proven set: the value is displayed, restored and
    preserved across saves, but never re-asserted in an identity write and never
    used by identity-gated lookups (Red List, reference attachment). An
    explicit picker selection replaces it with `taxonomy_v2_artifact`.
    **Exception — the desktop re-derives it.** When the cloud row also records
    the non-Sporely provider tuple that produced the selection (a web/Android
    client resolved `NBIC:57217` and wrote `nortaxa/nortaxa_taxon_id/57217`
    beside the selected ID), and the installed artifact's authoritative
    resolver maps that tuple to the same concept, the desktop stores it as
    `external_id_resolution` with that tuple — the identity a desktop copy of
    the identifier produces. When the installed release presents the selected
    concept as another one through a name association (`taxon_association_min`
    member → primary), a tuple resolving to that primary also proves it; the
    cloud's own selected ID is kept, never replaced by the primary. A tuple
    that resolves to nothing or to an unrelated concept, or a
    `sporely`-namespace tuple, leaves `cloud_selected_unverified`; a
    non-Sporely tuple that did not verify is still kept beside it, with
    `cloud_provider_tuple_unverified` appended to the provenance, so a later
    release or an association reversal can trace the source concept. It proves
    nothing and is never pushed.

    **The persistence API accepts one complete typed identity transition.**
    The identity spans several columns but is a single value, and treating
    those columns as independently writable produces rows that contradict
    themselves: replacing a proven integer while supplying only one provenance
    field leaves the old proof attached to the new integer, and switching the
    state without naming the integer strands the old integer beside the new
    state. So a write that touches ANY identity field rewrites ALL of them —
    the supplied fields are the complete new identity and everything else is
    cleared. Nothing is inherited from the previous row, because inheritance is
    what makes a partial write look proven. The result is normalized through
    the same typed value readers use, so a write cannot produce a state a
    reader would reject.

    **An unqualified integer is refused at the write boundary, not merely
    gated downstream.** Storing a bare integer and relying on every consumer to
    check provenance requires every consumer to be correct forever; three
    separate consumers (cloud sync, normalized reference attachment, the Red
    List lookup) each had to be fixed for exactly this reason. A bare integer
    with no accompanying provenance is therefore dropped. Rows written before
    this rule keep their integers, are read as legacy-unverified, and are
    re-verified against the taxonomy artifact by the backfill — which is the
    only supported way an existing integer becomes proven.

    **The guarded RPC owns the id/state transition.** `taxon_identity_state`
    and `selected_sporely_taxon_id` must move in ONE statement, because the
    database constraint forbidding a bound id under `external_unresolved` is
    evaluated per statement. Splitting the write between client and RPC
    deadlocks every later binding attempt on an already-unresolved row —
    resolution, native-picker selection, and desktop-originated RPC writes
    alike. `set_observation_selected_taxon_v2` therefore sets the state
    alongside the id and leaves the preserved
    `(source_system, namespace, external_id, raw_external_id)` evidence intact,
    so a resolution stays auditable.

    **Selecting a new candidate is a change of identification.** When a client
    preserves an external identifier that does not resolve, it must also clear
    any previously bound concept — otherwise the row's name says one thing and
    its identity says another. Clearing first also keeps the constraint
    satisfied at every step. Manual free text remains the explicit way to clear
    an identification outright.

    **The identification is ONE write.** For the released web app before
    D4a `set_observation_identification_v2` is its authoritative writer.
    Desktop v1.0.1 and older Android builds do not meet this rule: they can
    write the name in an observation PATCH and the identity in a separate
    identity RPC call (audit W2), until they are replaced. The
    bound concept, the identity provenance and the accepted
    `genus`/`species`/`common_name` are a single coupled change. Writing them in separate statements leaves a boundary at every join
    where the row can describe one taxon by name and another by identity, and
    no client ordering closes it: identity-first leaves a bound concept beside
    the old name when the name write fails, name-first leaves the new name
    beside the old concept when the guarded RPC rejects, and compensation is
    itself a write that can fail — narrowing the split rather than removing it,
    and potentially leaving it unreported. The RPC therefore writes all of them
    in one statement. The identity operation of `save_observation` (D0 §4)
    writes the same coupled unit in one statement; it is the writer of the
    D3 desktop and the D2 web, which call neither identity RPC.
    `ai_selected_*` is provider history, is explicitly not an accepted
    identification, and stays outside the coupled set.

    **Deployment prerequisite, and fail-closed until it is met.** That function
    ships in its own migration, separate from the `taxon_identity_*` columns.
    A backend can have the columns without the function, and PostgREST's schema
    cache can lag a deployed function, so a client must infer NOTHING about
    column availability from the function's absence. When the function is
    unavailable a client must refuse the coupled change outright and leave the
    observation unmodified — it must not fall back to the narrower
    selected-taxon RPC, must not write the accepted name independently, and
    must not persist a reduced identity-only shape. Refusing is the only
    outcome that cannot corrupt the row. The same holds for
    `save_observation`: against a server without it the D3 desktop writes
    nothing and never falls back to a PATCH or to the identity RPCs.

    **A desktop's own abandoned identity is an explicit clear, never a
    silent skip, when the desktop can prove it deliberately changed the
    identification.** "No local identity" is not by itself an instruction to
    clear the cloud: legacy rows, unresolved identities, incomplete local
    state and older-client data all legitimately read as
    `no_identity_evidence` without the cloud ever being wrong. The push gate
    (`identity_clear_allowed` and `build_save_request` in sporely-py
    `utils/cloud_sync_impl/observation_save_push.py`) sends a `clear` identity
    operation that would drop a concept the cloud holds (never a bare write of
    taxonomy columns) only when ALL of: (1) the current local committed
    identity asserts no concept; (2) the stored sync baseline records that
    this same observation last synced with a non-empty *selected Sporely*
    identity (a baseline external/legacy value is not this desktop's
    asserted claim, so it is not this desktop's claim to withdraw); (3) the
    committed identification (`genus`/`species`) differs from that same
    baseline; (4) the cloud still holds what the baseline records. The
    three-way classification establishes (4) at the read (a cloud identity
    changed since the baseline makes the unit a `conflict`, which is never
    sent), and the version check, with the `row_version` that classification
    read, refuses a change made after it; `identity_clear_allowed` itself
    checks only (2) and (3). Without a concept in the cloud a `clear` is a plain
    name change and needs none of this. Manual free-text renames and
    genus/species dropdown changes that invalidate a previously proven
    identity satisfy this; an unrelated field edit, a picker re-selection to
    a new proven concept, a legacy row with no prior baseline proof, and a
    preserved `external_unresolved` identity do not — the first two never
    change the committed identification key against the baseline, and the
    last two never establish condition (2). Otherwise the identity (and its
    assessment) is left out of the save. With no stored baseline at all,
    nothing is inferred and the identity is left alone (the existing
    fail-closed rule for an unknown baseline). A user's explicit choice of
    this device's identity in a conflict resolution is not bound by this
    rule (see "The desktop on `save_observation` (D3)"); a choice of the
    review gate's automatic plan, which no user saw, is.

    **Condition (4) also fails closed the other way: a clear is never issued
    over a THIRD value the desktop never agreed to.** A cloud identity that
    moved to something else since the baseline (another client, the web)
    means this desktop's baseline is stale, not that the newer cloud value is
    wrong. A move already present at the classified read is a three-way
    `conflict` together with the local identification change, which keeps
    the identity out of the save; a move after that read meets a newer
    `row_version` and is answered `conflict`, writing nothing. Each check
    covers what the other cannot: the version check never sees a value the
    read already held.

    **A non-claiming local row whose plain names already contradict a cloud
    row's bound identity, with no usable baseline at all, is a THIRD case
    ("Case F") distinct from both the explicit clear above and the
    proven-vs-proven no-baseline disagreement.** "No usable baseline" means
    no stored snapshot, or one that predates identity joining change
    detection. Unlike a proven/claimed local identity disagreeing with the
    cloud (which already fails closed via
    `_classify_identity_sync_change`'s `conflict` classification; with a
    snapshot that predates identity its ordinary fields still push, and
    with no stored snapshot the D3 desktop's linked save sends nothing at
    all and opens review for every difference — see
    `tests/test_cloud_identity_fail_closed.py::
    test_no_baseline_disagreement_stays_under_review_and_blocks_the_next_push`),
    a row with NO identity claim at all was previously adopted-by-default:
    nothing stopped its own genus/species from silently overwriting the
    cloud's committed name while the cloud's bound identity stayed attached,
    and the following pull silently bound that identity onto the desktop's
    unrelated names in turn. Both directions now fail closed together,
    through the same conflict-review mechanism (never a second one): when the
    cloud holds a non-empty identity, the local row makes no claim to any
    identity, and the committed identification differs between the two sides,
    the WHOLE observation is blocked — push before any cloud mutation,
    pull-apply before any local mutation — held, and surfaced as
    "needs review", exactly like other conflicts (the one write allowed under
    this review is the D3 visibility narrowing of a recorded visibility edit,
    see "The desktop on `save_observation` (D3)"). Because the contradiction
    IS the identification itself, this is stricter than the claim-vs-claim
    case: no field on the observation partially goes through. It clears only
    through an explicit picker resolution (to the cloud's own concept, which
    matches and proceeds normally, or to a different proven concept, which
    then falls into the ordinary claim-vs-claim no-baseline review policy);
    a further manual free-text rename to yet another name does not clear it,
    since the explicit-clear condition above requires a known baseline that
    Case F lacks by definition.

    **Operator repair of historical unresolved identities (taxonomy v3
    Stage 1B).** `private.taxon_identity_repair_apply` is the one server-side
    identity writer outside the client RPCs. It is executable only by
    `postgres` (an operator session, never a client role), considers only
    `external_unresolved` rows, resolves each preserved tuple through
    `resolve_taxon_external_id_v2` with the client's exactly-one-distinct-match
    rule, and moves `selected_sporely_taxon_id` and the state to `sporely_v2`
    in one statement. It never reads or writes name columns, and it keeps the
    preserved tuple and raw provider value. In the same transaction it
    reconciles the owner's shared-reference contributions the way the owner
    path does (withdraw under the old taxon unless another live use keeps it,
    share under the new species), and any reconciliation failure rolls the
    whole run back. The change bumps
    `observations.updated_at`, so it reaches other clients as an ordinary
    cloud-side identity change: web reads the row directly, and desktop's
    three-way identity classification adopts it as `remote_only` when its
    local identity still equals the baseline, and fails closed as a
    `conflict` (nothing applied) when the owner changed the identification
    locally. A stale local copy cannot overwrite the repaired cloud row: the
    repair is a cloud change against the desktop's baseline, which the
    classification adopts or reviews and never sends over, and a save
    classified before the repair meets a newer `row_version` (`conflict`).
    The desktop does send its own local `external_unresolved` tuple as
    `set_external_unresolved` (creation phase 2 included); what it withholds
    is an unproven Sporely integer. Runbook:
    `supabase/taxonomy-v3-unresolved-observation-repair-runbook.md`.
29. **Children follow their parent's committed cloud id.** Children are
    uploaded only after their parent's `cloud_id` is committed locally. Media
    object keys are random reserved keys, reused on adoption, never derived
    from `sync_key`.
30. **Desktop write stop.** The desktop sends `x-sporely-sync-identity: 2` and
    `x-sporely-client-version`. A version listed in the server's write-block
    table is refused with `sporely_upgrade_required`.

### Temporary obsolete-desktop brake

<!-- obsolete-desktop-brake:begin -->
Every desktop released before per-record sync keys resolves its cloud writes
through the shared `desktop_id` reverse link, so two installations on one
account can silently overwrite each other's cloud observations. Until a
desktop that uses sync keys ships, the server refuses these desktops' cloud
writes.

- Who is refused: a request whose lower-cased `User-Agent` starts with
  `python-requests/` (the default every released desktop sends) and that has
  no `x-sporely-sync-identity: 2` header. In the database the request must
  also come through the Data API with an `authenticated` or `anon` JWT; the
  media worker's upload routes accept only `authenticated` JWTs. Web,
  Android, `service_role` and other server roles, migrations, cron and direct
  SQL sessions are not refused.
- Database: every INSERT, UPDATE and DELETE, including writes made inside
  RPCs, on `observations`, `observation_images`, `spore_measurements`,
  `spore_measurement_mosaics`, `spore_measurement_mosaic_tiles`,
  `observation_spore_summaries` and `observation_reference_uses` is refused
  with SQLSTATE `P0001` and HINT `sporely_upgrade_required`, which PostgREST
  returns as HTTP 400. Trigger: `trg_000_sync_brake`, function
  `private.sync_brake_guard()`, migration `20261015090000`.
- Media worker: every non-read method (PUT, DELETE and any other method
  except GET, HEAD and OPTIONS) under `/upload/` is refused with HTTP 426,
  header `X-Sporely-Error-Code: sporely_upgrade_required` and body
  `{"error":"sporely_upgrade_required", ...}`, before authentication, storage
  access or quota accounting. Its `/healthz` reports
  `obsoleteDesktopBrake: true` while the guard is deployed.
- Effect: reads are unaffected; refused desktops can still sign in, download
  and pull. A refused write changes nothing in the cloud. The desktop keeps
  the row local (new) or dirty (edited), keeps its photos and credentials,
  and uploads the pending work once it is updated to a desktop that is not
  refused.
- Removal: only by the sync-key cutover migration, in the same transaction
  that installs the permanent identity gate, with the worker guard removed in
  the matching worker release. Never as a rollback: removing either half
  early re-enables silent overwrites or media deletion ahead of a refused row
  delete.
- Not an authorization boundary: any caller can choose its User-Agent and
  headers. The brake holds back honest old clients; row-level security and
  the existing guards remain the authorization layer.
<!-- obsolete-desktop-brake:end -->

## Per-record sync keys (`sync_key`)

`sync_key` is a random uuid minted locally before the first upload. It is
immutable for every role, unique per owner, and recovers only the creating
database's own rows. `desktop_id` is retired as an identity: clients must not
send it, and the server refuses it on rows that have a key.

This section is the identity contract for `observations`,
`observation_images` and `spore_measurements`. It supersedes every
`desktop_id`-based identity rule elsewhere in this document: the reverse-link
lookups in rules 21–23, "First upload" finding a row by `desktop_id`, and the
`desktop_id` match in "Lost local `cloud_id` — identity repair". Rules 12, 20,
21, 23, 26, 29 and 30 above state its summary.

### Server

Migration `20261013210000_sync_key_identity.sql`:

- `sync_key uuid NULL` on the three tables, with no backfill. Rows created
  before sync keys keep NULL and can never be given a key.
- Per-owner partial unique indexes `observations_user_sync_key_uidx`,
  `observation_images_user_sync_key_uidx` and
  `spore_measurements_user_sync_key_uidx` on `(user_id, sync_key) WHERE
  sync_key IS NOT NULL`. Another owner may use the same key value; there is no
  cross-tenant 409.
- Guard `public._sync_identity_guard()` (BEFORE INSERT OR UPDATE, sorting last
  among BEFORE triggers):
  - all roles: `sync_key` never changes on UPDATE, in any direction;
  - every caller except `postgres`, `service_role` and `supabase_admin`: a row
    carrying both `sync_key` and `desktop_id` is refused on INSERT and UPDATE.
- `sync_key` never appears in non-owner views or public RPC results.

### Refusals

| Answer | Meaning | Client action |
| --- | --- | --- |
| `P0001`, hint `sporely_sync_identity_refused` | the write would change a key or put `desktop_id` on a keyed row | stop the upload phase (see the state machine) |
| `P0001`, hint `sporely_upgrade_required` | this client version is blocked from writing rows | stop the upload phase (see the state machine) |
| media worker HTTP `426` with `X-Sporely-Error-Code: sporely_upgrade_required` | this client version is blocked from media writes | stop the upload phase (see the state machine) |

Refusals are always `P0001` (HTTP 400), never `42501`/403: released desktops
v0.8.13 and v0.9.1 treat 403 as a sign-in failure. Refusal text is fixed. It
never contains row values, any auth word (`unauthorized`, `not logged in`,
`jwt`, `token`, `session expired`, `authentication failed`, `invalid_grant`,
`pgrst301`/`303`, `captcha_failed`) or any transient word (`timeout`,
`unavailable`, `schema cache`).

### Desktop write stop

The desktop sends `x-sporely-sync-identity: 2` and
`x-sporely-client-version: <app version>` on every Data API and media-worker
request. Migration `20261014120000_sync_client_write_block.sql` adds the
owner-only table `private.sync_client_write_block(client_version, reason,
created_at)`, created empty, and a BEFORE INSERT/UPDATE/DELETE row trigger on
`observations`, `observation_images`, `spore_measurements`,
`spore_measurement_mosaics`, `spore_measurement_mosaic_tiles`,
`observation_spore_summaries` and `observation_reference_uses`.

- When `x-sporely-sync-identity` is present and `x-sporely-client-version` is
  listed in the table, the write is refused with `P0001`, hint
  `sporely_upgrade_required`, and the message "This version of Sporely Desktop
  is blocked from uploading. Install the latest version from sporely.no.
  Nothing was changed in the cloud."
- The check keys only on the request headers, never on the database role.
  Requests without the identity header are never affected: web, Android,
  released desktops, Edge Functions, migrations and plain SQL sessions.
- With an empty table nothing is blocked. Writes made inside RPCs are covered
  too, because the request's headers stay visible inside the function.
- Limit (owner-accepted 2026-10-17; Codex security review of `29b22d3`:
  CHANGES REQUESTED): media-worker requests are **not** blocked by this table.
  A blocked build can still upload **and delete** media objects. Uploads cost
  orphan bytes at worst, because rows are written first. Deletes are worse:
  the desktop's observation delete removes the media first and then the rows,
  so a blocked build can delete the media, have its row deletion refused, and
  leave live cloud rows that reference missing media (broken images). The
  write stop is therefore **not** a safe complete stop on its own. Before a
  version is listed, every installation running it must be stopped or
  disconnected (runbook, "Emergency: activating the desktop write stop"). If
  that cannot be ensured, worker-side enforcement of the same block is
  required first; it is a planned later improvement, not part of this
  release.

Web and Android never send `desktop_id`, and never send the desktop identity
or version headers.

### Per-row state machine

For observations, images and measurements. A child waits for its parent's
committed `cloud_id`.

| State | Event | Action | Next |
| --- | --- | --- | --- |
| L0 (key, no `cloud_id`) | parent has no `cloud_id` | defer | L0 |
| L0 | POST with `sync_key` → 201 | commit `cloud_id` | L2 |
| L0 | `23505` naming the table's `*_user_sync_key_uidx` | GET by key and owner; parent check; tombstone → existing deletion/restore flow; content equal → link silently; content differs → sync conflict, never PATCH | L2 or conflict |
| L0 | `23505` on any other constraint, `23503`, `42501`, any other 4xx | plain error; row stays dirty | L0 |
| L0 | timeout, network error, crash | nothing; the retry repeats the same POST (observations of the D2 web queue and the D3 desktop: never repeated; look the row up by owner and key, link what is found, and with nothing found leave it unlinked as create uncertain; see "Web observation writes through `save_observation` (D2)" and "Create marker (desktop)") | L0 |
| L0 or L2 | `P0001` with hint `sporely_upgrade_required` or `sporely_sync_identity_refused`, or a media 426 with `X-Sporely-Error-Code: sporely_upgrade_required` | stop the upload phase for this run; keep rows dirty and downloads working; persistent banner "This version of Sporely can no longer upload. Please install the latest version."; log it as a server/client mismatch | unchanged |
| L2 (`cloud_id`) | edit | verify `cloud_id`; PATCH by id (an observation from the D3 desktop and the D2 web: `save_observation` by id); never send `sync_key` or `desktop_id` | L2 |

No POST without a committed local key. A cloud-linked row with a NULL key is
never POSTed, only written by verified `cloud_id`.

### Adoption and ownership

- Adoption takes the fetched row as the base snapshot.
- Parent check: an image's `observation_id` must equal its local parent
  observation's `cloud_id`, and a measurement's `image_id` its local parent
  image's `cloud_id`. Otherwise it is an identity conflict: no re-parenting,
  and the row stays dirty.
- An adopted image reuses the adopted row's reserved `storage_path`. If its
  bytes were never confirmed, the retry uploads to that same key.
- The client matches the constraint name, not only SQLSTATE `23505`: the
  legacy `UNIQUE(desktop_id, user_id)` collision is also `23505`.
- An image moved to another observation is a new cloud row with a fresh key.
  The old cloud image is tombstoned, because cloud `observation_id` is
  immutable.
- Pull matches by cloud `id`, else by a `sync_key` equal to a local key, never
  by integer. Conflict detail pairs child rows by cloud id, then by key.

### Cloud not ready

Before uploading, the desktop probes `select=sync_key&limit=0`. If the column
is missing, it blocks uploads with "cloud not ready", and pull keeps working.

The redesigned desktop (sync redesign R1) also requires D6 option B (child
`row_version` and `get_observation_child_inventory`, below). Every entry point
that reads or writes child rows (sync, Download from Cloud, conflict
resolution, media download) first makes one probe,
cached per client: `get_observation_child_inventory(0)`, which answers NULL.
A server that proves the function missing (PGRST202) refuses the whole run
before anything is read or written beyond the account-binding check, with
"Sporely Cloud is not ready for this version yet: syncing photos and
measurements needs a cloud update. Nothing was synced; your local data is
unchanged." Observation fields do not sync either in that state: the child
reads select `row_version` and have no fallback. Any other probe failure
fails the run like any read.

### One-time legacy recovery

An older desktop may have created a cloud row and crashed before storing its
`cloud_id`. Rows that existed before the upgrade and were never confirmed in
the cloud carry a one-time local marker. Before such a row's first POST, the
desktop makes one read-only lookup for same-owner rows with `sync_key IS NULL`
and `desktop_id` equal to the local id (for images and measurements, also
restricted to the already-linked parent):

- exactly one match whose uploaded content equals the local row: link it
  locally; no cloud write;
- any other outcome: clear the marker and POST as a new keyed row, reporting
  "possible duplicate of an earlier upload" in the sync summary.

A row found this way is never PATCHed and never deleted. The worst case is a
visible duplicate, never an overwrite.

### Rollback

No rollback ever restores `desktop_id` links.

## Normalized reference graph

The owner graph is ordered work → taxon treatment → measurement set →
observation reference use for live mutations and in reverse for tombstones.
All four owner feeds must be completely and successfully paginated and staged
before pull applies any row. Missing dependencies block the affected child;
feed absence alone never proves deletion. Pull advances table cursors only
after the complete staged graph is free of unresolved blocks and conflicts.
When an entity has a pending local tombstone, its remote live row is compared
with the tombstone's saved baseline even if its local parent was deleted in
the same batch. This does not recreate the entity. Account checks and remote
edit conflicts still apply; ordinary live rows still require live dependencies.

Every mutation uses the stable UUID and compare-and-set `row_version`. First
use creation alone uses `historical_import`; acknowledged updates, explicit
snapshot refresh, successor adoption, restores, and deletion use `current`.
Transport failure retries the identical UUID, payload, and expected token.
`created`, `updated`, and `no_change` persist the returned authoritative
baseline; CAS conflict persists review state and does not overwrite local
intent. An unknown create is resolved by a complete owner read before retry.
A library tombstone payload is `{id, deleted: true}` plus the row's unchanged
parent identity (`reference_work_id` for a treatment, `taxon_treatment_id`
for a measurement set): the server's sync RPCs check the named parent before
the tombstone branch and answer `invalid_parent` without it. Works have no
parent.
For new measurement-set mutations, absent `raw_points_json` is omitted from
the RPC payload rather than encoded as JSON `null`: the Stage 3 insert uses the
JSONB `->` operator and the table accepts only SQL `NULL` or a JSON array.
Genuine point arrays, including an empty array, are transmitted unchanged;
acknowledged updates retain explicit JSON `null` so an existing array can be
cleared through `jsonb_populate_record`.

Measurement sets carry the measurement-content extension
(`measurement_details_json`, `q_core_min`, `q_core_max`; contract
`docs/reference-data/measurement-content-contract.md`, section 9). Every
measurement-set mutation payload sends all three keys, JSON `null` included;
the adapter never strips them, because key presence is how a request
acknowledges the contract. On the server, a request that omits the keys may
still create a legacy row, retry unchanged, delete or restore, but any other
change to a row whose extension is non-NULL, and any successor of such a row,
is rejected with `invalid_payload`; a payload carrying some but not all keys is
rejected everywhere. Every content change is validated row-level (finite
positive values, ordered pairs, details structure and the 4096-byte limit).
The server accepts only a details `schema_version` it knows — `{1}` at this
deployment — and refuses any other with `invalid_payload` rather than storing
it opaquely, because `private.public_reference_snapshot` forwards
`measurement_details` verbatim to the reader RPCs granted to `anon`. Opaque
acceptance of a future version is a desktop-side rule for content that already
came from a trusted server, not a server rule; a later version is enabled by
extending that set together with its structural rules. Owner reads and RPC rows
return the three columns, so a pre-extension server's rows are rejected by the
desktop as missing canonical fields, and a stored baseline that predates the
extension is read with the three keys as `null`. Pull reconciliation treats the
26 scientific-content fields of a measurement set as one conflict group:
concurrent edits inside the group conflict unless the complete resulting
content is identical, while `notes` keeps per-field merging.

Observation-reference snapshots have two supported versions (contract section
7). Version 2 is version 1 with `schema_version: 2`, `q_core_min`/`q_core_max`
inside the numeric-only `measurements` mapping (17 keys) and one new top-level
`measurement_details` key holding the decoded details object or `null`; the
whole snapshot stays within 65536 bytes and the details object within 4096
bytes of its canonical encoding. The emit rule follows the row, not a setting:
a legacy-only measurement set still produces its exact version-1 snapshot and
an enhanced one produces version 2. `private.reference_canonical_snapshot` and
the desktop builder apply the same rule, so the attachment RPC's equality with
the canonical snapshot keeps rejecting a version-1 projection of an enhanced
row. Readers ship before writers: the desktop use feed, the curated and
portable validators and `private.reference_snapshot_valid` accept both
versions through version-keyed exact key sets, and any other version is
refused loudly rather than read as version 1.
`private.public_reference_snapshot` preserves the extension instead of
rebuilding `measurements` without it, and the curated publication CHECK and
public curated reader accept `1` or `2`. Comparison is by version-aware
semantic projection: `schema_version` and `reference_revision` are dropped, a
missing extension equals an explicitly null one, real statistics are a genuine
difference, and an unsupported version is never projectable, so it is never
equal to anything. Nothing rewrites or enriches a historical snapshot;
replacement evidence goes through explicit refresh or successor adoption.
Full L/W/Q editing, v2 attachment and bundle export are enabled together for
the single-user desktop. Migration `20261026180718_activate_reference_reported_statistics`
activates the existing validators/builders at the current schema head and retires
`private.reference_creation_blocked_by_older_client`. The pinned September
migration remains excluded from deployment; its history is not repaired or
retimed. Stale device records cannot block a capable request. Version-aware
owner/public reads, format validation, ownership, CAS and RLS remain enforced.

Shared-reference contributions use the same canonical v2 snapshot builder.
The deployed public-read wrappers negotiate accepted versions and preserve
full v2 content for capable readers; unknown snapshot/details versions are
rejected. Sharing requires no separate client-population rollout decision.

Observation-use pull imports the frozen `snapshot_json` exactly as stored.
Three-way reconciliation may automatically combine only disjoint role/note
edits. Identity, measurement-set, selected-time, revision, or snapshot
divergence remains an explicit conflict. Local observation deletion commits
child tombstones before requesting remote parent deletion. If that request
fails, tombstones remain retryable child-first; if it succeeds, the parent
acknowledgement resolves them without another child write.

Production orchestration runs normalized-reference reconciliation only after
the legacy observation pull has established observation cloud identities.
Normal sync reads the four complete owner feeds, reconciles them, then executes
the deterministic CAS plan. Download from Cloud passes the fail-closed
pull-only client into the same facade and returns immediately after the four
reads and local reconciliation; it must issue no reference or legacy writer
call, complete with `cloud_writes_completed == 0`, and leave
`blocked_write_attempts` empty.

The coordinator reports normalized-reference outcomes under `reference_sync`
with separate `pushed`, `pulled`, `errors`, `retryable_errors`,
`terminal_errors`, `conflicts`, and `blocked` fields. Existing top-level
observation/calibration counts do not absorb reference counts. Reference
errors, conflicts, and dependency blocks are also surfaced through the
existing top-level error channel. Typed errors and blocked outcomes retain the
RPC domain status (for example, `invalid_payload` or `invalid_parent`).

### Client capability (Stage M, sporely-web `20261002120000`)

Direct table reads of `reference_measurement_sets`,
`observation_reference_uses` and `reference_curated_forks` are the v1-only
legacy feed: the server withholds enhanced content and everything that
depends on it from them. The desktop therefore reads those three owner feeds
only through `list_reference_library_feed(p_entity, p_client_capabilities,
p_after_updated_at, p_after_id, p_limit)` with entities `measurement_set`,
`observation_use` and `curated_fork` (works and treatments keep their table
reads; they are never withheld). Every pull is a full pull: the first page
has no cursor, `next_cursor` pages only within that pull, and no persisted
cursor (including `reference_cloud_pull_cursors`) ever seeds `p_after_*`.
Rows are projected to the same column set the table select returned, so
reconciliation inputs are unchanged; deleted rows are part of the feed, so
tombstones still arrive. A non-`ok` status, a malformed page, a missing
column or a non-advancing cursor fails the whole pull (`rate_limited` as
retryable); a partial feed is never returned.

`p_client_capabilities` is
`{"reference_snapshot_versions":[1,2],"device_id":<uuid>,"client":"desktop_app","app_version":<APP_VERSION>}`.
Version 2 is declared only while the use-feed stager, the measurement-set
feed stager and the public envelope normalizer all accept it
(`declared_snapshot_versions`). Full measurement editing, attachment and
bundle export are active in the single-user desktop. The device id is a uuid4
generated once per profile and stored in the profile's `app_settings.json`
(`reference_client_device_id`); a missing, malformed or nil value is
replaced. Both `sync_reference_measurement_set` and
`sync_observation_reference_use` send it as the trailing parameter; other
reference writes take none. A bidirectional sync calls
`record_reference_client_capabilities` once per app session and account
before its first reference push; failure is logged and retried at the next
sync, never blocking. Download from Cloud never reports (the method is on the
pull-only block list; the feed RPC is on the read allowlist).

`requires_newer_client` retains the format-safety hold: the local change
stays pending and is never downgraded. The cloud migration
`20261026180718_activate_reference_reported_statistics` retires the
population-based `older_client_active` creation hold. Historical local
markers for that status no longer suppress a retry. Stale devices and the
30-day window are not prerequisites for this single-user app. Per-request
version validation, ownership, RLS, account binding and CAS remain enforced.

Public reads `search_public_reference_contributions_v2` and
`get_public_reference_contribution_v2` pass
`p_accept_snapshot_versions` = the declared versions. An item stamped
`measurement_details_omitted: true` (a v2 item projected to v1 for a
non-accepting caller) is tolerated and flagged on the bundle, shown with a
note and a disabled copy action, and never copied into the personal
library. Frozen provenance (cloud fork pull, portable import, bundle import)
rejects the marker. An unreadable or duplicate
item is skipped and logged rather than failing the whole page.

## Owner-private curated fork provenance

Stage 6k stores an immutable owner-only mapping from exact curated catalogue
identity `(curated_measurement_set_id, bundle_revision)` to a fresh personal
work → treatment → measurement-set graph. The mapping also records the exact
positive taxonomy-v3 assignment and the desktop fingerprint of the validated
frozen public envelope. The authenticated `sync_reference_curated_fork` RPC
derives ownership from `auth.uid()`, validates the immutable publication/taxon
assignment and same-owner graph, and treats an identical retry as `no_change`;
any disagreement is a conflict. Direct writes are denied and owner SELECT is
RLS-scoped. Curated IDs are never attached to observations and the mapping is
never part of a public projection.

Desktop sync pushes this mapping only after the three personal graph parents
have converged. Pull applies it only after that graph has reconciled and
reconstructs the local frozen envelope through the exact public revision read.
Same-revision replay is a no-op, disagreement is a conflict, a newer revision
is a separate mapping, and neither path rewrites an edited fork or an
observation snapshot. The desktop reads the owner feed through
`list_reference_library_feed` (entity `curated_fork`, see "Client
capability"). Download from Cloud may read this owner feed and the exact
public bundle, but its provenance writer remains blocked.

The owner feed is a complete, deterministically paginated collection. Desktop
reconciliation accepts up to 10,000 mappings and 64 MiB of encoded response
data per account; exceeding either bound fails the complete read without
returning a partial collection. There is no smaller undocumented 100-row
transport cap from which absence could be inferred.

## Storage of desired cloud image-byte state

Local SQLite is authoritative:

- `images.cloud_id` — the current cloud identity link (if any).
- `image_tombstones` — durable explicit-deletion intent.
- `settings["sporely_cloud_image_storage_excluded_ids_<obs>"]` — the per-observation set of local image ids the user has excluded from Sporely Cloud image storage.
- `settings["sporely_cloud_image_storage_intent_ids_<obs>"]` — the per-observation storage-intent ledger. Only membership in this ledger proves an explicit decision (excluded or desired) exists for that image. Absence from the excluded set alone proves nothing — it may mean "explicitly desired" or "never decided." The observation-level init sentinel is retired; late-imported microscope frames must not inherit a stale "already initialized" flag.
- `settings["sporely_cloud_image_promotion_pending_<obs>_<img>"]` — a local pending marker written *before* the anchor-promotion reservation PATCH. Its presence together with a non-NULL remote `storage_path` marks the Worker key as UNCONFIRMED (reserved but not yet proven to hold bytes) and must not be trusted as proof of bytes.
- `settings["sporely_cloud_image_original_pending_<obs>_<img>"]` — the same for a full-resolution original: the key written locally *before* it is bound to `original_storage_path`, cleared when the upload is confirmed. The Worker accepts an original only at the key its row names, so the key is on the row before the object is stored; while the two are equal the original is still owed. Before it is sent again its key is looked up in storage: a stored original is confirmed, never written over.

The canonical byte-storage predicate is `cloud_image_bytes_desired(observation_id, image_id)`:

- returns `False` when `image_id` is in the excluded set for that observation;
- returns `True` otherwise;
- concerns bytes only — anchor lifecycle for measurements is separately governed by the metadata-only microscope anchor helper.

Defaults for an image with no ledger decision yet (seeded by `_ensure_cloud_image_storage_intent_initialized`): a tombstoned image is excluded; a field photo is desired; a microscope photo is excluded (unchecked) unless it is cloud-identified, not a registered metadata-only anchor and not tombstoned, in which case it stays desired (legacy inference: its bytes or selection already exist). No microscope photo is picked per magnification group (the one-per-objective keeper was removed on 2026-11-15). A pre-existing exclusion is never cleared by seeding, and a ledger decision is never rewritten. Decisions are kept per observation, so moving an image to another observation moves its recorded decision with it (`carry_cloud_image_storage_intent`); an image with none stays undecided.

### Anchor promotion (metadata-only → byte-backed)

A linked metadata-only anchor (valid `cloud_id`, remote `storage_path` NULL) whose bytes become desired is promoted on its existing row rather than by creating a new row:

- The Worker media key is reserved via an owner-scoped conditional PATCH with filter `storage_path=is.null` — writing a candidate key only when the remote row is still NULL. The write is guarded by the local pending marker written *before* the PATCH.
- On successful reservation the upload proceeds; the marker is cleared last, once the upload is confirmed and the photo is recorded as byte-backed here.
- A promotion with a live marker whose bytes are no longer wanted (the photo was unchecked) is undone by the next push, with or without media: both objects are removed and the row is demoted to the file-less anchor, whether or not measurements still need the row (`anchors.release_unwanted_promotion`).
- On upload failure the R2 objects are removed; only when that is confirmed is the key released (otherwise the reservation and the marker stay for the next sync) via a second owner-scoped conditional PATCH with filter `storage_path=eq.<exact reserved key>`, so a competing writer's key is never clobbered.
- A non-NULL `storage_path` combined with a live promotion-pending marker means UNCONFIRMED and must not be treated as bytes present. Once the marker is cleared, `storage_path` is authoritative again.

Every photo object (full, thumbnail, original) is sent through `SporelyCloudClient._photo_upload_worker`, which runs the one byte check as the last step of the request, after the bytes are hashed (`image_push.require_photo_bytes_allowed`): the predicate (`CloudImageBytesNotDesiredError` when it returns `False`), the photo's row and binding, its review lock and the privacy hold (`ChildOpHeld`). Operator recovery tools opt in by passing `recovery_authorized=True` (the app's own incident recovery tool was deleted in the redesign's S2).

## Ownership boundary

| Information | Desired ownership |
| --- | --- |
| Observation identity, taxonomy, notes, habitat, location, privacy, and draft state | Shared |
| Image metadata, type, order, microscope context, calibration link, crop, and scale | Shared |
| Desktop paths, import state, watch folders, caches, and UI state | Desktop/device only |
| High-quality local originals | Desktop-owned; optional companion upload |
| Web-friendly image copies | Cloud files (`R2 objects`) |
| Spore measurements and calibration identity/data | Shared |
| Social graph, social comments, reports, blocks, billing, moderation | Cloud/web only |
| Thumbnails, plots, mosaics, and crops | Rebuildable unless deliberately persisted |

### Desktop account binding

A desktop profile stores the account its database syncs with as
`linked_cloud_user_id` in the profile's app settings, not in the database. A
linked database refuses every other account (`AccountMismatchError`). An
unlinked database binds on its first sign-in or sync only when it holds no
observations with a `cloud_id`, or when the signed-in account owns every one
of up to 50 of those observations, most recently synced first; a sampled
`cloud_id` that is not a valid observation id refuses the link. Otherwise
the desktop refuses the account and saves no link; a refused sign-in also saves
no credentials. A copied or
restored database therefore cannot adopt whichever account a browser sign-in
happens to use. If the ownership lookup fails, the desktop does not link. To
move a database to a new account, use Reset Cloud Sync, which clears the link
and every local `cloud_id`.

Because the link belongs to the profile, switching the profile to another
database folder clears it (`forget_linked_cloud_user_id`), and the next sync
applies the first-link check to the newly opened database. Moving the same
database file to a new folder keeps the link.

A token refresh never overwrites a session written while its request was in
flight. Every session write (sign-in, a saved refresh, sign-out) starts a new
session generation, and a refresh saves its rotated tokens only if the
generation has not changed since it read the stored session. After a sign-out
or a sign-in to another account the refreshing client stops; a newer session of
the same account is adopted instead of overwritten. A client loaded from the
stored session before a sign-out never refreshes afterwards: with no stored
session, the profile is signed out. A fresh sign-in whose credentials are not
saved yet may still refresh. Loading a client from a stored refresh token alone
refreshes under the same lock as every other refresh, so two loaders never
spend one refresh token: a loader that waited loads the session written
meanwhile instead.

## Keep image decisions explicit

The Observations and Measure gallery checkbox represents the desired Sporely Cloud state only:

- checked means the image should have a cloud copy;
- unchecked means it should not have a cloud copy;
- the cloud badge reports actual state: uploaded, delete pending, or absent.

**External publication follows the cloud selection** (desktop, 2026-11-15). Artsobservasjoner and iNaturalist get the photos the gallery checkbox keeps in Sporely Cloud: desktop publishing reads `cloud_image_bytes_desired` (after the per-image intent ledger is initialized), including photos added later to an already published Artsobservasjoner observation, which upload only once checked. Publishing reads the cloud selection and never changes a recorded decision: like the gallery and sync, it may first record the default for an image that has none yet (the per-image intent ledger), and nothing in an external-publication run creates cloud deletion intent. The older publication-only key `artsobs_publish_excluded_image_ids_<obs>` is no longer read by publishing; it stays publication-only and never drives cloud storage. Ordinary upload filtering, a missing prepared file, or a failed external upload must never be reinterpreted as cloud deletion intent.

Canonical desktop image states are `NONE`, `UPLOADED`, `DELETE_PENDING`, and `DELETED`. A retained `cloud_id` with a synced tombstone is `DELETED`, not `UPLOADED`.

## Version-checked observation saves (`save_observation`, sync-integrity D1)

**Status (D4a, 2026-12-17).** Keep the columns apart: what the server can
do is not what every client does. This table states the production state
after D4a, the server and web/Android release of the sync-integrity rollout
(owner decision 2026-12-17: D4 is split into D4a, server and web/Android,
and a later desktop release). D4a is owner-gated, one approved operation at
a time; until its server step has run in production, the server column
reads "implemented, not deployed".

| | Server (after D4a) | Desktop v1.0.1 (released; stays in use after D4a) | Web and Android (D2, released by D4a) | Desktop D3 (pending a later desktop release) |
|---|---|---|---|---|
| `observations.row_version` | deployed by D4a (sporely-web `20261214120000`) | never reads it; the trigger moves it on every content change v1.0.1 writes | reads it on every observation it edits | reads it on every observation read |
| `public.save_observation(p_observation_id, p_expected_row_version, p_mutation_id, p_changes, p_identity, p_location)` | deployed by D4a | never calls it | every find-detail save that changes something, the AI selection, a map pick, and the queue's creation phase 2 | push of a linked observation's own fields; creation phase 2 |
| `public.settle_save_attempt(p_observation_id, p_mutation_id)` | deployed by D4a | never calls it | a find-detail save or a queue phase 2 left with an unknown outcome, before the next save of that observation | unknown outcomes |
| `public.get_active_taxonomy_release()` | deployed by D4a | not used | not used | used |
| Hourly receipt-image purge and its admin warnings (`20261214130000`) | deployed by D4a | not client-visible | not client-visible | not client-visible |
| Direct observation PATCH/POST and the identification and location RPCs described elsewhere in this contract | unchanged, still granted until D5 | **yes**: every write | only the creation INSERT, the observation DELETE and the lead-image cover keys (not versioned) | only the creation INSERT, the deletion and the cover keys |

Clients keep the direct-write contract until they move: the web and Android
moved in D2 (released by D4a); the desktop moves in D3, which is not part of
D4a. Direct writes stay allowed until D5 (owner-gated enforcement), and D5
must wait until desktop v1.0.1 is no longer in use: revoking them would stop
every v1.0.1 upload. A client may call the RPC only against a server that
has it.

**Release state after D4a.** Everywhere in this document, text marked D3
(or "the D3 desktop") specifies the pending desktop release; so do the
sections marked B2 and C1, which are on sporely-py `main` and ship with that
release. No released desktop does any of it. Desktop v1.0.1 follows the text
marked "released desktop", and the text marked "released client" where that
text names a desktop mechanism (the identification rule above is the
exception it states). Where a rule states only
the D3 behaviour, v1.0.1 keeps the pre-D3 mechanism that "Removed (audit
§8)" below lists: the whole-observation PATCH of a linked observation and
the read-back that baselines it, the name in that PATCH followed by the
identity RPC pair, the location RPC, the conflict plan's field withholding
and final read, and the AI and Red List gap-fill. The desktop sections are
expected to change with the desktop redesign (owner direction 2026-12-17)
before that release. The synchronization risks that remain while v1.0.1 is
in use, with their severity, mitigation and closing step, are listed in
sporely-web `docs/deployments/2026-12-17-sync-integrity-d4a-rollout.md`,
"Synchronization risks while desktop v1.0.1 remains in use". In short:
- a v1.0.1 write carries no version, so it is last-writer-wins against a
  web or Android save that lands between its read and its PATCH (audit
  finding D1), and it baselines from a read after the write (D2); the D2
  web and Android notice the newer version, and a save of theirs from a
  stale version is a `conflict`, not an overwrite of the desktop's
  versioned fields, but the desktop can overwrite them;
- v1.0.1 has no receipts and no attempt record: a lost answer is resent
  (a creation by the same POST, adopted by `sync_key` on `23505`);
- v1.0.1's name and identity are two writes (W2), and a privacy narrowing
  waits behind an open conflict review except in Case F (P1);
- photos and measurements are not versioned for any client until D6.
The normative text is sporely-py
`docs/plans/active/2026-12-14-d0-save-observation-contract.md` (D0,
revision 4.1); the rules below are its client-visible summary.

- **`row_version`** is server-owned. It is 1 on insert and moves on every
  content change by any writer, including the direct writes above. A client
  never sends it as a value; it sends the version it edited as
  `p_expected_row_version`.
- **One outstanding save per observation.** Every attempt has a fresh random
  `p_mutation_id`. A resend of the same attempt reuses the id with an
  identical payload; a different payload under an id already decided is
  refused (`22023`, `mutation_id_reused`). An id abandoned by
  `settle_save_attempt` answers its `abandoned` receipt to any valid
  payload for the same observation; under another observation it is
  refused.
- **Answers** (`status`): `updated`, `no_change` and `conflict` carry the
  complete current row; `refused` is an identity refusal with no fallback;
  `replay` repeats the receipt of an id already decided; `rate_limited` is
  HTTP 429 with `Retry-After`, `retry_after_seconds` and
  `reason ∈ {taxon_rate, save_budget}`. `conflict` and `rate_limited`
  change no observation content and record no receipt. Bookkeeping may
  still be written: a first save can create the owner's empty budget row
  before its version check, and the taxon-rate guard counts its bucket on
  a 429.
- **Budget.** 600 receipts per owner per hour (`updated`, `no_change`,
  `refused`, and the `abandoned` marker `settle_save_attempt` records, which
  can itself be answered with a 429). The budget is per owner, not per observation: a bulk sync that
  meets `save_budget` pauses every save for that owner until
  `retry_after_seconds` has passed, keeps the remaining edits pending (not
  failed, not in conflict), persists the next-eligible time, and resumes.
  It never retries in a tight loop and never treats a 429 as a conflict.
- **Unknown outcome.** After a lost answer the client may resend the
  identical request (same id, same payload) at most 3 times, while the
  attempt is younger than its deadline and is still the user's current
  intent for every field it carries. Otherwise (retries used up, unknown
  age, or the user changed one of those fields since) it never resends the
  payload: it calls `settle_save_attempt`, which returns the receipt or
  records `abandoned` so that a late delivery writes nothing, and sends any
  edit still due as a new attempt with a fresh id (D0 §3.4, §3.6).
- **Receipts.** The minimal receipt lives as long as its observation and is
  removed with it or with the account. An `updated` receipt stores the
  acknowledged row image unless the image exceeds 64 KiB or the owner's
  8 MiB image budget (then it has none from the start); a `no_change`
  receipt never has one. A stored image is served for at most 30 days, then
  cleared by the hourly purge. Backups keep a cleared image for as long as
  the backup itself is kept.

### The desktop on `save_observation` (D3, pending a later desktop release)

The desktop build of sporely-py D3 (not released, and not part of D4a; it
ships in a later desktop release, never before D4a has deployed the server,
and its text below may change with the desktop redesign before then) writes
a linked observation's own fields only through `save_observation`. Desktop
v1.0.1 does none of this (see "Release state after D4a" above). Child rows (images, measurements) keep their
direct writes and their own baselines until D6.

- **One save per observation and sync**, carrying only the units the user
  changed against the baseline: scalar inputs in `p_changes`, the identity
  as one `p_identity` operation, the point and country as one
  `p_location` operation. `species_guess`, `region_id`, `row_version` and
  server-owned columns are never sent. A taxon replacement carries the
  assessment (the user's, or an explicit clear). Naming the Sporely concept
  of a taxon the cloud holds only by its provider id or name is no
  replacement: under the same genus and species the cloud's assessment is
  restated, and a cloud provider tuple the installed release resolves to
  that concept is restated instead of the desktop's own. A `clear` that would drop a
  concept the cloud holds is sent only when the baseline proves the
  desktop's own Sporely selection and the name changed since; otherwise the
  identity is not sent. After a `refused` identity the rest is sent at the
  same expected version, and the name alone (a `clear` with the name) only
  where the cloud holds no concept. A local provider tuple stored without a
  raw value is sent with `raw_external_id` equal to its `external_id` (the
  local projection's fill; D0 §4.5 says the raw value is never filled for
  sending: open).
- **Attempt record.** Before dispatch the desktop persists the attempt (id,
  request, expected version, the classified read, each unit's decision and
  its local projection) on the observation's baseline row. A transport
  failure, `40P01` or `40001` resends the identical request, at most 3
  times; then the sync stops as for any outage and the next sync settles the
  id. A 429 is never slept on: `taxon_rate` (or a gateway 429) waits for
  that observation, `save_budget` pauses every save of the owner (persisted)
  while the other rows stay pending.
- **Acknowledgement.** The answer's row (or the receipt's image, or for a
  replayed `no_change` the classified read) is the baseline, applied unit by
  unit in the same local transaction that consumes the attempt. A replayed
  `updated` without an image uses the current row only while its version is
  the acknowledged one; if the row has moved on, each sent unit the cloud
  still holds as sent is baselined (a sent geography takes the cloud's
  region with it while the cloud point is still the one the save was sent
  for: a country change clears the region on the server), any
  other is reviewed, the baseline's
  version is left unknown and the newer row is never adopted wholesale (a
  unit a resolution left in review is dropped from the review here, and
  the next classification reopens it against its kept baseline).
  Within the acknowledgement, a unit the user edited during the save keeps
  its local value and stays pending; a cloud-only unit is applied locally
  only if the user did not edit it. No observation baseline is ever taken
  from a read after the write. While an attempt is outstanding no pull,
  Download from Cloud or other commit advances that observation's baseline.
- **Conflict.** A `conflict` answer is classified once more against its
  row; a change on both sides of one unit goes to review.
- **Creation.** The INSERT's own returned row is the first baseline. When
  the identity needs an operation (a proven concept or an external tuple),
  the INSERT carries neither the identity nor the assessment, and a versioned
  save at version 1 writes them (D0 §10). A keyed row exactly as the INSERT
  left it (version 1, identity and assessment empty) is adopted after a
  lost answer.
  **Create marker (desktop).** Before the INSERT is sent the desktop
  persists a frozen create marker (`observation_sync_create_markers`): the
  exact INSERT payload and, for a two-phase create, the phase-2 request with
  its mutation id. An INSERT whose outcome is unknown (no answer, a redirect,
  a gateway failure without a SQLSTATE, an unreadable answer) is never sent
  again by the shared HTTP helper or by any sync. Two definite answers prove
  the statement did not run and allow one resend: a 401 after a session
  refresh, and a target without the location-provenance columns (the
  marker's payload is first replaced by the one without the pair). After an
  unknown outcome, and on every sync while the marker is outstanding, the
  row is looked up by owner and `sync_key` and compared with the marker,
  never with the current local row:
  - one phase found as sent is adopted as settled;
  - two phases at version 1 as phase 1 left them are adopted, and phase 2 is
    delivered with the frozen id;
  - the phase-2 values present (under the identity comparator, the release
    fallback included): the link and the found row as its baseline are
    installed with the frozen id as an outstanding attempt to settle first.
    A later sync settles it (`settle_save_attempt`): `updated` or
    `no_change` rechecks that the returned row still holds the phase-2
    units and adopts it as settled (otherwise the identity is reviewed);
    `abandoned` drops the attempt and the row is classified like any other;
  - anything else is a review, unless the local row now holds exactly the
    found row (every create field, the location pair, and the identity as
    the classifier compares it: the same selected concept, whose cloud
    provider tuple is provenance; without a concept the same state, source,
    namespace and external id, so two different unresolved identities never
    converge; the raw value never decides), which is a convergence: linked
    and settled, with no phase 2.

  A marker frozen under another account is never judged under this one.
  The row is never PATCHed. Nothing found makes the create **uncertain**: the
  row stays unlinked and blocked (`sync_error_code = create_uncertain`) until
  the user chooses Upload again in the Sync log (a new INSERT with the same
  key) or a later lookup finds the row. A failed lookup decides nothing. The
  link ends the marker and hands phase 2 over as the row's attempt in one
  transaction; phase 2 runs automatically only against version 1, and a
  phase 2 never delivered is dropped unsent when the row moved or the user
  changed its units (with its units empty above version 1: an identity
  review no automatic save decides). A `23505` naming
  `observations_user_sync_key_uidx` proves the marker's own INSERT did not
  run: the marker is marked `keyed_copy` and the keyed row is adopted
  against the local row, as before the marker (rows created by older
  builds take the same path; after a failed lookup the next sync judges
  the copy the same way); that comparison checks the identity the same
  way (a local Sporely-namespace tuple of the cloud's concept is that
  concept).
  The review shows every difference of the unlinked row as
  a choice (without a baseline none is automatic). A resolution of such a
  review links the row to its keyed copy first; the link's baseline
  records the identity the create wrote (none), so a claim on each side is
  a conflict the chosen side or the preset decides (a preset never settles
  with the identities apart), and only the plan's own link is no drift
  (another link or a relink is); one resolution (plan or preset) per
  observation runs at a time. An adoption resolution leaves every
  difference it did not choose in review (the judged copy is no common
  base).
  While a row is unlinked under review, no automatic path touches it: the
  push sends nothing (an unlinked row links only when both copies hold the
  same), the pull applies and baselines nothing, the child repair passes
  wait, and the review keeps showing every difference as a choice (also a
  differing location pair and the unpaired media). The row is linked by the
  Apply of its resolution (to the shown keyed copy, its `sync_key` checked
  in the commit), which ends the create marker. A reviewed row whose
  copies no longer differ at all (statistics included) is acknowledged by
  the gate (nothing is left to decide). An undone link keeps the row's
  pending edits and reviews; a refusal ends only the marker its own
  request froze; a `keyed_copy` whose copy is gone is offered for Upload
  again. A resolution that fails before any write undoes
  the link in one immediate transaction, only while the row still holds
  that link and its review is still open, and keeps whatever marker the
  row holds under the new link generation; a push that read the row before never deletes a marker that
  belongs to the row as stored; a 23505 keeps the marker until a link ends
  it (a failed lookup decides nothing; an empty one keeps it `keyed_copy`),
  so the row is never sent a second INSERT. The one-time legacy recovery compares a keyless row with
  what the released desktop sent: an unresolved identity's name without
  its provider tuple, or a proven concept whose separate taxon RPC never
  ran (a never-updated row without identity, its names and assessment as
  sent), matches; a D3 phase one never does.
  Any other refusal ends the marker and is a plain error.
- **Pull.** A linked row is a candidate when its `row_version` differs from
  the baseline's (or either is unknown), or the child-change cursor names
  it. `updated_at` is no longer compared with the local `synced_at`.
- **Download from Cloud** never calls `save_observation` or
  `settle_save_attempt`; an outstanding attempt stays pending for the next
  sync that may write.
- **Against a server without D1** the sync fails at its first observation
  content read, which selects `row_version`, before any save; ID-only
  ownership and quota reads do not select it. Where the content read
  succeeds but the RPC is missing, the save fails as missing. Either way the
  desktop writes no observation content and never falls back to a PATCH.
- **The review rule** (owner decision 2026-12-17). No automatic path (the
  pull's apply, the push, the preflight, the gate's automatic plan, the
  child and image repairs, the tombstones, receipt recovery, replays)
  applies a value to, sends, or re-baselines a unit with an open review of
  any kind (unlinked copy, stale editor, field conflict, receipt, dependent,
  whole row); only the user's resolution ends a review, and since R4 it
  ends it at Apply (owner decision 2026-12-20, see "Conflict resolution as
  a local rebase"). It is enforced where every path goes through: the guarded sync
  commit (outside a resolution a baseline keeps each reviewed field's
  previous value, none is written for a whole-row review or without a
  previous baseline, reviewed intents stay, and no review ends), the
  apply of cloud observation values (reviewed fields are dropped), the
  save attempt record (an automatic save of a reviewed unit is refused;
  the privacy narrowing is its own scope), and the child gate (reviewed
  children, or a reviewed row, get no upload, patch, repair, tombstone or
  apply). Reviews name their units (the push preflight records the
  conflicting units, the guess on its own, media as images or
  measurements); every reviewed unit is a dialog choice; an unread
  review stays unread. A resend of a waiting save never sends a unit
  reviewed since (it is settled instead), and the send check counts the
  server's side effects (a sent identity replaces the assessment and
  derives the guess; a move clears the country). The child lock is per
  row (desktop sync redesign S4b): a photo's or measurement's own review, a
  collective `images` / `measurements` review, or `*`
  locks that row, and no longer the observation's save or its other child
  rows. It covers
  the pull's image apply, the post-push per-photo apply (`reconcile_child`), the measurement
  import and push, the derived jobs, the media materializer, the legacy
  publish-exclusion repair, the spore summary and
  the tombstones (a cloud photo deletion is recorded only once the review
  ends). Only the user's preset or plan runs as a resolution; the gate's
  plans do not, recompute no reviewed statistics and apply no reviewed
  measurement. A resolution ends only the reviews it decided (a review
  opened after the dialog read the comparison, one opened while it ran,
  and a reviewed unit it left undecided, stay, and keep their baselines);
  a privacy narrowing inside it ends none. A review stored by field name
  before the rule reads as its unit. A push the rule refuses reports the
  review. The no-baseline identity adoption never adopts over a unit
  with a pending local edit. A row under review whose copies hold the
  same in every field this desktop sends, the point's provenance, every
  child, statistic and stored precision (the region follows the country
  and is taken) is acknowledged by the gate through a resolution that
  refuses if anything changed since, also between its two reads of the
  cloud children (and the observation, read again after them); a row
  linked to identical copies by an automatic step keeps its review until
  then. **Review ids:** every review has an id that is never reused;
  re-recording a review with a new reason, a new read state or a new
  local value gives it a new id (a narrowing receipt recorded on it does
  not), and a review of one child row (`photo:<cloud id>`,
  `photo:local:<id>`, `measurement:…`) keeps its id when it follows its
  row's link or owner. A resolution captures, per observation, the ids
  of the reviews it shows (the dialog's plan: the ids its comparison
  read); every commit compares the row's reviews with that capture inside
  its own transaction. A review whose id the capture does not hold
  (opened or re-recorded since) is fresh: its unit is not applied,
  re-baselined or sent, and it stays open; the resolution ends only the
  reviews it showed. Child baselines are kept per row (one per linked
  photo and measurement), so a review of one photo keeps only that
  photo's baseline. A later settle of
  a resolution's save uses the capture stored with the attempt; automatic
  steps inside a resolution (receipt recovery) run outside its scope. The
  send re-checks just before it leaves: the first delivery of a save is
  discarded (never sent), a frozen INSERT ends its marker and is frozen
  again on the next push, and a plan's child write stops, when a review
  opened since. (The residual window is the network call itself.) A push
  reports a difference in any reviewed unit as the review. A reviewed
  location precision is compared and shown as stored. A resolution shows
  none of another row's reviews, and the tombstone queue it may drain
  runs as automatic work. Every linked row under review is reported
  after a push (``review_open``), so the gate's chooser or the
  identical-copy acknowledgement can end it; that check also compares
  paired photos and measurements value by value. An INSERT answer is a
  definite refusal only with a SQLSTATE of a PostgreSQL error class (not
  a success or warning class, and never a 499). A plan's choice of this
  device's photo metadata overrides the cloud only in the fields the
  dialog showed. A privacy narrowing's review counts as shown only for a
  plan that chose the visibility. An unlinked row's
  INSERT with a review older than its marker is sent: it creates the
  cloud copy and overwrites no cloud value; the review stays for the
  user.
- **Conflict resolution as a local rebase** (desktop sync redesign R4,
  owner decision 2026-12-20; it replaces the one executor of D3).
  The dialog (or a preset: `keep_local`, `keep_cloud`, `merge`) decides on
  one comparison (`get_conflict_detail`), whose `plan_baseline.shown`
  records the cloud rows it read with their `row_version`s, the local
  row's revision, link and baseline revision, and the ids of the reviews
  it read. **Apply writes nothing to the cloud.** In one committer
  transaction (`sync_commit.commit_resolution`) it refuses, writing
  nothing, unless the row is still what the comparison showed: the same
  link (or an unlinked row whose `sync_key` is the shown copy's), link
  generation, local revision and baseline revision, no outstanding save
  attempt, no outstanding child operation on a decided row, and every open
  review covering a decided unit (its own, a collective `images` /
  `measurements` review, `*`) or one it ends is the one shown, by id (a
  review opened since over a decided unit, a new collective or whole-row
  review included, refuses it). Then: each decided unit's baseline becomes
  the cloud value shown (an observation unit in the observation baseline,
  a photo or measurement in its own child baseline at the shown version);
  a cloud-side choice also writes the shown value locally and retires the
  unit's intent; a local-side choice records the unit's intent (a new
  revision: the row stays pending if the app stops before the sync, and a
  narrowing chosen now is not held back by an earlier stopped one); the
  decided reviews end. A review ends only when every offered unit it
  covers is decided (an audience choice never releases an undecided Public
  GPS change under the same review); a collective review only when every
  row the comparison showed is decided, otherwise it is kept whole (no
  refinement). A whole-row review (an adoption, a row without a baseline),
  the link of an unlinked row and a dependent pair shown together (the
  point with the country, the taxon with the assessment) are decided whole,
  or Apply is refused. The shown `row_version` is baselined only for a
  whole decision with no undecided unit moved in the cloud, so the pull
  still reads the row for such a change. A one-sided local or cloud row ends its row's review:
  a local row chosen for upload is left to the ordinary sync, a cloud row
  chosen for download is inserted locally by the Apply itself (R2a part 2:
  with its own baseline at the version shown; a photo without its file,
  which the next sync that downloads photos fetches; a measurement only
  under a photo on this device or downloaded by the same Apply), and keep-only choices record accepted
  asymmetry. A chosen statistics recompute is computed locally in the same
  transaction, after the downloaded measurements are inserted. Then the ordinary sync sends what is left: a local-side unit has
  `cloud = baseline != local` and is sent through the ordinary writer (once
  no review of the row is left open: the review rule) at
  the version it reads; if the cloud changed since the comparison, both
  sides differ and the unit is reviewed again ("a row the cloud changed
  after the dialog read comes back as a new review"). **Known limit:** a
  cloud change that returns to the shown value before the sync (A -> C ->
  A) is not seen, as for an ordinary local edit. Two choices the value
  classification alone cannot express are recorded on the intent: a cloud
  dependent chosen beside this device's dependency (`restate`: the save
  carries the cloud's assessment or country with the new taxon or point,
  only while the local taxon or point is still the one it was chosen
  beside),
  and this device's identity (`chosen`: it is sent even where it is no
  proven concept, and it sets the explicit-clear rule aside, while the
  cloud still holds the identity shown). This device's side of a
  dependent it never changed, chosen with this device's new taxon or
  point, is the old one's and is cleared by the replacement (D0 §4.4,
  §5.1). The gate (`finalize_sync_candidates`) runs no automatic plan:
  one-sided work is the ordinary sync's; a row under review whose copies
  are identical is acknowledged by an empty rebase (`converge`).
  Members of one unit are never chosen from different sides (the plan is
  refused before any write). A unit the resolution did not choose keeps its
  baseline: a conflict leaves the review open, a one-sided change waits for
  ordinary sync. A choice of the gate's automatic plan (no user saw it)
  never decides a unit changed on both sides. A recomputed
  `spore_statistics` is a local choice of the same save. With nothing to
  send, the read itself is acknowledged.
- **The user chose:** the explicit-clear identity rule and the unread-review
  block do not apply to a resolution (the clear rule still binds an
  identity choice of the gate's automatic plan); an unknown base still
  needs the read, and with one every difference is a conflict only a user
  choice decides.
  A resolution that links an unlinked row to its own keyed copy decides on
  the linked (judged) row, so a cloud change since makes the save conflict.
  The local state is captured before the media step: a local edit during
  the resolution refuses it (nothing decided, reopen), a child edit stays
  pending, and a row with an outstanding save is refused before any media
  write. A dependent (an assessment, a country) travels with the side of
  its dependency (the identity, the point); no edit is dropped without a
  user's choice. A user's choice of this device's taxon or point carries
  the assessment or country this device changed (also one both sides
  changed alike); where the cloud alone changed the dependent, the
  replacement clears it (D0 §4.4, §5.1). A user's choice of the cloud's
  taxon or point takes the cloud's dependent over a local one. The gate's
  automatic plan carries a dependent this device alone changed (also one
  both sides changed alike); where it would replace or overwrite a
  dependent the other side changed, or take the cloud's dependency under
  a local dependent, the pair stays in review, and the conflict detail
  shows the dependency as a manual row (the executor's own classification
  decides what is held, so no hold is unreviewable).
  **Dialog rows for every synced field** (owner decision 2026-12-17): a
  classified field outside the per-field list (the assessment, the
  country, the AI selection, citation and the rest; `region_id` follows
  the country) gets a row when its unit changed on both sides, when its
  dependency has a row and the sides differ (the assessment shown with the
  taxon, the country with the point), or, for an adoption review, whenever
  it differs. A unit of several fields is one bundle with one choice. The
  dialog sets a dependent row to the side chosen for its taxon or point
  until the user chooses it on its own (a click on its selected side
  counts); a dependent this device never changed shows its value, noted
  as cleared if this device's taxon or point is chosen (D0 §4.4, §5.1).
  A unit under an unread review is never automatic and always has a row,
  as has every difference of a row without a baseline; the gate runs no
  automatic plan beside an unread review, the push applies no cloud value
  over one, and a pull without a baseline applies no reviewed unit. The
  rows of one unit move together in the dialog. A dependent chosen on its own row is the user's: a cloud
  dependent chosen with this device's dependency is restated by the save
  (the cloud's assessment with the new taxon, the cloud's country with the
  move); a local dependent with the cloud's dependency travels alone. A dependent sent for a dependency the save
  does not send (taken from the cloud, in conflict or left undecided) is
  held in review; with its dependency unchanged it travels alone (an
  assessment edit, a country-only `annotate_point`). A dependent the user
  chose explicitly against its dependency's side keeps the pair in review.
  A user's choice of either side of a dependency also decides a dependent
  both sides changed (also for the same taxon in other letters); the
  dependency the user takes from the cloud brings the cloud's dependent
  change with it; a dependent chosen while its dependency is left
  undecided is held. The ordinary push follows the automatic plan's rules
  (no user decides it). The pull never applies a cloud taxon or point (a
  horizontal move; a provenance change at the same point replaces
  nothing) under an assessment or country this device changed, nor the
  cloud's assessment or country under this device's new taxon or point:
  the pair is held whole and reviewed, and no baseline advances under the
  pending dependent; a dependent both sides changed alike beside this
  device's new taxon or point keeps its baseline (the push carries it),
  also through a later pull of the same row version. The pull never
  applies a cloud field of a unit this device changed in another field (a
  web species beside a desktop genus is reviewed). A shared-same
  dependent of a dependency a resolution leaves undecided keeps its
  baseline.
  A dependent or dependency the user edits while a save is outstanding
  keeps the other's cloud value from being applied under it (a server
  clear of the dependent still applies; a skipped value keeps its
  baseline). The pull holds a cloud region with the geography. A
  `set_point` at the cloud's own coordinates leaves the server's
  country; the cloud's assessment restated beside the same taxon is taken
  locally only where this device did not change it. After a refused identity, the name-only
  follow-up's clear of the cloud assessment is not taken locally over this
  device's own assessment, which stays pending. A resolution whose save
  landed but left any review open reports itself unsettled; a decided
  unit the user edited while the save ran stays in review. A receipt
  without its image never baselines an assessment or country apart from
  its reviewed taxon or point, and leaves its reviews unread (only the
  user decides a unit the cloud changed after the save). The same concept keeps the cloud's provider tuple and assessment. What a later
  settle needs to finish the resolution (the review it leaves, the plan's
  media decisions, the guess choice, the child work read) is persisted with
  the attempt.
- **A `conflict` answer** of the ordinary save after a resolution's Apply
  is handled like any save: the row is reclassified, and a unit the cloud
  changed again is reviewed. There is no partial resolution to retry: Apply
  either commits whole or writes nothing. A privacy quota refusal blocks
  the row as before.
- **Visibility narrowing under review** (the no-baseline identity
  contradiction, "Case F"): a versioned save of `visibility` alone at the
  classified version (D0 §8), only for a recorded visibility edit of the
  user. It writes no baseline and never ends the review. Landing ends it
  for that edit (a later web widening is not narrowed again); `conflict` or
  a privacy quota refusal stops it, recorded in the transaction that ends
  the attempt (also after a resend or settle): the visibility unit is
  reviewed with the audience found, and the same edit is never sent again
  automatically (a new visibility edit is a new attempt).
  Since R3 the same save carries every disclosure setting that is narrower
  here by a recorded edit: the audience, Public GPS and the spore-data
  visibility, and it goes past every review that stops the ordinary save.
  Each edit it carried is recorded as ended, beside the ones that ended
  before, so none of them is sent again when another setting is narrowed.

- **Privacy narrowing comes first (owner decision 2026-12-17).** This
  extends "Visibility narrowing under review" beyond Case F.
  *Resolution order (R4):* a resolution writes nothing itself; a narrower
  visibility chosen from this device is a local intent against the shown
  (wider) baseline, so the ordinary sync's privacy hold keeps every child
  write and derived job of the observation until the save carrying the
  narrowing has landed. The hold compares the local audience, Public GPS and
  spore-data visibility with the cloud row this sync read (or a save of it
  answered), never with the stored baseline, and holds when there was no such
  read (R3): after a narrowing landed, the web can widen the observation
  again. The paragraph below describes the executor R4 replaced and is
  kept for the narrowing rules it states: when a resolution's choices send a `visibility`
  strictly narrower than the cloud audience it read (public > friends >
  private), the order is (1) a save of `visibility` alone at the version
  the resolution read, (2) the media operations (images, image metadata,
  measurements, the public spore mosaic), (3) one save of every other field
  choice at the version the narrowing returned. The narrowing is
  acknowledged for the visibility unit alone (no baseline, the review stays
  open until step 3 ends it). Media runs only after `updated` or
  `no_change` (a replay counts when the current row is still at the
  acknowledged version); on `conflict` (the user reopens), a quota refusal
  (the row is blocked), a 429 or the owner's save pause (the attempt
  waits), or an unknown outcome the resolution stops before any media
  write, and so does a replay whose current row moved after the narrowing.
  An unknown outcome is handled like any save: within the sync the
  identical request is resent at most 3 times; after that the next sync
  settles the attempt and never resends it. The user's choice authorizes it:
  no recorded edit is needed and an earlier stopped narrowing does not hold
  it back; a choice of the gate's automatic plan does not (it needs the
  recorded edit and never restarts a stopped or landed narrowing). A
  resolution that leaves a narrower local visibility undecided writes
  nothing. A local edit between the resolution's reads, or during the
  narrowing, refuses it before media. A partial plan's retry accepts its
  own landed narrowing (the `narrow_visibility` operation) instead of
  reading it as drift. A widening, or a cloud visibility the user chose,
  keeps the order media, then one save.
  *Push under review (finding P1):* in every review state of the push (a
  field or media conflict found by the preflight, a unit conflict, an
  unread review or a no-baseline review found by the save's classifier,
  and Case F), a recorded, strictly narrower visibility edit is saved as
  `visibility` alone at the version that classification read, with the
  Case F rules above (landing ends it for the edit; `conflict` or a quota
  refusal stops it; no other unit is decided or baselined). An outstanding
  attempt of the row is resolved first. The owner's save pause holds the
  narrowing like any save and is reported as the pause. A 429 for the
  attempt itself (a gateway limit; the taxon-rate guard fires only on taxon
  columns, which a visibility save never writes) leaves it waiting for its
  retry time and is reported as a narrowing that did not reach the cloud
  yet (`privacy_narrowing_pending`), with the audience found. A review
  that followed a sent save (a reused mutation id, a receipt without its
  image) does not narrow in the same sync. A later review of the visibility
  unit keeps the narrowing's terminal record. The no-baseline adoption of a
  compatible identity never adopts the cloud's visibility.
  *Repair passes:* measurement and spore-summary reconciliation leave an
  observation's children alone while a narrower audience may not be in the
  cloud yet (an outstanding save, a local visibility narrower than the
  stored baseline's, or an open review without a baseline).

- **Guesses and refusals.** `species_guess` is never sent in a save (the
  server derives it whenever the accepted identity unit changes, a name
  chosen in a plan included); a guess the
  desktop changed is not overwritten when the cloud's identity is applied,
  and a guess both sides changed keeps the identity review open until a
  choice for the identity or the guess itself (a cloud guess choice is
  applied locally through the pull's guess rule; C3 derives the guess).
  The gate's automatic plan leaves out a unit whose fields moved on
  different sides (it stays in review). The dialog keeps a conflict whose
  save is still pending or was refused. A local identity that asserts no concept drops the refusal
  record, so a later pick is a new attempt. A desktop-resolved provider
  tuple is sent once to a same-concept row that lacks one (with the cloud's
  own assessment restated); an `enrichment_refused` answer is recorded and
  not resent for the same pair. An unknown local country at a point the
  desktop did not move takes the cloud's country, never clears it.
- **Removed (audit §8):** the whole-observation PATCH resolvers and their
  read-backs (8), observation-field withholding by the plan (9), the AI and
  Red List gap-fill (11), the plan's final read and the media
  materializer's live observation read (12), the identity RPC pair and its
  verification read (14), the location RPC (15) and the observation-field
  part of the partial-plan bookkeeping (16). `push_observation` only creates;
  a linked row's versioned content is never PATCHed. The lead-image cover
  keys (`image_key`, `thumb_key`), which D1 keeps outside the version, are
  still PATCHed onto the parent observation by a lead-image upload, and by
  the adoption of a lead image whose parent has no cover at all (a PATCH
  conditioned on the cover keys still being NULL).

`set_observation_location`, `set_observation_selected_taxon_v2` and
`set_observation_identification_v2` stay deployed for released clients until
D5. Where this document names them, or a direct observation PATCH, it
describes the server rule or a released client; the D3 desktop and the D2 web
call none of them for an existing observation.

## Child content versions and the child inventory (D6 version half; not deployed)

Migration `20261218120000_child_row_version.sql` (sporely-web, branch
`claude/d6-child-row-version`, draft PR; isolated stack only until the owner
approves the production migration after D4a).

- `observation_images.row_version`, `spore_measurements.row_version`:
  server-owned content versions, 1 on INSERT, +1 on an UPDATE that changes a
  versioned column; a supplied value is always overwritten (`zzx_` BEFORE
  triggers, ENABLE ALWAYS). Unversioned: identity and bookkeeping (`id`,
  `user_id`, `created_at`, `updated_at`, `desktop_id`, `sync_key`), media
  state with its own preconditions (`media_version`, `canonical_bucket`,
  storage keys, the byte facts the upload writes, purge and retirement
  columns, measurement `image_key`/`thumb_key`). Released clients are
  unaffected: they write as before and move the version as a side effect.
- A version-conditional write is `PATCH ...?id=eq.X&user_id=eq.U&row_version=eq.N`
  (and `deleted_at=is.null` for a live photo). Zero rows: not the row the
  decision was made on. "Version unchanged" on a reread proves that a known
  content-changing PATCH did not land, within one uninterrupted row history.
- `get_observation_child_inventory(observation id)`: the caller's whole
  observation row with every photo (tombstones included) and every
  measurement of them, in one SQL statement (one snapshot). NULL for a
  missing or foreign parent and while the account is being erased;
  `complete: false` and no child rows when a child belongs to another user
  or the observation exceeds 2 000 photos, 20 000 measurements or 16 MiB of
  rows as JSON text, its own row included (`too_large`; the byte limit is
  migration `20261226150000_child_inventory_byte_budget.sql`). Several
  REST reads are never a coherent read; the parent `updated_at` bracket is
  not one either (transaction-start `now()`, touch triggers not ENABLE
  ALWAYS). The desktop reads it with
  `SporelyCloudClient.get_observation_child_inventory` (a read RPC, allowed
  in Download from Cloud). Every child decision of the desktop comes from
  it, one read per observation (R2a, `capabilities.read_child_inventory`):
  the conflict comparison, the push (after the observation's outstanding
  child writes are settled and its queued photo removals sent), the pull
  and Download from Cloud (`child_reconcile.begin_child_pass`). A NULL or
  `complete: false` answer refuses that observation's child work with a
  status naming the reason (`ChildInventoryRefusedError`: not the
  account's, a foreign child, too large), and nothing falls back to
  separate reads.
- **Desktop requirement (redesign R1).** The desktop requires option B and
  has no option-A' path: every child read selects `row_version`, every write
  of an existing child row is pinned to `row_version=eq.N` (never
  `updated_at`), and a row read without its version is never written. A lost
  answer is settled from the operation record and a new read: the sent
  values with nothing else changed, acknowledged; the version unchanged and
  a sent versioned column (any column outside the unversioned list above,
  `deleted_at` included) not held, not landed yet, delivered again with the
  same fields and precondition (at most one delivery lands: the first moves
  the version the others pin). An unchanged version alone never proves that
  an unanswered request will not commit later (R2a): when the resend cannot
  be authorized now (a review, the privacy hold, a moved row), the record
  stays and the row is held (`in_flight`) until a read shows the write or 15
  minutes (`IN_FLIGHT_BOUND`, far beyond the server's statement and gateway
  timeouts) have passed since its latest delivery was handed to the
  transport (`sent_at`, stamped as each request leaves), judged by a read
  started after that; only then is it abandoned as never landed (refused if
  a delivery was made meanwhile) and the row decided afresh. A definite
  refusal of a resend keeps the record (the earlier delivery can still
  commit). The old values after a write of unversioned
  columns only (a storage key, upload facts, measurement media keys),
  uncertain, held and reported, never resent, whatever the version did
  (another writer's bump proves nothing about such a write); anything else,
  reviewed. "Landed" for upload facts also requires the storage key the
  write was pinned to. A zero-row answer is read again (a restore included):
  landed, acknowledged; otherwise the photo or measurement is reviewed,
  including when only a storage or media key the write was pinned to moved
  (it is never re-sent onto a key it did not read). Lost creates stay
  uncertain as described under child creates.

## Observation field registry (sync-integrity C1)

**Status (2026-12-16).** The desktop declares every observation field once,
in sporely-py `utils/cloud_sync_impl/reconciliation/fields.py`. For each
field the registry records the cloud and local column, the owner (synced,
preserve-only, derived, cloud-only bundle member, server-owned, outside
desktop sync, local-only), how the value is normalised, compared, applied
locally and shown for review, its bundle, and whether a conflict plan may
decide it. Every observation field list the desktop sync uses derives from it:
the baseline's fields, the push serializer's columns, the pull's field
apply, the dialog rows and the location-bundle keys. Desktop sync behaviour
is unchanged, with one exception: the plan executor now refuses a `field`
item for a field that is not a decision (a preserve-only, cloud-only,
server-owned or unknown column, or a location provenance member on its own),
before it writes anything. No released producer creates such an item.

**The three column sets** of `save_observation` (D0 §1) are exported by the
registry and printed below. sporely-web's
`private.observation_column_dispositions()` (D1, `20261214120000`) holds the
same 73 rows; `row_version` is the one column production gains with D4a.
The block is a contract artifact: sporely-py's
`tests/test_observation_field_registry.py` keeps it equal to the registry,
and a server change to a disposition changes this block, the registry and
the migration together.

- **Versioned:** every column whose change moves `row_version` (all but the
  server-owned and outside columns).
- **Scalar inputs:** the columns `p_changes` may set.
- **Bundle inputs:** the columns only the identity and location operations
  set. `species_guess` is versioned but neither: the server derives it from
  the identity operation.

<!-- field-registry-export -->
```json
{
  "versioned": [
    "ai_selected_at", "ai_selected_probability",
    "ai_selected_scientific_name", "ai_selected_service",
    "ai_selected_taxon_id", "artportalen_id", "artsdata_id", "author",
    "auto_threshold", "citation", "common_name", "country_code",
    "data_provider", "date", "determination_method", "genus",
    "gps_accuracy", "gps_altitude", "gps_latitude", "gps_longitude",
    "habitat", "habitat_grows_on_note", "habitat_host_common_name",
    "habitat_host_genus", "habitat_host_species", "habitat_nin2_note",
    "habitat_nin2_path", "habitat_substrate_note", "habitat_substrate_path",
    "inaturalist_id", "interesting_comment", "is_draft", "location",
    "location_precision", "location_public", "location_source",
    "location_status", "mushroomobserver_id", "notes", "open_comment",
    "publish_target", "red_list_categories_json", "red_list_category",
    "region_id", "selected_sporely_taxon_id", "source_type", "species",
    "species_guess", "spore_data_visibility", "spore_statistics",
    "taxon_identity_external_id", "taxon_identity_namespace",
    "taxon_identity_raw_external_id", "taxon_identity_source_system",
    "taxon_identity_state", "uncertain", "unspontaneous", "visibility"
  ],
  "scalar_inputs": [
    "ai_selected_at", "ai_selected_probability",
    "ai_selected_scientific_name", "ai_selected_service",
    "ai_selected_taxon_id", "artportalen_id", "artsdata_id", "author",
    "auto_threshold", "citation", "data_provider", "date",
    "determination_method", "habitat", "habitat_grows_on_note",
    "habitat_host_common_name", "habitat_host_genus",
    "habitat_host_species", "habitat_nin2_note", "habitat_nin2_path",
    "habitat_substrate_note", "habitat_substrate_path", "inaturalist_id",
    "interesting_comment", "is_draft", "location", "location_precision",
    "location_public", "mushroomobserver_id", "notes", "open_comment",
    "publish_target", "red_list_categories_json", "red_list_category",
    "source_type", "spore_data_visibility", "spore_statistics", "uncertain",
    "unspontaneous", "visibility"
  ],
  "bundle_inputs": [
    "common_name", "country_code", "genus", "gps_accuracy", "gps_altitude",
    "gps_latitude", "gps_longitude", "location_source", "location_status",
    "region_id", "selected_sporely_taxon_id", "species",
    "taxon_identity_external_id", "taxon_identity_namespace",
    "taxon_identity_raw_external_id", "taxon_identity_source_system",
    "taxon_identity_state"
  ],
  "dispositions": {
    "ai_selected_at": ["scalar", "ai_selection"],
    "ai_selected_probability": ["scalar", "ai_selection"],
    "ai_selected_scientific_name": ["scalar", "ai_selection"],
    "ai_selected_service": ["scalar", "ai_selection"],
    "ai_selected_taxon_id": ["scalar", "ai_selection"],
    "ai_state_json": ["outside", null],
    "artportalen_id": ["scalar", "artportalen_id"],
    "artsdata_id": ["scalar", "artsdata_id"],
    "author": ["scalar", "author"],
    "auto_threshold": ["scalar", "auto_threshold"],
    "captured_at": ["outside", null],
    "citation": ["scalar", "citation"],
    "common_name": ["identity", "identity"],
    "country_code": ["geography", "geography"],
    "created_at": ["server", null],
    "data_provider": ["scalar", "data_provider"],
    "date": ["scalar", "date"],
    "desktop_id": ["server", null],
    "determination_method": ["scalar", "determination_method"],
    "genus": ["identity", "identity"],
    "gps_accuracy": ["point", "point"],
    "gps_altitude": ["point", "point"],
    "gps_latitude": ["point", "point"],
    "gps_longitude": ["point", "point"],
    "habitat": ["scalar", "habitat"],
    "habitat_grows_on_note": ["scalar", "habitat_grows_on_note"],
    "habitat_host_common_name": ["scalar", "habitat_host_common_name"],
    "habitat_host_genus": ["scalar", "habitat_host_genus"],
    "habitat_host_species": ["scalar", "habitat_host_species"],
    "habitat_nin2_note": ["scalar", "habitat_nin2_note"],
    "habitat_nin2_path": ["scalar", "habitat_nin2_path"],
    "habitat_substrate_note": ["scalar", "habitat_substrate_note"],
    "habitat_substrate_path": ["scalar", "habitat_substrate_path"],
    "id": ["server", null],
    "image_key": ["server", null],
    "inaturalist_id": ["scalar", "inaturalist_id"],
    "interesting_comment": ["scalar", "interesting_comment"],
    "is_draft": ["scalar", "is_draft"],
    "location": ["scalar", "location"],
    "location_precision": ["scalar", "location_precision"],
    "location_public": ["scalar", "location_public"],
    "location_source": ["point", "point"],
    "location_status": ["point", "point"],
    "media_version": ["server", null],
    "mushroomobserver_id": ["scalar", "mushroomobserver_id"],
    "notes": ["scalar", "notes"],
    "open_comment": ["scalar", "open_comment"],
    "private_comment": ["outside", null],
    "publish_target": ["scalar", "publish_target"],
    "red_list_categories_json": ["scalar", "assessment"],
    "red_list_category": ["scalar", "assessment"],
    "region_id": ["geography", "geography"],
    "resolved_sporely_taxon_id": ["server", null],
    "row_version": ["server", null],
    "selected_sporely_taxon_id": ["identity", "identity"],
    "source_type": ["scalar", "source_type"],
    "species": ["identity", "identity"],
    "species_guess": ["derived", "identity"],
    "spore_data_visibility": ["scalar", "spore_data_visibility"],
    "spore_statistics": ["scalar", "spore_statistics"],
    "sync_key": ["server", null],
    "synced_at": ["outside", null],
    "taxon_identity_external_id": ["identity", "identity"],
    "taxon_identity_namespace": ["identity", "identity"],
    "taxon_identity_raw_external_id": ["identity", "identity"],
    "taxon_identity_source_system": ["identity", "identity"],
    "taxon_identity_state": ["identity", "identity"],
    "thumb_key": ["server", null],
    "uncertain": ["scalar", "uncertain"],
    "unspontaneous": ["scalar", "unspontaneous"],
    "updated_at": ["server", null],
    "user_id": ["server", null],
    "visibility": ["scalar", "visibility"]
  }
}
```

**What the desktop still does differently from the D target** (recorded in
the registry). Since D3 the name travels with the identity as one identity
operation, the country with its point as one location operation, and the AI
selection, the assessment and the identity are decided as units (see "The
desktop on `save_observation` (D3)"). What remains:
- `species_guess` and `spore_statistics` are derived. The desktop sends
  `species_guess` only in an INSERT (a one-phase INSERT carries the stored
  local guess, a two-phase INSERT sends it null), never in a save;
  `save_observation` derives it whenever the accepted identity unit
  changes, a name chosen in a plan included. A sent `spore_statistics` unit
  carries the stored local value; only the measurement conflict plan
  recomputes it from the desktop's measurements, and the ordinary save
  does not check where the value came from (C2). A conflict plan can still
  decide either as a field (until C3 and C2).
- 30 synced fields block a push on a two-sided edit but have no dialog row
  (audit D6, C2).

## Desired observation sync

### First upload

- Create the cloud observation with its `sync_key`, or adopt it after a `23505` on `observations_user_sync_key_uidx` (see "Per-record sync keys (`sync_key`)"). Never find it by `desktop_id`.
- Upload only images eligible for a new cloud copy (byte-storage desired) and whose bytes are actually available.
- Store local cloud links (`cloud_id`) only after confirmation.
- Save the known-good baseline (`sync snapshot`): the observation's is the INSERT's returned row, stored when the link is installed (before creation phase 2 and child work); the children's are stored after all required child work succeeds, and that commit keeps the observation's.
- Keep partial failures dirty and retryable.

### No changes

- Perform no writes, uploads, deletions, or unnecessary image encoding.
- Return a clear "nothing changed" result.

### One side changed

- Compare local, cloud, and baseline.
- Send only shared fields that changed: an observation's as the changed units of one `save_observation` (D3), a child row's as a PATCH.
- Preserve cloud-only and local-only fields.
- A blank local text value is not an edit of a cloud NULL: an observation save or an image PATCH never turns NULL into `''`, and image change and conflict detection treat the two as equal. Clearing a cloud value to blank is still sent.
- A cloud-only observation unit is applied locally from the save's
  acknowledged row, unit by unit, in the transaction that consumes the
  attempt, and only if the user did not edit that unit during the save (D3);
  a unit the user edited meanwhile keeps its local value and stays pending.
  The baseline is that acknowledged row, never a read after the write, so
  after a successful sync local, cloud and baseline hold the same value for
  every adopted unit and a later unrelated edit cannot push an old value back
  over the cloud edit. The virtual taxon identity field keeps its own
  adoption rule (see "Identity in change detection").
- The observation's shared note is `notes` (owner decision 2026-12-26): the web's "Notes" box and the desktop's "Notes" box both read and write it, and it is the only note text the community, friend and follow views return. `open_comment` is the desktop's older field for the same text. It stays a synced column, but no client writes new text to it: the desktop shows it together with `notes` (the shared note first when they differ), leaves both columns as they are while the text is untouched, and writes the edited text to `notes` and NULL to `open_comment` in one save when the user changes it. Nothing moves an old open comment without the user's edit, because `notes` is visible to others on shared finds. `private_comment` is never synced.
- Linked images get one decision per photo (desktop sync redesign S4, `photo_decision.classify_photo`, acted on by `reconcile_child`): the local row, the cloud row and the photo's own acknowledged baseline (`child_sync_baselines`) are compared by the one comparator. Only this desktop changed it: one version-conditional PATCH of the changed fields (`row_version=eq.N`; D6 option B is required, R1). Only the cloud changed it: its values are committed into the local row with the photo's baseline in one transaction, without marking the observation dirty, and nothing is sent. Neither changed it: a missing or older baseline becomes the row read (its version). Both sides changed it, in any fields (owner decision 2026-12-17: no automatic photo merge), or it has no baseline and the sides differ: one review of that photo (`photo:<cloud id>`), nothing sent or applied. `sort_order` is presentation and never opens a review: a one-sided change of it is sent or applied, and when both sides moved it the cloud's order is applied. Every PATCH of an existing photo row goes through this decision, whichever path sends it (metadata drift, Refresh, upload, byte replacement, preparation, conflict resolutions); a resolution that chose this device's photo sends every differing field. Every column the desktop sends is classified once (`reconcile_child.PHOTO_*_FIELDS`): content (the decision), `original_filename` fill-only (never replaces a cloud value), storage key, upload metadata and the EXIF-safe flag the uploader's (sent only when they differ from the row read; the EXIF-safe flag never alone unless the cloud holds another value), observation, owner and deletion columns structural. A PATCH whose body equals the cloud row is not sent. Each write is authorized with a persisted operation record (`observation_sync_child_ops`: expected version, sent fields, the row as read, authority, and the signed-in account; only that account delivers it again or reads the row to settle it, R1) in one transaction that checks the binding, the review lock of the photo's unit (the photo's own review, a collective `images` review, `*` or an adoption review) and the privacy hold; a row with an outstanding operation is never written by anyone else. The acknowledgement consumes the record and stores the photo's baseline as the old baseline with only the sent fields taken from the returned row (with its `row_version` when that is the whole row), unless a review of the photo opened since the authorization. A zero-row answer is read again: landed, acknowledged; otherwise the photo is reviewed (a moved storage key included: it is never written once more against the new read). A request without an answer leaves the record outstanding and is settled by the next sync before anything else of the observation, from the record and a new read, never from the local diff: version unchanged with a sent versioned column not held, delivered again with the same fields and precondition; the sent values with nothing else changed, acknowledged; the old values after a write of unversioned columns only (a storage key, upload facts), uncertain, held and reported, never resent (whatever the version did); anything else (a revert included), reviewed. "Differ" uses the push's own normalization on every side (the sample fields as the push sends them, capture times as UTC instants, the float8 scale and resample factor at 15 significant digits, blank text over NULL and the pull-injected capture time not local edits), and a NULL cloud capture time is filled, not disputed, only on a cloud row without bytes whose local image is a microscope image with bytes not desired (the metadata-only anchor this desktop creates without a capture time). A row this desktop just created therefore equals its own payload and is linked in the same push. Child baselines are written one row at a time, by the commit that decides that row (R2a part 2): an acknowledgement, an applied or inserted cloud row, an unchanged row read again, a create's acknowledgement (which installs the new row's link in the same commit), a resolution's decided row; the observation's own baseline holds no child rows, so no observation-level write (a post-push or field-only resolution baseline included) can erase or overwrite one. One reconciler (`child_reconcile`) makes these decisions for push, pull and Download from Cloud: linked rows are decided, cloud rows not on this device inserted (a pull and Download from Cloud; a photo the user keeps only in the cloud never), a linked row the observation's inventory no longer holds is reviewed when it has a baseline (never unlinked), a held or reviewed photo's bytes are not uploaded by that push, a cloud value older than the row's acknowledged version is never applied (another pass committed a newer one), a missing local file is downloaded to a new path and installed through a staged install (`sync_pending_file_installs`, V2: recorded with the old file's generation in one commit, the row pointed at the new file in a second commit only while the old one is unchanged, the row and its binding are the same and no review locks it; a refused install, or a file that reappears during the download, keeps both files; an install a crash interrupted is dropped at startup, both files kept, and the next pull downloads again), never over an existing working file, and the cloud's `ingest_method` is adopted as it is held (an explicit NULL included). A photo with an unsettled write is applied by no pull, Download from Cloud included, and its bytes are not uploaded, until a sync settles the write. The photo's float columns (scale, resample factor and the four AI crop edges) are compared in their 15-significant-digit form: a table read or a write's answer gives them rounded, `get_observation_child_inventory` in full, and that is one value, never a change.
- Linked measurements get one decision per row the same way (S4b, `measurement_decision.classify_measurement` over `compare.MEASUREMENT_FIELDS`, the parent compared as the local photo's cloud id; `gallery_rotation` never decides): only this desktop changed it, one PATCH of the changed fields pinned by `row_version` and the parent photo (media keys only onto the keys read); only the cloud changed it, the pull applies it in one transaction that reads the local row, its parent and its baseline again and checks the review lock and any outstanding write; both, or no baseline and the sides differ, one review of that measurement (`measurement:<cloud id>`). A lost key-only measurement write (`image_key`/`thumb_key`, unversioned) over the old keys is uncertain, held and reported, never resent. A new cloud measurement is not imported under a collective or whole-row review, and is inserted (with its own baseline) only under a photo on this device. A measurement this desktop creates gets its link and baseline in the commit that consumes its create record, and is created only under a photo the observation's inventory holds (read again when the photo was created after the read: never under a photo the cloud moved elsewhere). An inserted measurement's photo is checked again in the insert's transaction.
- Photo removals (R2a): the record the local deletion writes (`image_tombstones`) is sent as its observation's own work (R2a part 2, `photo_release.push_observation_photo_removals`): the push visits every linked observation with a queued removal (a quiet sync included), and sends its removals after settling its outstanding child writes and before its child read (an unanswered removal keeps its record for the next sync and stops only that observation's other removals; the push goes on), one row at a time, as a child operation (`tombstone`) of the live observation linked to the cloud observation it was queued under: a PATCH of `deleted_at` pinned to the row's `row_version` and that parent, authorized under the photo's review lock (own, collective `images`, `*`) and the privacy hold, recorded before it is sent and settled from its record after a lost answer (a removal is landed when the row is removed, whatever its exact time). A row already removed in the cloud gets no write; a row moved to another observation is not this removal's (its queued record is dropped, so the new observation imports it, and a review of the photo left on the old observation ends with it); a photo the cloud changed since this desktop last acknowledged it is reviewed, not removed; a photo under review, or whose observation is not linked here, waits and stays queued; nothing is sent with a client of another account than the one the database syncs with. The acknowledgement completes the queued record in the same commit. Every delivery, first or again, requires the queued record in its authorization: a removal the user cancelled (rechecked the photo) is never sent again, and one that lands after the cancellation is reviewed (decided in the acknowledging transaction, on every response path). A row the cloud holds as removed is an ordinary removal for a push too: recorded as `observed`, never a review (R5). While a removal is queued, a pull keeps the photo's baseline (a later web edit still reads as one). The account check reads the profile's `linked_cloud_user_id`. A retained image ("delete cloud copy") keeps its anchor protection by its cloud id. Each record says whose intent it carries (`image_tombstones.intent`, R2c): `local` (the user's deletion, cloud-copy removal or move here; sent), `observed` (a removal read in the cloud, or a pull's own deletion; recorded as done, never sent) or `unknown`. A new local removal over an earlier synced or observed record of the same cloud row makes it `local` and pending again. The startup migration gives every older record its intent once from its shape (a local image id or a local file path: `local`; a cloud storage key: `observed`, completed; no path: `unknown`, completed, since a cloud-copy removal, a file-less moved photo and an observed removal of a row without a storage key look alike). Only a `local` record is ever sent (every delivery's authorization requires it): the conversion completes every pending `observed` and `unknown` record (an `unknown` record whose cloud row a local photo still holds is dropped instead, so the photo reads as uploaded), and the sender completes, without a write and only while it is still not the user's, any `unknown` record met later (an older build's after a downgrade); the photo stays in the cloud (owner decision 2026-12-22). The conflict gate never converges away the review of an observation with a queued removal (only the user's Apply ends it; keeping or downloading the photo cancels the removal). A resolution that keeps or downloads the cloud photo cancels this device's queued removal in the Apply. The removal of a photo whose measurements need its row takes only its picture ("Release of a measured photo's picture").
- "Keep only on this device" (R2a, R2c): a photo or measurement the user kept here in a resolution is never prepared, created or uploaded by the ordinary push, gets no metadata-only anchor row, and is not pending media; the create authorization reads the choice in its transaction. The choice is the local row's own record (`sync_kept_local_photos`, `sync_kept_local_measurements`, R2c), written and withdrawn by the Apply, and ended by any link installed on the row: it stays with the row when the row is moved to another observation (owner decision 2026-12-21: the move never uploads it), when the source observation is unlinked or deleted, and across an account reset; deleting the row deletes it; a later upload choice for the row in any observation's comparison, or a link on the row, ends it. A linked row whose cloud row moved to another observation is offered as this device's only; any choice for it ("upload" included) keeps it only on this device and ends its stale link, because its `sync_key` is the moved row's and stays immutable (owner decision 2026-12-22). The observation baseline's accepted asymmetry holds only the "keep only in the cloud" choices. Derived outputs (the structured spore summaries, the public mosaic) leave out measurements kept only on this device and the measurements of a kept photo (owner decision 2026-12-21; R3, "Derived jobs" below).
- Every child create (a photo or measurement INSERT) is an operation record authorized under the same lock and the privacy hold, `authorized` until a commit turns it `sending` just before its one request (only while its local row still exists unlinked with its key). A lost answer is settled by the row's `sync_key`: found, the local row is linked to it in the commit that ends the record (R5). When the row is this create's (it holds the values sent, or a photo's storage key is the one this create reserved), its baseline is what was sent, so a change made since is its own side's change: a local edit is sent, and a removal, a new order or an edit in the cloud is an ordinary cloud change. Otherwise (an earlier upload met again after a backup restore, or a photo whose file was replaced in the cloud) it is linked without a baseline, so a value that differs is reviewed, never applied or sent unseen. A photo whose cloud object is another file is never overwritten by the file this device has at that moment (one that cannot be read then: the first one read later); its later edits, and a file changed after that, are sent. Not found, the create is uncertain: held, reported and sent again only by the user's "Upload again", which keeps the child work owed. A definite refusal ends the record.
- Measurement deletions (R5, owner decision 2026-12-23): a measurement the user deletes on the desktop is **hard-deleted** in the cloud (`spore_measurements` has no tombstone; the owner `DELETE` policy and grant exist). On the server its `spore_measurement_mosaic_tiles` row cascades, a `spore_annotations.measurement_id` naming it becomes NULL, and the parent observation's `updated_at` moves; the write-block, brake and banned-writer triggers apply. The deletion is queued in the local table `measurement_tombstones` in the transaction that deletes the local row, and only by the user's own deletion of a measurement (or the old scale bar when it is set again): never from a missing local row, a pull, an observed cloud removal, an unlink, an account reset, an import or a restore, nor for a measurement kept only on this device; deletions made before the queue existed are not sent. Deleting a photo queues none (the photo's own removal hides its measurements, and a restore brings both back); deleting an observation queues none and drops what it had queued. A push, in every sync mode, sends each as one `DELETE` pinned to `row_version`, the parent photo and the owner, as a child operation under the row's review lock and the privacy hold, settled from its record after a lost answer (landed: the row is gone). A row whose content or parent changed since the acknowledged baseline, or that this desktop never acknowledged, is reviewed (under a photo removed in the cloud, where no dialog shows it, the deletion waits until the photo is restored or purged); the dialog offers to delete it in the cloud, download it, or keep it only there. Until it is sent, a pull or Download from Cloud never imports the row again, and a widening waits while its photo is live in the cloud (this sync's read, never an earlier removal record). The dialog offers the choice whenever a review that holds the row is open, a collective `images` or `measurements` one included. A row the cloud observation no longer holds ends the entry without a write.
- Photos moved in the cloud (R5, owner decisions 2026-12-22; no current client offers such a move, a server-side or future one may): when the cloud moved a photo to another observation and this device holds it (linked, or kept only here with the same `sync_key`) in the old one, the pull records a review of the photo under its **new** observation (`photo:<cloud id>`) and imports no second copy. "Move this device's copy here" moves the local photo, its measurements, their baselines, the media receipt and queued measurement deletions to that observation and links it by its unchanged `sync_key`; nothing is written to the cloud, and the old observation's review of the photo ends with it. "Keep only in Sporely Cloud" ends the review and leaves the local copy where it is. The old observation's mosaic is checked again when that observation is next synced with a change or the choice is made; until then it can still show the moved photo's spores. A per-row review whose row neither side holds in that observation any more ends by itself.
- The free statistics text (`observations.spore_statistics`, R5, owner decision 2026-12-23) leaves out measurements kept only on this device, measurements of kept photos included. A keep or upload choice moves the text in the same Apply; a push first corrects a text that still counts them.
- Derived jobs (R3, `jobs.run_jobs`): the public spore mosaic and the structured spore summaries are computed from one set of local rows (`job_inputs.public_measurement_rows`): measurements linked to a cloud row, on a microscope photo linked to a cloud row that is not removed. A job is owed when no verified output is recorded for the observation's cloud binding and the digest of its current inputs (`observation_sync_job_outputs`; the mosaic's digest includes the spore-data visibility, the photos' scale and source-file size, time and path, and the pipeline version; the summaries' is their content). Nothing records "owed". They run after the child writes of an ordinary push, which reads the inventory again: a measurement that differs from its cloud row holds them, one the cloud does not hold on a live photo is no input. They never run while an input is under review (one exception, owner decision 2026-12-23: under a review of photos or measurements only, the mosaic job still deletes an outdated mosaic, by the retirement rules below; it renders and uploads nothing and stays owed), a child write is outstanding or the privacy hold applies (checked in the transaction that starts each job, which forgets the recorded output, and again before each change of what is served). The digest is recorded only after what is served was read back and is exactly the output for inputs that are still current; a missing summary table is no verified output. A media sync visits every listed observation that owes a job; a failed job is an error of the sync and keeps the observation pending; a held one says why in the log, and in the message of a widening it holds.
- Mosaic retirement (R3, owner decisions 2026-12-22, `spore_mosaic.py`): after the job at most one mosaic of the observation is served, and it shows only public inputs. The job reads every mosaic row of the observation and account and their tiles (complete, or nothing is changed), and deletes each one not proven to show only current inputs **before** it renders anything: the stored object first, then its row, whose tiles cascade. Every mosaic goes when the spore data is not public or no input is left. Proof: every tile's measurement is an input, and no tile is missing (as many tiles as this desktop recorded for that object in `observations.mosaic_signature`, or, for any other mosaic, every cell without a tile is blank in the stored atlas itself: a purged measurement takes its tile row along, not its pixels). An object that a remaining mosaic row or a photo names, or outside `<user>/<observation>/spore_mosaic*`, is never deleted. A failed object deletion keeps the row and the job; a crash in between leaves the row, and the next run repeats the deletion (a missing object is done). After an interrupted run the stored object is checked before its row is trusted. A valid mosaic stays while its replacement is rendered and stored, also when that fails; its object then goes before the row names the new one, so no atlas that was served is left unnamed. It stays for good when a spore it shows cannot be rendered here because its source file is missing (the job is then done until the inputs change); a file that is here but cannot be read or decoded is a failure, tried again, and never yields a lesser mosaic. A served mosaic whose recorded signature is the current digest and whose tiles are exactly the renderable inputs (or the selection of them below) is accepted by reads alone (the first run after the upgrade); a rebuild with the same pixels and tiles writes nothing. A mosaic over 20 megapixels or 5300 px on an edge, which the Worker would refuse, shows as many spores as fit, spread evenly over the inputs in order (owner decision 2026-12-25, `select_atlas_sources`); the measurements, summaries and statistics keep them all, and a spore left out for room never counts as one that cannot be rendered. A copy cached by a browser or CDN outlives the deletion.
- Cover keys (R3, `jobs.refresh_cover_keys`): a push, in every sync mode, compares the observation's `image_key` / `thumb_key` with its first photo that has a file (by `sort_order`, then id) and writes them in one PATCH conditional on the keys read, when both are empty or `image_key` names another photo of the observation (none has a file: they are cleared). A cover that names no photo of it, or half a pair, is another client's and stays. This runs before a widening goes, so a removed photo is never published as the cover.
- Privacy first, widening last (V8, R3): a push makes one save per observation. It goes before the child writes and the jobs, except one whose only disclosure changes are this device's own widenings (a wider audience, Public GPS on, a wider spore-data visibility, publishing a draft), which goes after them; the cloud's own disclosure changes are applied before any job runs. A widening never goes in the first position, beside a narrowing or a change another client made: it waits for the next sync. An unanswered or postponed widening is not sent again by a later sync: it is settled and decided again. The jobs also wait while the cloud's spore data is less public than here without an edit of this device (another client narrowed it; the pull or the save applies it first). A save that would widen is refused in the transaction that records it, and again at every delivery, while this sync has no complete read of the observation's photos and measurements, a job has no verified output for the inputs the observation will have after the save, a child write is outstanding, a photo removal or a measurement deletion is queued, bytes of an unchecked photo are not removed yet (`disclosure.widening_hold`), or a linked photo (its values or its file) or measurement was changed here since it was last acknowledged (an addition not sent yet holds nothing); it is then classified again without the widening units, the rest goes, and the row stays pending with their intents until a later sync. The hold and what keeps the job owed are reported at every sync. A resolution's choices go through this same save (R4).
- Known limitations (accepted by the plan owner, 2026-10-16, for the limited release): the no-baseline refusal is not yet honoured on two desktop paths — the prepared-upload loop can absorb the refusal and still store a baseline, and automatic conflict finalization can snapshot an unresolved image — so a stale local value can be pushed on a later sync. Other inherited desktop silent-overwrite risks (derived `species_guess`, pulls that ignore cloud clears, writers outside `push_image_metadata`, unconditional writes) are listed in sporely-py `docs/verification/2026-10-desktop-metadata-known-risks.md`. The whole-image conflict check can report false conflicts; those stop safely. A structural redesign (edit intent, conditional writes, atomic refusal state, reliable baselines, one enforcement point) is a separate future project.
- Refresh the baseline after success: an observation's from the save's acknowledged row (D3).

### Both sides changed

- Detect a conflict using a three-way comparison (`three-way merge`).
- Block automatic push and pull for that observation.
- Show affected categories: details, images, measurements, calibrations, or deletion.
- Offer "use this device," "use Sporely Cloud," or a future field-level merge.
- A resolution moves the baseline only for what it settled. Every
  resolution ("use this device", "use Sporely Cloud", merge and the per-item
  plan) is a local rebase since R4 ("Conflict resolution as a local
  rebase"): the decided units' baselines move to the cloud values shown,
  and the ordinary sync sends the local choices. A unit the resolution did not choose keeps its
  old baseline: a field changed on both sides leaves the review open, and a
  one-sided change waits for ordinary sync. A fresh cloud value there would
  turn a two-sided edit into a local-only change, pushed over the cloud edit
  without review, and a cloud-only change into one already seen, never
  applied; the save's unit-by-unit acknowledgement replaces the pre-D3 plan's
  re-analysis and field withholding (audit §8, item 9). A guess equal to the
  name stored with it reads as no guess. When a kept name or guess puts a
  guess beside a name from another snapshot, the guess keeps what it meant
  against its own name, and one that equals the stored name is marked
  `species_guess_explicit`, which the baseline comparison honours and
  carries. Media materialized from the cached snapshot keeps its observation
  section as stored. Only a `field` item with a `local` or `cloud` choice
  decides its field.
- While the taxonomy identity is in conflict, a one-sided local genus or
  species edit is reviewed with it (`get_conflict_detail`), never pushed
  automatically: once both names agree nothing records that the desktop
  changed the identification, and the identity would follow the cloud
  without a choice.

### Web observation writes (find detail)

The web find-detail page writes only what the user changed on the page
(sync-integrity B1, 2026-12-14). Since D2 the change set below is one
`save_observation` call (next section); the released web app before D4a sends
the same change set through the direct writes described at the end of this
section.

- **Identification** (genus, species, common name with the taxon identity) is
  one atomic unit. Save sends it when the user picked a taxon or typed a
  different name. An AI comparison run sends it whenever its
  selected candidate is accepted, including a run that re-selects the stored
  candidate (see the open points).
- **Location** (coordinates with provenance) is one unit, from the map picker.
- **Scalar columns** are built by
  `diffObservationScalars` (`src/observation-scalar-diff.js`) against the
  observation as loaded or last saved on the page. Only the columns that differ
  are sent; a save with no changed column sends none. The Save button's
  columns (`location`, `habitat`, `notes`, `uncertain`, `visibility`,
  `is_draft`, `location_precision`) are compared in the form's own
  representation, so a control whose value is unchanged is not written on its
  own account (a group may still carry it, below), even where it cannot show
  the stored value (a NULL `uncertain`, a cloud `draft` visibility, a NULL
  precision, a stored `hidden` or `region` precision, line
  breaks a single-line input drops). Blank text, NULL and whitespace-only text
  compare equal, and CRLF reads as LF. A place name the page fills into an
  empty location field from the coordinates is a change and is saved. A column
  the page did not load is written as before, since there is no value to
  compare it with. The owner read loads the Red List pair for this comparison
  and drops only that pair on a backend without it.
- **Groups.** `ai_selected_*` (five columns), `red_list_category` /
  `red_list_categories_json`, and `visibility` / `is_draft` /
  `location_precision` are each written whole when any member changed, and not
  at all otherwise. The privacy triple goes together because the publish
  notice judges the three together: a lone `is_draft: false` could otherwise
  publish under a visibility the notice never evaluated. A save that changes
  no privacy control writes none of the three and shows no notice; one that
  does judges the notice against the server's current triple, read just
  before the write (the loaded values if that read fails). A fresh
  `ai_selected_at` alone is not a change; clearing it is.
- `ai_selected_*` and the Red List pair are never copied from the loaded row.
  They are proposed only by the AI-selection flow (a new AI comparison, or Save
  after picking a taxon) or cleared by a typed name. They follow the name: when
  the save writes a different name, the values it proposes for them are sent
  even where they equal the loaded ones, so an assessment stored since the
  page loaded is not left beside the new name.

Before D2 (the released web app until D4a) the identification goes through
`set_observation_identification_v2`, the location through
`set_observation_location`, and the scalar columns in one owner-filtered
PATCH whose column-missing retries for older deployments drop only the
columns the error names. Those writes are unconditional: a column the user
did change still overwrites a concurrent desktop edit of that same column. The
version check of D2 closes that; the scalar diff is its `p_changes`.
Android builds older than the D4a release (0.7.19 and earlier) predate B1:
until they are updated they send the whole form, the W1 behaviour of the
audit, not this change set.

Open points, for the D0 decisions on taxon-dependent fields:
- A rejected AI candidate (an unusable name) still writes that candidate's Red
  List columns, so one taxon's assessment can sit beside another taxon's name.
- Save after picking a taxon from the search writes the Red List of the cached
  AI selection, which may be a different taxon (with a name change it is sent
  even when it equals the stored pair).
- An AI comparison run that re-selects the stored candidate re-applies its
  identification, so it can restore a name the desktop has since corrected.

### Web observation writes through `save_observation` (D2)

Sync-integrity package D2 (sporely-web PR #97) sends the find-detail change
set above, and the offline queue's creation, through `save_observation`. It
reaches users with D4a (the web deploy and the Android release), after
`save_observation` is live in production.

- **Find detail.** Save, the AI selection and the map pick each make one
  `save_observation` call against the `row_version` the page loaded: the B1
  scalar diff as `p_changes`; the identity unit only when it differs from
  the row's, always with its AI group and the Red List pair; a `set_point`
  for a hand-placed point. A `conflict` adopts the newer row into every
  control the user did not touch, keeps the user's edits, names the fields
  both sides changed, and resends nothing. The column-missing retries are
  gone.
- **Offline queue creation** (D0 §10). Before anything is sent, the queue
  freezes a create marker on the item: the INSERT payload and, when the
  capture has a Sporely concept or a provider tuple, a phase-2 request with
  its mutation id. Phase 1 is the direct INSERT with the `sync_key`; with a
  phase 2 it carries the name, the identity unit, the Red List pair and
  `species_guess` empty. Phase 2 is `save_observation(p_identity, p_changes
  => the Red List pair, p_expected_row_version => 1)`. A capture with only a
  plain name has no phase 2 and its INSERT carries the name.
- **The INSERT is never repeated automatically.** After a timeout, network
  error or crash the queue looks the row up by owner and `sync_key` and
  compares it with the frozen marker, never with the current item: an equal
  one-phase row is adopted; a two-phase row at version 1 with the three
  units empty is adopted and phase 2 runs; a row that already holds phase
  2's values is adopted after `settle_save_attempt` of the phase-2 id; any
  other row is a sync conflict. When the lookup finds nothing, the item is
  **create uncertain**: it waits, blocked, until the user chooses Upload
  again (the same `sync_key`) or deletes it. A `23505` on
  `observations_user_sync_key_uidx` takes the same lookup. An item queued
  before sync keys whose keyless INSERT could not be linked is create
  uncertain too: that INSERT may have landed under no key.
- **Phase 2** runs automatically only against version 1. A `conflict` or an
  `abandoned` settle is done when the row already holds phase 2's values,
  is sent again as a new attempt with a fresh id while the row is still at
  version 1 as phase 1 left it, and is otherwise a sync conflict. A phase 2
  sent by an earlier pass has an unknown outcome and is settled, never
  sent again. A `refused` phase 2 (a concept outside the active release
  with no provider tuple to fall back on) writes nothing; the chosen name
  is then kept by one more save, a new attempt that writes it as a plain
  name (`clear` with the name, no concept, and the Red List pair NULL) at
  version 1, and the user is told to choose the taxon again. A `save_budget` 429 pauses
  every save of the owner, persisted, until `Retry-After`; a `taxon_rate`
  429 pauses only that item. Input errors block the item visibly.

## Desired image sync

### Existing cloud-backed image

When a local image still maps to an active cloud image:

- add it to the protected cloud list (`kept_cloud_ids`) whether or not bytes are prepared;
- keep the cloud row and file when omitted from `prepared_items` unless an explicit checkbox/context-menu tombstone is pending;
- patch metadata when necessary, without rewriting cloud values the user did not edit:
  - upload metadata (`upload_mode`, `source_*`, `stored_*`, `stored_bytes`) is sent only by the client that produced the bytes; a metadata patch never NULLs it;
  - the capture time a pull injected from the observation datetime (recorded at pull) never fills a `captured_at` the cloud row does not hold; a capture time the user sets is sent. For a copy pulled before that record existed, a local capture time equal to the observation datetime is withheld, and only while the cloud value is NULL;
  - for a recovery copy (`cloud_recovery_cache` / `cache`), the local file name never fills an `original_filename` the cloud row does not hold;
- replace bytes only when the trusted source changed or a missing cloud file is deliberately restored;
- never call it stale merely because it was filtered, skipped, or reordered.

### Lost local `cloud_id` — identity repair

Superseded by "Per-record sync keys (`sync_key`)": a lost `cloud_id` is reconciled by `sync_key`, and only the one-time legacy recovery still reads `desktop_id`. The former rule follows for the record.

When a local row has no `cloud_id` but a unique remote row shares the same `desktop_id`, matches owner scope, and matches image type:

- restore the local `cloud_id` from the remote row without uploading bytes;
- do this whether or not the image is currently desired (unchecked images repair too);
- if two or more remote rows share the `desktop_id`, do not auto-repair — log a warning and skip.

### New local image

- Upload when cloud upload is selected.
- Otherwise leave it local-only.
- Its local-only state must not affect existing cloud images.

### Existing microscope image

- Treat metadata, measurements, and bytes as separate concerns.
- Preserve existing cloud bytes during ordinary sync.
- External-publication selection must not clear `storage_path`, clear `original_storage_path`, or delete cloud files.
- Measurements may sync without bytes.

### Measurement-only image record

A measurement-only record (`metadata-only anchor`) is valid only when:

- bytes were never uploaded but measurements are shared; or
- the user explicitly chose "remove cloud image, keep measurements."

It must not be created from an external-publication choice. Owner-facing UI must distinguish deliberate measurement-only state from a broken or deleted image.

### Owner-sync and public-microscopy metadata parents

A metadata-only microscope parent (no bytes) exists for one of two separate
intents, and the desktop records which in `observation_images.metadata_purpose`
(sporely-web migration 20260925120000):

- `owner_sync` — carries the owner's own measurements of ANY type between the
  owner's devices when the image's bytes are deliberately excluded from cloud
  storage (`microscope_image_requires_owner_sync_anchor`: a microscope image
  with at least one measurement, independent of observation visibility and
  measurement type — the measurement pusher's own eligibility). Never public.
- `public_microscopy` — today's only owner consent to publish microscopy data
  (`microscope_image_requires_public_spore_anchor`: a spore measurement on an
  observation whose spore data is public).

The marker is intent, never authorization: the server exposes a no-byte
parent publicly only when it is marked `public_microscopy` AND it verifies
public child data itself (observation public and not a draft, spore data
public, a child measurement of a type in the single server-side
`public.is_public_microscopy_measurement_type` definition). NULL fails closed.
Rows with bytes follow ordinary image visibility. The desktop never infers
privacy from "not a spore": publishing cystidia later is a server type-set
change plus an owner-intent change of the marker.

- Owner-sync parents are created only when the server confirms the capability
  (`SporelyCloudClient._observation_images_support_metadata_purpose`: one
  user-scoped probe of the column, cached per client; a missing column is
  remembered as unsupported, any other error fails closed uncached); otherwise
  the desktop keeps the old public-spore-only behaviour, so an older server
  whose public RPCs would expose such a row never receives one. The probe and
  the targeted purpose read run only after local checks show an image needs
  a no-byte parent (owner-sync, or a public-spore parent being created or
  linked) or is a recorded retirement candidate, so observations with only
  byte-backed images issue no extra request. A public-spore parent always
  carries `public_microscopy` on a capable server: NULL fails closed on every
  marker-gated public surface, sporePoints and spore summaries included.
  Parents created by desktop builds older than this rule carry NULL and are
  not public until re-marked; the server backfill covers rows that existed
  when the migration ran.
- An image whose bytes are kept in the cloud gets its row from the ordinary
  upload, not a metadata-only parent.
- The purpose of an existing parent is corrected only when the remote value is
  known and differs (no no-op writes).
- A queued cloud-copy removal of an image whose measurements need the parent
  removes only its picture, as for public spore anchors ("Release of a
  measured photo's picture").
- Retirement: an `owner_sync` parent with no bytes, no byte-storage intent,
  no local measurements AND no cloud measurements is retired through a
  cloud-copy tombstone (`_retire_unneeded_owner_sync_parent`); the canonical
  tombstone push soft-deletes it on the next sync. A device that has not yet
  downloaded the measurements (zero local rows, cloud rows present) never
  retires it. Public-microscopy and legacy parents keep their existing
  lifecycle.
- Pull needs no special case: measurement import already attaches to any
  microscope parent regardless of type.

A measurement deleted on the desktop is deleted in the cloud (R5; released
desktops up to v1.0.1 record no such deletion), so a parent that lost its
last measurement becomes retirable.

Regression: `tests/test_owner_sync_metadata_parents.py` (observation-917
shape: excluded image, three cheilocystidia, no spores).

### Missing cloud file

When an active row points to missing bytes:

- mark it broken or needing repair;
- do not silently delete the row;
- restore from a trusted local source where possible;
- otherwise show the owner a recoverable error;
- public clients may omit the broken photo, but owner diagnostics must expose the problem.

Changing image order (`sort_order`) is metadata only and cannot imply creation or deletion.

### Each photo's bytes are its own operation (R2b)

The acknowledged local media signature is kept per photo (R2c,
`sync_photo_media_signatures`): each photo's entry (its file stats, media
fields and its measurements' entries) with the observation it was
acknowledged under; an observation's signature is assembled from its
entries of the photos it holds now. Each photo's entry is acknowledged
only from that photo's own outcome in the sync
(`media_signature.acknowledge_photo_media`), never from the observation's
state at the end of a pass: `sent` (its bytes and metadata went, or it has
no bytes to send), `installed` (its file came from the cloud in this sync),
`metadata` (only its metadata was decided), or nothing (held, reviewed,
failed, unsent, or a measurement of it held or unsent). The file
acknowledged is the **generation the photo's own work read or installed**
(path, size, `mtime_ns`, and sha256 when the work read the content): for
`sent`, the generation its byte decision read before the upload; for
`installed`, the generation the staged install returned; for `metadata`,
the one acknowledged earlier (a pull never acknowledges a local file
change). It is never the file read after the work. The metadata is the
photo's at the end only while the observation's local revision and link
are unchanged since the pass read them, else as read before; an unlink or
account reset during the sync stores nothing. A moved photo's entry no
longer counts for its old observation; its file generation still serves the
byte decision. A resolution forgets only the entries of the photos it chose
from this device.

> **Invariant.** Local media signatures describe local input/render state.
> They never prove remote upload completeness. Required cloud-media work is
> determined from per-image storage intent and cloud/link state.

A media push (`sync_images=True`) decides each photo's bytes with its row in
the child reconciler (`child_reconcile.reconcile_child_photos`,
`image_push.bytes_owed`), after the storage intent of the observation is
seeded (`_ensure_cloud_image_storage_intent_initialized`, before any
desiredness is read):

- nothing is owed for a generated row, a recovery copy (its bytes are the
  cloud's), a photo whose cloud bytes are not wanted
  (`cloud_image_bytes_desired`), a photo without its file, or a row this
  pass linked to an existing byte-backed cloud row without a write (an
  anchor's legacy recovery or validated link: that row's object is never
  written);
- an unlinked photo is created with its upload when the one pending-image
  predicate (`_pending_cloud_pushable_image_ids`) selects it;
- a linked photo owes its key when its row has none (an anchor promoted, or
  a promotion whose reserved key never got its bytes, resumed onto that
  key), its object when its file is not the generation acknowledged here
  (same path, size and time, or the same sha256), and otherwise only a
  missing full-resolution original;
- **no acknowledgement is no match**: `synced_at` never stands in for a
  content match, so a linked photo never acknowledged here is uploaded
  once, to its row's key.

The byte operation (`image_push.push_photo_bytes`) is that photo's alone:
the UI prepares only that photo's upload file
(`prepare_cloud_sync_image_upload(observation, image_row, progress_cb)`),
then its row is created (sync-key create) or its key reserved, its object
uploaded, its row confirmed (version-pinned) and linked, and its original
sent. Whether its bytes are still wanted, the binding, the photo's row, its
review lock and the privacy hold are read again before the create or a key
reservation (the original's included) and before every object. A created photo is linked as soon as its row exists (only while it is
still the unlinked photo of that observation): a failed upload keeps the
row and its key and leaves the photo linked with its file unacknowledged,
so the next media sync uploads to that key, and an unchecked photo's
removal is the ordinary linked-row removal. A definite failure of an anchor
promotion releases the reservation. Bytes that went are the photo's file
receipt even while a held measurement keeps the photo waiting (never the
same bytes again); an original upload that returns no key is a failure. The original is
owed while the photo's cloud row names none, or names a key whose upload
was never confirmed here: a failed or interrupted original is the photo's
failure, and every later visit sends it again. A held, reviewed or
failed photo never stops the others; each reports its own outcome.

Anchors are rows of the same reconciler (`child_reconcile._reconcile_anchor_rows`,
before any photo is decided, and before the measurement repair's
measurements): a measured microscope photo whose bytes stay here gets its
file-less row created (sync-key create) or linked, a linked anchor's
`metadata_purpose` is kept current by that row's ordinary version-pinned
PATCH (review lock and privacy hold included; the `photo.anchor_metadata`
write path is gone; no acknowledged PATCH gives a row its first baseline,
only a classified read, a create or an apply does), a linked anchor is
validated and never linked again, and an owner-sync parent nothing needs is queued for
removal when the observation's inventory holds no measurement on it. A
failure is that photo's outcome.

A pull that finds a photo row whose object is not stored (the Worker's 404;
the phone creates the row before it uploads) inserts nothing, clears the
observation's synced time and looks again at the next pull; a push never
ends that retry. An installed download commits its file receipt in the
transaction that switches the row's path, so it is never uploaded as a local
replacement. A widening waits while an unchecked photo's unfinished
promotion may still have bytes in the cloud (`disclosure.widening_hold`).

A media sync also checks each linked photo's file against its acknowledged
generation (`pending_images.mark_observations_with_replaced_photo_files`,
a stat per photo): a file replaced or edited outside the app marks its
observation's child work pending, so its byte decision runs even when
nothing else of the observation changed.

Removed with this rule: the observation-wide byte pass and its fast paths
(`image_render_unchanged`, tombstone-cleanup-only, metadata-only image
sync), the skip lists of decided photos, the observation-wide preparation
callback, the prepared-file digest settings
(`sporely_cloud_image_file_sig_*`, no longer read or written) and the
failed-upload row DELETE (`photo.upload_rollback`).

There is exactly one pending-image predicate. Rows the upload path would skip
anyway — user-excluded, missing file, duplicate path, not-yet-initialized
intent — are not pending and therefore cannot cause a dirty loop.

`sync_images=False` (Refresh / background sync) never evaluates upload
completeness: it cannot upload bytes, so it must not be re-dirtied by them.

The repaired run must converge along the whole chain, not merely send bytes:
one cloud image identity per local image (no duplicate row, no re-upload on
the next sync), measurement synchronization against that identity, and the
mosaic pusher receiving the resulting cloud-linked measurements
(`tests/test_cloud_media_measurement_mosaic_chain.py`).

Byte-storage state and measurement/mosaic participation stay independent, in
both directions. A microscope image the user excluded from cloud image storage
keeps no cloud bytes, yet its metadata-only anchor still carries its public
spore measurements to cloud and into the mosaic. A stranded-media incident is
therefore never repaired by requiring measured microscope source images to
upload their bytes — the byte-storage predicate governs bytes only.

### Recovering already-stranded observations

Installations stranded by an earlier defect are recovered through the existing
scanner, not a second one. `_mark_cloud_observations_dirty_for_pending_local_images`
is the only pending-image dirty scan, it only runs under `sync_images=True`,
and its cadence is owned by `_cloud_pending_image_repair_scan_due`: a versioned
repair generation (`cloud_pending_image_repair_version`) plus a 24-hour
watermark (`cloud_pending_image_repair_at`).

When a fix changes which observations the scan can actually rescue, bump
`_CLOUD_PENDING_IMAGE_REPAIR_VERSION`. An installation holding the previous
generation then performs exactly one rescan on its next explicit
`sync_images=True` synchronization, however fresh its watermark, and returns to
ordinary interval throttling afterwards. Do not recover stranded data by
widening the scan to Refresh/background sync, by removing the throttle, or by
adding a permanent broad scan.

Generation 2 covers the mosaic fix: an unchanged local render signature no
longer implies the selected media reached the cloud, so `synced` observations
holding desired, uploadable `cloud_id IS NULL` media become discoverable again
(`tests/test_cloud_sync_dirty_pending_images.py`,
`tests/test_cloud_sync_pending_image_repair.py`).

## Desired deletion flow

### Delete image everywhere

- Confirm when cloud data, measurements, annotations, or evidence are attached.
- Record explicit local deletion intent (`tombstone`).
- Mark the cloud row recoverably deleted (`deleted_at`).
- Keep identity and storage information for retry and audit.
- Remove cloud files only after the deletion state is confirmed.
- Do not hard-delete the row during routine sync.

### Remove only the cloud copy

This is separate from deleting the local image.

- Preserve local files and measurements.
- Keep a measurement-only record when required.
- Store explicit cloud-removal intent.
- Remove bytes after the new state is safely recorded.
- Show the resulting state to the owner.

The gallery checkbox and context-menu command share this lifecycle:

- `UPLOADED` + uncheck queues an unsynced tombstone and shows `DELETE_PENDING` immediately; the storage-excluded set gets the image id;
- recheck before sync cancels that tombstone, preserves the existing cloud ID, removes the image id from the storage-excluded set, and performs no upload or delete;
- a microscope photo whose measurements need its cloud row loses only its picture (next section) and is then `METADATA_ONLY`;
- after successful remote deletion, the checkbox remains unchecked and the synced tombstone yields `DELETED` with no cloud badge;
- recheck after `DELETED` preserves the historical tombstone, detaches the old identity, and explicitly restores exactly that image as a new cloud row.

### Release of a measured photo's picture

Owner decision 2026-12-24: removing the cloud copy of a measured microscope
photo, unticked on the desktop or deleted on the web, removes only its
picture. The row stays live as the metadata-only parent of its measurements,
which stay in the statistics and the spore mosaic.

- The client calls `release_observation_image_bytes` (sporely-web migration
  `20261126120000`) with an id of its own and the keys its row was read with.
  In one transaction the server clears the row's keys, the measurement and
  cover keys that name them, sets `metadata_purpose`, and retires the keys:
  no upload may use them again. The client then deletes exactly the returned
  `delete_keys` through the Worker (a missing object is done).
- **Desktop** (`utils/cloud_sync_impl/photo_release.py`, called by the
  removal sender for a photo whose measurements need its row): the photo's
  outstanding write is settled first and a review of it holds the release.
  What is asked for is stored in
  `settings["sporely_cloud_picture_release_<obs>_<img>"]` before the request, in
  the transaction that finds the removal still queued, and cleared when the
  objects are deleted; until then the removal stays queued, so a lost answer
  or a failed object deletion is finished by the next sync under the same id.
  Meanwhile the photo's measurements stay in the summaries and the mosaic. `row_changed` starts over with a new read. A
  photo the server will not release (`media_key_shared` and the like) keeps
  its picture, is ticked again, and is reported once. A photo ticked again
  while its release is unfinished: if the row still names the old keys the
  release is dropped once its request can no longer arrive (15 minutes after
  it was sent); if not it is finished, and the picture is uploaded to a new
  key. An unfinished release never answers for a newer picture of the row: it
  is finished first, and that picture gets a release of its own. Deleting the
  observation also deletes the objects of its unfinished releases. An
  original's key contains a random part, as a retired key cannot be used again.
  A photo still here whose only measurements are in the cloud is released too.
  Known limits: restoring a backup made around an unfinished release forgets
  its id or repeats its decision; a picture deleted on the web within the few
  seconds after it was uploaded over an unfinished release is uploaded again;
  a web deletion of the observation leaves the objects of an unfinished
  release; a key reservation that timed out and arrives only after the photo
  was unticked and downloaded leaves a row naming no object (unticking, syncing
  and ticking the photo uploads it); a phone photo kept here only as a cached copy is not uploaded
  again when it is ticked again.
- **Removed elsewhere** (`adopt_released_pictures`, at the start of every
  child pass: push, pull and measurement repair): a ticked microscope photo whose live cloud row
  names no picture, and which this desktop never recorded as metadata-only,
  had its picture removed elsewhere. It is unticked here; its local file and
  measurements stay. Otherwise the push would upload the picture again. An
  upload over a metadata-only row ends that record when the row names its key,
  before the bytes go, so an interrupted upload does not hide a later removal.
  Desktop 1.1.0 and older lack this rule, so **the web change ships after a
  desktop version that has it**. Ticking the photo again uploads it to a new
  key.
- **Web**: a photo delete reads the row and its measurements at click time. A
  microscope photo with measurements is released; every other photo is
  soft-deleted as before. A failed read deletes nothing. Rows without a
  picture are not shown or counted as photos.

### Delete observation everywhere (desktop pending-delete intent)

- Before deleting a cloud-linked observation locally, the desktop records the
  intent `sporely_cloud_observation_delete_pending_<cloud id>` in its database
  settings, valued with the owning cloud account id. The cloud delete follows
  the local delete; a failed or interrupted cloud delete is finished by the
  next write-enabled sync, and pull does not re-import the observation
  meanwhile.
- A pending delete is sent only when its recorded owner is non-empty and
  equals the signed-in account. An intent without an owner is never sent.
- An intent whose observation is linked to a local row again is void and is
  dropped without a cloud write.
- A delete intent never crosses a full restore: a backup does not carry
  pending-delete records and a restore drops any it finds, so a restored
  backup (stale or from elsewhere) cannot replay cloud deletes. Only keys that
  literally start with the prefix are delete intents. (Desktop, security
  audit F06, 2026-11-27.)

### Remote deletion discovered on desktop

- Record it locally without erasing the local original.
- Ask whether to accept the deletion, restore cloud data from local files, or remain local-only.
- Do not repeatedly re-upload without a user decision.

## Child-change detection (`updated_at` cursor)

Child rows (`observation_images`, `spore_measurements`) can change in the
cloud without their parent observation changing, which the observation-level
fast path would otherwise miss. Detection works as follows:

- **Server side** (migration `20260824120000`): `observation_images.updated_at`
  is set to `now()` by a `BEFORE INSERT OR UPDATE` trigger unconditionally,
  for every role — service-role and admin writes advance it too. Historical
  values come only from the migration backfill. A covering index
  `(user_id, updated_at, id)` supports the keyset probe.
- **Desktop probe**: each sync reads rows with `updated_at >= cursor_ts`
  (paginated, ordered `updated_at.asc,id.asc`) and applies a strict
  client-side tuple filter: a row counts as changed only when
  `(updated_at, id) > (cursor_ts, cursor_id)`, with ids compared
  numerically. Measurements use the same scheme on their own leg.
- **Forced pulls**: parent observations of changed child rows are passed to
  `pull_all` as forced ids, bypassing the unchanged-observation pruning for
  exactly those observations — never a blanket `full_pull`.
- **Cursor persistence**: the per-leg `(ts, id)` cursor (v2) is stored in
  desktop app settings and advances to the maximum inspected tuple only
  after `pull_all` succeeds.
- **Consequence — rule 24**: because the trigger stamps every UPDATE, any
  no-op PATCH the desktop issues during pull becomes next sync's "change".
  Sync-path writes must be skipped when the remote value already matches
  (e.g. `desktop_id` relink is guarded by an equality check).
- Hard DELETEs leave no cursor trace; they are covered by the periodic full
  child safety scan, not by the probe.

### One sync at a time (desktop, R2c)

Every desktop sync entry point (push, pull, Download from Cloud, the conflict
dialog's Apply, media materialization, "Upload again", "Import to this computer") and the
switch to another database folder run under one lock (`utils/cloud_sync_impl/sync_lock.py`): a re-entrant
process-wide lock and an operating-system file lock on
`<database>.sync-lock` (the database's real path, links resolved), so a second app instance on the same profile is
excluded too. A second entry point is refused (`SyncBusyError`) before it
reads or writes anything; Apply waits up to 30 seconds first. A database
the startup migration (`init_database`) has not migrated to its R2c markers
is refused too (`SyncMigrationMissingError`, its own status line): the
startup migration is the only place sync state is created or converted
(owner decision 2026-12-22; no first-use creation). Checks that
only protected one sync path against another are gone (the baseline-revision
recheck of an automatic commit); checks against the cloud changing (row
versions, baselines) and against the user's local edits (revision, B2
guards) stay, and so do Apply's checks against a sync that ran while the
dialog was open.

### Restoring the cloud database

A logical restore restarts every child `row_version` at 1, so a version a
desktop holds can name other content. This is an operational rule, not a
check: after a logical restore of production, no desktop syncs until its
child baselines were cleared (`DELETE FROM child_sync_baselines` on a backed-up
profile, app closed), after which every photo and measurement is classified
again without a baseline (equal rows are taken as they are, differing ones
are reviewed). The step has not been rehearsed: try it on a copy of the
profile first. A physical (point-in-time) restore keeps the versions but
moves them back; the same rule applies.

### Local sync state and the guarded commit (desktop, sync-integrity B2)

The desktop keeps what still has to reach the cloud as its own local state,
not as a stamped flag (sporely-py `database/observation_sync_state.py`,
`utils/cloud_sync_impl/sync_commit.py`). B2 changes no cloud request; the
web is unaffected.

- **User edits are recorded where they are made.** The model writers record,
  in the edit's own transaction, one intent per changed unit (the unit's new
  local value and the dependency values it was decided for: the identity for
  the assessment, the point for the country), and increment the observation's
  local revision. A child edit increments the revision and marks the
  observation child-pending. A time-of-day-only date edit and a value-identical
  write record nothing; `region_id` is preserve-only and never an intent.
- **Sync-owned writes are never user edits.** The pull's field apply, media
  materialization, adoptions, link repair and baselines record no intent and
  move no revision.
- **One guarded commit per sync result.** Every local commit a push, pull,
  resolution or materialization derives from what it read goes through
  `commit_sync_result`: the sync-owned field apply, the baseline, the retired
  intents, the review and the derived status, in one SQLite transaction,
  conditional on the revision, `cloud_id` and link generation it read. A user
  edit made after the read refuses it and holds the row, so the edit is never
  stamped synced (audit D3, S1). Before D3 such a push is not acknowledged at
  all (owner decision a): the baseline keeps its old value, and a later edit
  of the same unit can show a spurious conflict, never a lost edit. Two
  sync results from one read cannot both commit because sync entry points
  run one at a time (R2c; the guard's baseline-revision recheck went with
  it). A settle retires only the intents of units the sync sent or saw converge;
  a pull keeps the intents of local-only units, and with no baseline it never
  overwrites a unit that has a live intent.
- **Child writes a sync makes** (materialized media, image and measurement
  link stamps, adopted cloud image edits) are checked against the
  observation's guard in their own transaction and skipped once the user
  edited, unlinked or reset it; the next sync reads it again.
- **Separately selectable states.** Pending (intents, a hold, a review or
  child-pending), review, child-pending and the quota block are distinct;
  `sync_status` is derived from them in the same transaction. A review is its
  own state: an ordinary edit never clears it (audit D7). It ends with a
  resolution, or when a classification finds the sides converged. Media work
  is settled only by a push that sent media: a refresh push or Download from
  Cloud leaves it pending (audit S4). Cloud media still missing locally is
  pull work: its synced time is cleared so the next pull retries it.
- **Links.** Installing a link (after a POST, an adoption or an import) is
  guarded by the link generation, the local `sync_key` and an expected
  unlinked row, and commits with the judged baseline (audit S6). Unlinking
  and an account reset increment the link generation and clear the link, the
  intents, the reviews and the baseline in one transaction, so a request
  still running for the old binding cannot put a link back. An account reset
  also moves a database-wide binding generation: a sync that started before
  it commits nothing afterwards, and a row its pull created for the old
  account is removed again.
- **Baselines** live in the `observation_sync_baselines` table, bound to the
  observation, `cloud_id` and link generation they were stored for. They
  replaced the `settings` snapshots; the migration (one transaction, with a
  completion marker) moves them once, holds every row that was `dirty` (held
  and child-pending, so it is classified again) and turns each pending
  conflict-review marker into a whole-row review. The one-time repair script
  (`tools/sync_b2_repair.py`) reports, without writing, and with `--apply`
  records the units of held rows and of clean rows whose local value differs
  from the baseline.
- **Not in B2:** the attempt record, receipts and acknowledgement by unit
  (D3), the field registry (C1) and the classifier's use of intents (C2).

## Retry-safe sequencing

Image upload should proceed as:

1. create or identify cloud image row;
2. upload or verify cloud file;
3. patch cloud file address (`storage_path`);
4. save local cloud link (`cloud_id`);
5. update known-good baseline (`sync snapshot`).

Deletion should proceed as:

1. store explicit intent;
2. soft-delete cloud row;
3. remove cloud files;
4. retain the removal marker long enough to prevent accidental recreation;
5. purge permanently only through deliberate maintenance.

An interruption after any step must be recoverable by repeating sync.

### One write boundary (desktop redesign S2)

Every mutating request the desktop sends to the Sporely cloud (PostgREST
POST, PATCH and DELETE, every write RPC including `save_observation` and
`settle_save_attempt`, avatar storage and Worker uploads and deletes) is one
`sync_writer.send_once` under a `WriteTicket` that `sync_writer` alone
mints. The ticket binds the account, method, target (path and filter
query), payload digest (for an upload the staged bytes' digest and the
object key) and delivery; a request that differs from it is refused before
anything is sent. Each write path names its entry in the reviewed inventory
`sync_writer.LEGACY_PATHS`; a path not listed cannot write.

- A write is sent once. No transport retry, no redirect followed; the only
  resend is one after a 401 (answered before the statement runs) and a token
  refresh. A request without an answer, or a gateway's transient answer
  (429, 5xx without a SQLSTATE), raises a temporary error to its caller; the
  next sync decides from its own read. Reads keep their transient retry.
- A child INSERT without an answer is settled by its own `sync_key`: found,
  it is adopted; not found, the error goes to the caller (persisting the
  outcome as held is the redesign's S4 operation record).
- The app never writes storage with admin R2 credentials: calibration
  reference images go through the Worker like every other upload.
- Sign-in, token refresh and sign-out exchange credentials, not data, and
  keep the retried transport.
- A ticket is issued once and consumed by its delivery; each inventoried
  path covers only its methods and resource; the account is checked before
  every delivery (a refresh into another account is never resent); a
  write's answer is temporary only when it proves nothing (429, or 5xx
  without a SQLSTATE); a `returning` PATCH or a POST whose 2xx answer cannot
  be read is an unknown outcome. Read-only and Download-from-Cloud clients
  refuse every write at the same sender, the Worker's included.
- Stated limits of S2 (later stages or operator scope): the reference
  library's read RPCs that bump the server's rate-limit counters
  (`list_my_reference_sharing` and the public reference reads) stay reads:
  the counter is the server's bookkeeping, not the user's data; operator
  tools with admin or service-role credentials (`tools/`,
  `database/import_taxa_to_supabase.py`) are outside the app's boundary,
  which binds the signed-in session; a ticket binds the body and target but
  not the semantic headers (`Prefer`, the Worker's upload options), and an
  upload's file is hashed and then reopened to send; a mosaic row switched
  with a lost answer can leave the old atlas unreferenced. The S4 operation
  records take over the last three.

## Cloud → desktop taxonomy identity

The pull reads the cloud identity (`selected_sporely_taxon_id`, and
`taxon_identity_state` plus the preserved external tuple where the server has
the provenance columns; a server without them costs one retried read, once per
client) and maps it to ONE coherent local identity
(`_local_identity_columns_for_remote_claim`):

| Cloud row | Local identity written |
|---|---|
| selected Sporely ID present in the installed taxonomy-v2 artifact, with a non-Sporely provider tuple the artifact's authoritative resolver maps to that same concept (or to the concept a name association presents it as) | `sporely_v2` / `external_id_resolution` with that tuple, artifact canonical name and rank as snapshot, provenance naming the resolving release and the cloud tuple (`_verified_cloud_selection`) |
| selected Sporely ID present in the installed taxonomy-v2 artifact, otherwise | `sporely_v2` / `cloud_selected_unverified`, artifact canonical name and rank as snapshot, provenance naming the cloud state and the local release; a non-Sporely cloud tuple is kept beside it, flagged `cloud_provider_tuple_unverified` |
| selected Sporely ID absent from the installed artifact (release mismatch, pre-v2 install) | `external_unresolved` `(sporely, sporely_taxon_id, <id>)` — preserved, never a bound integer |
| `external_unresolved` with a complete tuple | the same tuple as `external_unresolved` |
| no identity | no identity |
| identity columns absent from the row | nothing — local identity untouched |

The provider tuple never enters the identity sync key: a selection compares as
`sporely:<id>` with or without it. The mapping runs where the identity is
applied: creating a local row from the cloud, a pull without a stored
snapshot, the owner's "use cloud" choice, and a three-way cloud-only identity
change (pull or push-side adoption). There, a local row holding the same
concept as `cloud_selected_unverified` is raised in place when the cloud row
proves it (a local-only write). A row whose cloud identity has not changed
since its baseline is not re-examined: the unchanged-observation fast path
stays a no-op, so such rows keep `cloud_selected_unverified` until the cloud
identity changes or the owner links them (Link / a picker selection). A
proven adoption of the cloud's own concept is no identity change to push:
both sides name the same concept, so the save carries no identity. Any other local identity for the
same concept is left as is.

Rules common to every write path:

- The local row already holding the same identity is never rewritten, so a
  picker-proven identity is not downgraded to the cloud token for the same
  concept.
- A cloud row without identity clears local identity only when the
  identification (genus/species) changed; absence is not evidence against
  local evidence for the same taxon.
- A bare integer is never stored (the persistence write boundary refuses it).

Creation (`_create_local_from_remote`) adopts the cloud identity. The
explicit "keep cloud" resolution adopts it too: the owner chose that side.
The automatic no-snapshot full apply does NOT overwrite a local claim (a
proven identity or a preserved non-Sporely tuple) that differs from a
non-empty cloud identity: nothing says which side changed, so it reports a
"taxon identity" review, keeps the row dirty, and stores the snapshot WITHOUT
the identity, leaving the identity baseline unknown so every later pull and
the push preflight keep classifying the disagreement as a conflict. The
three-way reconciliation of existing rows is described in the next section.

## Identity in change detection

The identity is the virtual observation field `taxon_identity`. It is never a
cloud column and never sent as ordinary fields: pushing it means the identity
operation of `save_observation` (D0 §4), which asserts a concept only for a
proven identity. All sides use one key vocabulary
(`sporely:<id>`, `external:<source>:<namespace>:<id>`, or
`external2:` with `%` and `:` escaped in each column as `%25` and `%3A`
when a column holds either, `""` for none):

- **remote** — `selected_sporely_taxon_id`, else a complete
  `external_unresolved` tuple, else `""`; a row without identity columns has
  no key and is ignored by every rule below;
- **baseline** — the key recorded in the stored snapshot; a snapshot stored
  before this rule has none (**unknown**, distinct from `""`);
- **local** — proven and `cloud_selected_unverified` IDs as `sporely:<id>`; an
  unconfirmable cloud Sporely ID preserved as `(sporely, sporely_taxon_id, id)`
  also as `sporely:<id>` (so holding it is no perpetual difference); other
  external tuples as `external:…`; a legacy integer as `legacy:<id>` (never
  equal to a cloud value).

A local **claim** is a proven identity or a preserved non-Sporely external
tuple; everything else (legacy, cloud-derived, manual text, none) is not the
desktop's own evidence. "Identification edited locally" means genus or species
is a local-only or conflicting field.

`_classify_identity_sync_change`, in order:

1. Local key equals remote key → nothing (`shared` if both moved from the
   baseline).
1a. **Desktop resolution of the cloud's own tuple** → **local-only**, when all
   hold (`_local_identity_resolves_remote_tuple`): the cloud row holds only an
   unresolved provider tuple; the local identity is proven by
   `external_id_resolution` of exactly that persisted
   `(source_system, namespace, external_id)`; local and cloud genus and species
   are non-blank and equal; the installed release still maps the tuple to the
   local ID (any failure: no); the identification is not edited locally; and
   the local identity is not the one a known baseline records (the cloud moved
   away from an unchanged desktop identity, so that cloud change wins below).
   Both sides then name the same identification, the desktop with more
   evidence, and the identity operation upgrades the cloud row. The no-snapshot pull keeps the
   local proof, stores the observed cloud row (tuple included) as baseline and
   leaves the row pending for that push; a later cloud clear or change then
   reads as a conflict. Anything else follows the rules below (2026-12-01: 33
   observations whose old-release IDs the cloud had replaced with NorTaxa
   tuples, and which the 30 October backfill resolved, looped dirty as false
   conflicts).
1b. **Refused by the cloud release** → **nothing**, when all of these hold
   (`_refused_identity_settled`):
   - the local identity is proven, and the identification (genus/species) is
     not edited locally;
   - the cloud row carries its identity columns, and its identity is the one
     the known baseline records (the cloud has not moved);
   - the cloud holds no identity, or a provider tuple the installed release
     resolves to the local Sporely ID. A cloud row naming a different concept
     is never settled;
   - the last push recorded that the cloud's release refused exactly this
     local identity, with its provider tuple, while the cloud held exactly
     this identity.

   `save_observation` refuses a Sporely ID missing from the cloud's active
   release, or preserves the provider tuple in the same call (`refused`,
   `preserved_unresolved`, `enrichment_refused`; D0 §4.2), and the desktop
   records the pair (`record_identity_release_refusal`,
   `utils/cloud_sync_impl/identity_refusals.py`): the local setting
   `sporely_cloud_identity_release_refusal_<cloud id>`, never sent to the
   cloud, removed by Reset cloud link. Creation phase 2 is answered like
   any save and records its outcome at once. An identity operation the
   cloud applies (`identity_outcome: applied`) and a save of a row whose
   local identity is no longer proven (cleared or unproven) remove the
   record; a cloud row holding the local Sporely ID does not by itself
   (`enrichment_refused` records exactly such a same-ID pair, so the
   enrichment is not repeated). The push classifies through
   `_analyze_observation_field_changes`, which applies the same rule to the
   cloud row it read, and without that row it never applies it. `sync_status` plays
   no part: the pull stamps rows synced without a push (media retry), so it
   proves nothing about the identity write.
   Limitation: a settled pair is not a change, so when the cloud release
   later gains the ID nothing resends the identity by itself; the desktop
   does not yet read `get_active_taxonomy_release` to resend a recorded pair
   when the release changes (D0 §4.2).
   2026-12-13: 32 observations resolved from the cloud's NorTaxa tuple and 2
   picker picks re-dirtied on every full pull, because the cloud's scoped
   release holds none of their IDs; a row the pull leaves dirty also keeps its
   old snapshot, so the next full pull compared it again.
2. Unknown baseline:
   - local claim and a remote identity that differs → **conflict**;
   - proven local, nothing in the cloud → **local-only** (the save asserts
     it, with a stored snapshot that predates identity; with no stored
     snapshot at all the linked save sends nothing and opens review);
   - otherwise a non-claim local adopts a non-empty remote identity
     (**remote-only**) unless the identification is edited locally.
3. Known baseline: remote changed = remote ≠ baseline; local changed = local
   claim ≠ baseline.
   - remote changed and (local changed or identification edited locally) →
     **conflict**;
   - remote changed → **remote-only** (adopt, per the mapping above);
   - local changed and proven → **local-only**; an unpushable local claim is
     left alone, so it never keeps a row dirty.

Push (`push_all`, which runs before pull) obeys the same classification.
A remote-only identity is not sent: the save's acknowledged row applies it
locally in the transaction that consumes the attempt (D3), so local identity
and baseline agree and a stale local identity can never read as a local
change for the next push to re-assert. With no stored snapshot, a
disagreement that would be a conflict is not sent; it is reported and left
for review, and its identity baseline stays unknown, so the next preflight
blocks again. With a snapshot that predates identity, a proven desktop
pick the cloud lacks is still asserted. With no stored snapshot at all,
the D3 desktop's linked save sends nothing: every difference opens review,
and only a recorded visibility narrowing goes out.

A cloud row without identity clears local identity when three-way
reconciliation (or the owner's explicit choice) says the cloud cleared it
since the baseline; only the baseline-less full apply treats absence as "no
evidence" while genus/species are unchanged.

Consequences in the existing machinery: remote-only applies through
`_apply_remote_observation_fields(fields={'taxon_identity'})`; a conflict
blocks the snapshot advance, holds the row and keeps the identity out of the
push until the review (`get_conflict_detail` shows a "Taxon identity" row;
"this device" resolves through the resolution's save, "Sporely Cloud" through
the pull mapping);
the full pull's `_remote_snapshot_has_meaningful_changes` treats an
identity-only cloud change as a change, and the fast pull's candidate test
(`row_version`, the child-change cursor and its retry conditions) sees it
because the identity change moves `row_version`; the push's
`_analyze_observation_field_changes` counts a proven identity the baseline
does not record, so a desktop pick is never cleared as "no real change"
before the save is built. A pre-identity snapshot
reconciles once and is then recorded.

Regression: `tests/test_cloud_identity_change_detection.py`,
`tests/test_cloud_identity_pull.py`, `tests/test_cloud_identity_fail_closed.py`.

## Red List follows the identification it assesses

A Red List category is an assessment of one taxon. It must never become the
current value of an observation whose committed identification is a
different taxon.

- The observation dialog restores the Red List only from the persisted
  columns. `ai_state_json` is provider/UI history (the per-image prediction a
  user highlighted), not the committed identity, and its category is never
  borrowed. Regression: `tests/test_red_list_ai_history_not_promoted.py`.
- A push never fills local NULL Red List columns from the cloud row (the D3
  desktop removed the AI and Red List gap-fill, audit §8 item 11). A save
  carries only the units the user changed; a taxon replacement carries its
  assessment: the user's, the cloud's restated for the same taxon in other
  letters, or an explicit clear (D0 §4.4), so a previous taxon's category
  never travels with a new identification. A cloud-only Red List change is
  applied locally from the acknowledged row.
  Regression: `tests/test_red_list_push_merge_follows_identification.py`.

Found in the taxonomy-v2 closeout observation-917 integrity round-trip.

## Public, Android, and owner display

Public galleries should show only active rows with usable cloud files. That is correct for a deliberate measurement-only record, but not enough for diagnosis.

Owner/admin reads must distinguish:

- active image with valid bytes;
- deliberate measurement-only record;
- active row with unexpectedly missing bytes;
- recoverably deleted image;
- permanently purged image.

Public read functions (`RPCs`) may hide measurement-only and broken images, but must not turn accidental data loss into an invisible success.

## Incident: missing photos after 3 August 2026

### Root cause

The desktop began reading:

`artsobs_publish_excluded_image_ids_<observation_id>`

as both an external-publication choice and a Sporely Cloud media-storage choice.

### Field-photo failure

- Unchecked images were omitted from `prepared_items`.
- The sync loop protected only rows in prepared or explicitly protected sets (`kept_cloud_ids`).
- Other existing rows were classified as stale.
- Stale cleanup deleted cloud files, hard-deleted cloud image rows, and cleared local `cloud_id` values.

Local files remained, but Android/web had no cloud image row to display.

### Microscope-photo failure

Measured microscope rows were sometimes retained for foreign-key links, but unchecked images could be converted to metadata-only anchors:

- derivative and companion-original files were removed;
- `storage_path` and `original_storage_path` became null;
- `deleted_at` remained null.

Public image queries intentionally hide rows without `storage_path`, so the photo disappeared while measurements remained.

A follow-up prevented automatic re-upload after this conversion. It stopped an orphan-upload loop but did not restore removed bytes.

Reported examples include Mica cap, Boletales, and *Mycena haematopus*. These are audit starting points, not a complete list.

## Incident: truncated bulk reads, August 2026

A bulk image-metadata fetch issued one unpaginated PostgREST GET for the
image rows of many observations at once. The server silently capped the
response at its row limit (1000 rows) while returning HTTP 200, so the
client treated a truncated collection as the complete remote state. Effects:

- newly pulled observations whose image rows fell past the cap appeared to
  have zero images;
- the diff against local state produced false "cloud removed local image
  files" conflicts.

The repair made `_get_paginated` the canonical bulk reader: explicit
`limit`/`offset` paging until a short page, a mandatory deterministic
`order=` clause with `id.asc` tie-breaker, and hard failure (no partial
result) when any page errors. Batched `in.(…)` queries additionally
paginate each batch — batching bounds URL length and is not a substitute
for pagination. Safety rules 14–17 encode the lessons; regression tests
live in `tests/test_cloud_download_only.py` (desktop), including the guard
that a page failure can never yield a page-1-only snapshot.

## Incident: duplicate cloud observations after pull-only import, August 2026

Observations imported by Download from Cloud carry a valid local `cloud_id`
while the remote `desktop_id` remains NULL (pull-only performs zero cloud
writes, so the reverse link is deliberately not written back). The desktop
push path resolved identity only by the reverse link: when such an
observation later became dirty, the `desktop_id` lookup found nothing, the
client POSTed a new cloud observation, and the caller overwrote the correct
local `cloud_id` with the duplicate's id. The next pull then saw the original
cloud row as unlinked and imported it as a second local observation. Fourteen
duplicate cloud observations were created before the defect was found.

The repair established a canonical push-identity resolver: a verified local
`cloud_id` is the primary identity (PATCH, never POST); the reverse
`desktop_id` link is recovery-only and must match uniquely; disagreement or
ambiguity fails safely and keeps the observation retryable. Safety rules
20–23 encode the lessons; regression tests live in
`tests/test_observation_push_identity.py` (desktop).

## Repair plan

### Phase 0 — stop further damage (shipped)

Desktop (`sporely`):

- Disable stale-row deletion in ordinary image sync.
- Make omitted upload candidates harmless.
- Preserve all active linked cloud images in `kept_cloud_ids`.
- Stop publication checkboxes from converting existing images to metadata-only state.
- Stop metadata-anchor helpers from deleting cloud bytes.
- Keep explicit tombstone processing separate; pause it too if old markers cannot be trusted.

Operations:

- Avoid affected desktop sync builds on important data.
- Back up local SQLite before repair.
- Export affected cloud image rows.
- Preserve sync logs from 3–4 August 2026.

### Phase 1 — read-only evidence report

Report per observation/image:

- local and cloud observation IDs;
- local and cloud image IDs;
- image type and order;
- local file existence;
- `cloud_id` and local tombstone state;
- `deleted_at` and `purged_at`;
- `storage_path` and `original_storage_path`;
- actual cloud-file existence;
- measurement count;
- last sync time and source app version.

The audit must be dry-run and non-mutating. Run it first on reported observations, then all observations touched by affected desktop versions.

### Phase 2 — make cloud selection explicit (Stage 1 shipped)

Stage 1 implemented on desktop:

- The gallery "Keep image in Sporely Cloud" checkbox now persists to a dedicated per-observation setting `sporely_cloud_image_storage_excluded_ids_<obs>`, separate from `artsobs_publish_excluded_image_ids_<obs>`.
- A canonical predicate `cloud_image_bytes_desired(observation_id, image_id)` is the single source of truth for whether cloud image bytes should be sent for one local image.
- `SporelyCloudClient.upload_image_file` and `SporelyCloudClient.upload_original_image_file` refuse to send bytes for an image the user has unchecked, raising `CloudImageBytesNotDesiredError`. The gate fails closed on missing identity: normal-path callers must pass valid `observation_id` and `image_id`; recovery flows opt in by passing `recovery_authorized=True` (the only intentional exception, waiving the identity requirement for auditability).
- `image_push.bytes_owed` and `push_photo_bytes` (before the upload and before the original) gate every byte upload with the same predicate.
- Identity repair (`_associate_persisted_cloud_images`) is decoupled from the checkbox and works by unambiguous `desktop_id` match.
- A non-destructive initializer `_initialize_cloud_image_storage_desired_state_for_observation` seeds the storage-excluded set on the first sync path (invoked at the start of a media push's photo pass, `child_reconcile.reconcile_child_photos`, before any anchor or byte decision) — not on gallery open — so background/headless sync cannot upload the full local microscope set for an observation the user has never viewed. It is now a thin alias of `_ensure_cloud_image_storage_intent_initialized`, the canonical per-image intent-ledger entry point (see "Storage of desired cloud image-byte state" above). UI still calls the same initializer for display consistency but is not required for correctness. Per-image seeding rules follow the ledger semantics: uploaded images stay desired; delete-pending / deleted images are excluded; local-only field images stay desired; each local-only microscope image is decided on its own — the retired group-freeze rule (per-magnification sparse default gated on whether any image in the group already had a cloud identity) is gone. Since 2026-11-15 a local-only microscope image defaults to excluded; the one-per-magnification keeper for new groups is gone too.
- Byte-upload ordering invariant: `cloud_image_bytes_desired` is absence-based and does not consult the ledger, so every byte-upload path MUST run `_ensure_cloud_image_storage_intent_initialized` before evaluating desiredness. Enforced at the start of the media push's photo pass (`reconcile_child_photos`) and at the dirty scan.
- Legacy Artsobs publication exclusions are not migrated into the new set.
- The reason enum split: `PENDING_REASON_EXCLUDED` remains for internal `excluded_ids` arguments; the new `PENDING_REASON_NOT_DESIRED_BY_USER` reports gallery-desired-state rejects.

Not yet:

- Fold gallery UI to expose the checkbox as a Sporely Cloud state control (already the case) with matching help text and audit surface.
- ~~Move Artsobservasjoner/iNaturalist publication selection to its own, separately-scoped UI decision surface with its own default rules.~~ Decided otherwise on 2026-11-15 (owner): publication follows the cloud selection, one checkbox (see "External publication follows the cloud selection").
- Surface any legacy `artsobs_publish_excluded_image_ids_<obs>` values that correspond to visible cloud photos as audit hints without mutating cloud state.

### Phase 3 — repair desktop image algorithm (future work)

Desktop:

- Build `kept_cloud_ids` from every active cloud row that maps to an existing local image.
- Use `prepared_items` only for upload work.
- Remove "delete every remote row not kept" from ordinary sync.
- Process tombstones in a separate deletion phase.
- Use soft deletion before file cleanup.
- Never clear a valid `cloud_id` because the current run uploaded no bytes.
- Make metadata-only anchor creation explicit and non-destructive.
- Advance snapshots only after all required image operations succeed.

### Phase 4 — harden cloud and clients

Web/cloud (`sporely-web`):

- Keep public galleries limited to usable files.
- Add owner/admin diagnostics for measurement-only, broken, and deleted states.
- Add non-mutating file-existence verification.
- Make media deletion retry-safe and observable.
- Add state fields only if existing fields cannot distinguish intentional measurement-only state from broken or deleting state; do not add fields merely to hide an algorithm bug.

### Phase 5 — recover data

Only after the safety fix is deployed:

- **Hard-deleted field row:** recreate or relink by stable identity, re-upload from trusted local source, restore metadata/order, and stamp `cloud_id` after verification.
- **Pathless microscope anchor that should have bytes:** upload derivative, patch `storage_path`, preserve cloud image ID and measurement links, and restore `original_storage_path` only when policy allows.
- **Erroneous tombstone:** clear only when evidence proves it came from the regression; preserve genuine deletion.
- Verify cloud-file existence, identity, client visibility, and baseline updates for every recovered image.

### Phase 6 — regression tests

Desktop tests must prove:

- unchecked existing field images keep local row/bytes and queue only cloud deletion;
- unchecked existing microscope images keep local row/bytes, measurements, and annotations;
- rechecking an unsynced delete cancels it without upload or remote deletion;
- rechecking a completed delete uses image-specific explicit restore without touching live siblings;
- omission from `prepared_items` is not stale/deleted;
- every active linked image enters `kept_cloud_ids`;
- explicit tombstone deletion still works;
- soft deletion precedes cleanup;
- repeated unchanged sync performs no writes/uploads/deletions;
- interrupted upload or deletion recovers safely;
- missing cloud files are reported, not silently deleted;
- conflicts cover observation, image, measurement, and deletion changes;
- recovery copies never overwrite local originals;
- `cloud_image_bytes_desired` returns the correct answer for every state (uploaded, delete-pending, deleted, local-only field, local-only microscope with and without measurements);
- `SporelyCloudClient.upload_image_file` and `SporelyCloudClient.upload_original_image_file` raise `CloudImageBytesNotDesiredError` for undesired images and pass for desired ones;
- identity repair runs even for undesired images;
- legacy `artsobs_publish_excluded_image_ids_<obs>` values do not migrate into `sporely_cloud_image_storage_excluded_ids_<obs>`.

Web/cloud tests must prove:

- public functions hide deliberate measurement-only rows;
- owner/admin diagnostics expose deliberate and broken no-file states;
- restored images appear in Android/web queries;
- soft-deleted rows remain hidden;
- media deletion is retry-safe;
- storage keys remain owner-scoped.

### Phase 7 — release and monitor

- Ship the desktop safety hotfix before bulk recovery.
- Release read-only audit before write-capable recovery.
- Require dry-run reports and explicit approval for recovery batches.
- Record restored rows/files, intentional metadata-only rows, genuine deletions, missing local sources, and unresolved conflicts.
- Monitor hard deletes, file deletes, null `storage_path`, recovery counts, and source app versions.

## Definition of done

- Ordinary sync cannot delete a row or file without explicit intent.
- Publication selection and cloud deletion are separate.
- Existing field and microscope photos survive unchecked publication state.
- Measurement-only records are deliberate and diagnosable.
- Affected observations have been audited and recoverable media restored.
- Genuine deletions remain deleted.
- Repeated sync is retry-safe and causes no extra changes.
- Android and web show restored photos.
- Both repositories contain matching docs and regression tests.

## Repository responsibilities

### Desktop (`sporely`)

Owns local originals, SQLite state, three-way comparison, conflict blocking, upload preparation, ID links, tombstones, measurement/calibration sync, recovery from trusted local files, and desktop tests.

Primary areas:

- `utils/cloud_sync.py`
- `utils/cloud_sync_impl/sync_writer.py` (the one write boundary)
- `ui/observations_tab.py`
- `ui/main_window.py`
- `ui/image_gallery_widget.py`
- `database/models.py`
- `tests/test_cloud_sync_*.py`
- `tests/test_cloud_image_bytes_desired.py`
- `tests/test_cloud_storage_desired_initializer.py`
- `tests/test_observations_tab_cloud_sync.py`

### Web/cloud (`sporely-web`)

Owns schema and access rules (`RLS`), public/owner functions (`RPCs`), Android/web display, media worker behavior, diagnostics, and web/cloud tests.

Primary areas:

- `supabase/migrations/`
- `supabase/tests/`
- `src/images.js`
- `src/sync-queue.js`
- `supabase/functions/`
- observation gallery code.

## Destructive-change checklist

Every pull request that can remove a cloud row or file must state:

- What explicit user action created deletion intent?
- Where is that intent stored durably?
- Is the database change recoverable (`soft delete`)?
- What happens if cleanup fails or the app crashes after each step?
- Can retrying delete anything extra?
- Which test proves an omitted upload candidate is preserved?
- Which test proves publication selection is not deletion consent?
- How can the owner audit and recover the result?
- Were both copies of this contract updated?

## Private ingestion and location provenance (not deployed)

Migration `20261012105630_ingestion_location_provenance.sql` adds nullable
`observation_images.ingest_method` and observation `location_source` /
`location_status`. These are owner diagnostics, excluded from existing public
views/RPCs. Historical and unsupported-client values stay NULL; ingestion is
into Sporely and does not identify the photographing device. `gps_source`
continues to identify the contributing image separately. Client-reported
values are diagnostics, never authorization claims.

| Field | Values | NULL means |
| --- | --- | --- |
| `observation_images.ingest_method` | `sporely_camera`, `system_camera`, `web_camera`, `native_picker`, `web_file_picker`, `unknown` | historical row or client without provenance |
| `observations.location_source` | `device_gps`, `image_exif`, `manual`, `none`, `unknown` | no attribution (historical, legacy client, or invalidated by a legacy coordinate change) |
| `observations.location_status` | `acquired`, `disabled`, `denied`, `timeout`, `skipped`, `unavailable`, `unknown` | as above; always NULL together with `location_source` |

`unknown` means a provenance-aware client could not classify a new operation;
it is not a substitute for NULL.

### Server rules

The coordinate bundle is latitude, longitude, altitude and accuracy. Ordinary
UPDATEs changing any actual bundle value invalidate both location fields to
NULL, including direct writes resending unchanged enum labels. Unrelated edits
and value-identical coordinate resends preserve attribution. Complete pair and
coordinate compatibility checks apply to new provenance; legacy NULL pairs do
not impose new restrictions on historical coordinates:

- `acquired` requires valid latitude/longitude and a source of `device_gps`,
  `image_exif`, `manual` or `unknown`;
- every other status requires all four bundle values NULL and a source of
  `none` or `unknown`.

Released aware clients call owner/RLS-enforced `set_observation_location`
with all seven arguments (observation ID, four coordinate values, source,
status). It locks the owner row, updates coordinates with ordinary
invalidation, then sets the validated pair within the same transaction.
Same-value retries make no writes. A failing second write rolls back both.
That RPC uses no bypass flag and no definer privileges. The same enum pair
may legitimately be kept for new coordinates (a new `device_gps`/`acquired`
fix). The RPC does not collect GPS or classify client actions. The D2 web and
the D3 desktop send location changes as the `p_location` operation of
`save_observation` instead: `set_point` for the bundle (D0 §5.1) or
`annotate_point` for a pair or country at an unchanged point (D0 §5.2).
`save_observation` is `SECURITY DEFINER`, performs its own caller and owner
checks, and applies the same pair rules. An INSERT may carry a compatible pair together
with its coordinates; INSERTs without the fields store NULL/NULL.

### Location outcome semantics (frozen transitions)

The pair describes the saved observation's current coordinates. Valid
selected coordinates use `acquired` and their actual source. Without
coordinates the status is the latest meaningful acquisition outcome of the
current session at save: continue-without-location preserves `denied`,
`timeout`, `unavailable` or `disabled`; `skipped` is used only when no such
outcome was observed, or when coordinates are deliberately cleared through
the aware operation (`none`/`skipped`). A successful selected fix supersedes
earlier failures; a failed attempt never replaces valid selected coordinates
or their source. Session state never borrows an outcome from an earlier
session, and stale asynchronous results are ignored. Status is not inferred
where acquisition was never observed. The full table is in
`docs/plans/active/2026-10-12-ingestion-location-provenance.md`.

### Web client behavior (Stage 3)

- **Session outcome.** `geo.js` records the classified outcome (permission
  denied → `denied`, preference disabled → `disabled`, timeout → `timeout`,
  position unavailable/unsupported/invalid fix → `unavailable`, other errors →
  `unknown`) in `state.captureSessionLocation.outcome`, scoped by a generation
  that changes only when a capture session starts or ends. Re-beginning the
  same session (preflight "continue" after a denial) keeps the outcome. Every
  acquisition (permission query, position request, watch, acquisition timer)
  belongs to the generation in which it started: a continuation that completes
  after the session changed may update the device-global permission but never
  the session's fix, outcome or acquisition state, and a request whose session
  ended during its permission check does not start. Within one session,
  overlapping attempts are ordered: each request, watch, standalone permission
  check or preference/unsupported observation takes an increasing attempt id,
  and only the newest attempt may record a failure outcome or reset acquisition
  state, so an older attempt completing after a retry cannot replace the
  retry's outcome. A superseded attempt whose permission check resolves late
  starts no acquisition and does not change acquisition status; only the
  device-global permission value is updated. A superseded attempt's successful fix still counts as a
  device fix. Global `state.location.error` is never used as provenance.
- **Save decision (review screen).** Selected coordinates → their source +
  `acquired`. Location preference disabled at save → `none`/`disabled`. The
  location sheet's "Continue without location" (or an earlier continue in the
  same session) → `none` + session outcome, else `skipped`. A successful
  "Try again" saves `device_gps`/`acquired`.
- **Coordinate sources.** `geo.js` tags each fix it accepts into the session
  as `device_gps`; a session fix and photo snapshots keep the source recorded
  with them (a restored pre-provenance fix stays `unknown`). GPS read from an
  original photo's EXIF (pickers, system camera — including the native New
  Find camera path, with late hydration that Save awaits) is `image_exif`. Sporely Cam writes GPS EXIF only from the location
  Sporely hands it, so its EXIF carries that location's source (`unknown` if
  none was handed over). In live review the selected coordinate (the more
  accurate of session fix and first photo with GPS) decides the source; a
  missing accuracy is unknown, never better than a measured one (ties keep the
  session fix), and an unmeasured accuracy or altitude is saved as NULL, not 0; in
  import groups it is the first photo with GPS. Late EXIF hydration changes the
  source only when its coordinates become the selected location.
- **Imports.** An imported review never observed acquisition: with coordinates
  it saves their source, without coordinates it saves a NULL pair. A
  multi-group import saves `none`/`skipped` only for groups the user explicitly
  confirmed saving without any location; a group with only a place name stays
  NULL.
- **Persistence.** Per-photo GPS source and the session outcome survive review
  drafts; per-photo source and the group source survive persisted import
  sessions. Drafts and sessions written before provenance restore with no
  outcome and an `unknown` source for existing coordinates.
- **Queue.** The pair travels on the queued observation payload and is
  inserted atomically with the coordinates in the single observation INSERT.
  An incomplete or incompatible pair is dropped (NULL/NULL) before the insert,
  so provenance can never block an upload. Legacy queue items carry no pair.
- **Manual location.** The find-detail map picker saves the point as
  `manual`/`acquired` with NULL altitude and accuracy: since D2 as the
  `set_point` operation of `save_observation`, before D2 through
  `set_observation_location`. The web app has no coordinate-clearing UI; an
  aware clear must send `none`/`skipped`.
- **Adding photos** to an existing find writes image rows only (with their own
  `ingest_method`) and never touches the find's coordinates or provenance.
- **Pre-migration targets.** A queue INSERT rejected for missing provenance
  columns is retried once without the pair; a missing RPC falls back to a plain
  owner-filtered coordinate update. Any other error (CHECK, non-owner) is
  surfaced, never retried as a legacy write. D2 removes both fallbacks: the
  queue sends its frozen INSERT once, and the map pick saves through
  `save_observation` (see "Web observation writes through `save_observation`
  (D2)").

### Desktop requirements (Stage 4 implements against this)

The desktop client (`sporely`) must:

1. **Store** `location_source` and `location_status` on its local observation
   and `ingest_method` on its local image records, nullable, as text received
   from the cloud. Do not validate, remap or default them on pull.
2. **Pull** the three fields from owner base-table reads. Absent keys (a target
   or projection without the columns) leave local values unchanged; an
   explicit NULL is stored as NULL. Public views never carry them.
3. **Merge** `location_source`/`location_status` as members of the coordinate
   bundle (latitude, longitude, altitude, accuracy, source, status): the bundle
   moves as a unit in three-way comparison, never field by field. Comparisons
   are NULL-safe; NULL and an absent key are equal. A sync snapshot written
   before provenance (no provenance keys) treats the baseline pair as equal to
   the current cloud pair, so adopting the cloud pair is not a local change and
   produces no push.
4. **Preserve on unrelated edits.** Ordinary observation writes never change
   `location_source` or `location_status`: a released client's direct write
   never includes them, and a D3 desktop save sends a location operation
   only for a changed point or country. A country-only edit is an
   `annotate_point` without a pair at the cloud's point, or, where the cloud
   has no point, a no-point `set_point` that restates the cloud's recorded
   no-location pair (`none`/`denied`, `none`/`skipped`, ...). Value-identical
   coordinate resends are allowed but should be avoided by comparing before
   writing.
5. **Coordinate changes.** A desktop coordinate change whose origin the desktop
   knows (manual entry → `manual`/`acquired`; image EXIF → `image_exif`/
   `acquired`; deliberate clear → `none`/`skipped`) must send that pair with
   the coordinates (`set_point` of `save_observation` since D3;
   `set_observation_location` with all seven arguments before). Any other
   coordinate change sends no attributed pair and accepts NULL/NULL; the
   desktop must not guess a pair. (`set_point` requires both keys, so the
   D3 desktop sends them as JSON null, which the server stores; a released
   desktop's direct write leaves them to the invalidation trigger.) After either write the
   baseline records the resulting server pair.
6. **First upload.** A new cloud observation INSERT may include a compatible
   pair with its coordinates when the desktop knows it; otherwise it omits both
   fields. Desktop-created images omit `ingest_method` (NULL) in the initial
   release.
7. **Images.** `ingest_method` is preserved cloud→desktop→cloud and never
   PATCHed by the desktop: reservation, re-upload, metadata-anchor promotion
   and identity repair keep the existing row value and do not resend it.
   `gps_source` remains the contributing-image designation and is unrelated to
   `ingest_method`.
8. **Zero-write paths.** Download-from-Cloud and no-op sync remain strictly
   zero-cloud-write; pulling or adopting provenance never causes a cloud write,
   media upload, media-key change or child media-version bump.
9. **Validation.** Any pair the desktop writes must satisfy the server rules
   above before it is sent; an invalid pair is not sent.

Older desktop clients without this support keep working: they preserve
provenance on unrelated edits, and the server invalidates it on their actual
coordinate changes. No image byte upload, media-key change or child
media-version bump is required merely to assign location provenance.

### Desktop implementation (sporely-py Stage 4)

How the desktop meets the requirements above, against sporely-web
`feature/photo-provenance` at `1029975`:

- **Storage.** SQLite `observations.location_source`/`location_status` and
  `images.ingest_method` are nullable TEXT, added by `database/schema.py`. The
  local pair is part of the coordinate bundle: `ObservationDB.update_observation`
  stores an explicitly passed pair (NULL included) and otherwise clears it
  whenever latitude or longitude actually changes (sync GPS tolerance), the
  local mirror of the server trigger. A stale pair therefore never describes
  new coordinates, and a writable local pair always means the desktop
  attributed the current coordinates.
- **Reads.** Observation reads select the pair, `gps_altitude` and
  `gps_accuracy`, and image reads select `ingest_method`, from the owner base
  tables; a target rejecting the provenance columns is re-read without that
  group once per client (as for identity provenance).
- **Snapshots and merge.** The baseline records the pair, altitude and
  accuracy only when the cloud row carries them. Comparison skips the pair
  entirely for a cloud row without the columns; a baseline without it uses the
  current cloud pair. The desktop stores no altitude or accuracy: a cloud
  change to them (against a baseline that recorded them) is a cloud bundle
  change, and their local absence is never a local change. Latitude,
  longitude, altitude, accuracy and the pair are one bundle: changed on both
  sides it is a conflict on the coordinates unless both sides hold the same
  latitude/longitude (shared; the cloud pair is taken). The local pair alone is never
  a local change: where local coordinates are not a pending change, a
  differing cloud pair is adopted by a local write only, including on the
  fast pull and in Download from Cloud. Applying cloud coordinates applies the
  cloud pair with them.
- **Attribution.** The Observation details dialog attributes a coordinate
  edit made in it: coordinates equal to those last applied from a photo's EXIF
  are `image_exif`/`acquired` — a new observation whose coordinates Prepare
  Images took from a photo imported in that session (the GPS the file's own
  EXIF held at import, not values typed over it in Prepare Images, of a file
  without a stored image row; stored or cloud-materialised images can carry
  Sporely-written GPS and never count) opens attributed to it, and that photo's
  EXIF stays the reference for later edits in the dialog; a deliberate clear of an existing
  observation is `none`/`skipped`; any other change (typed values, map link)
  is `manual`/`acquired`. A new observation whose coordinates were typed in
  Prepare Images (and are not that EXIF) opens `manual`/`acquired`.
  Unchanged coordinates keep the pair the opened
  record holds for them; a new observation saved without coordinates stays
  unattributed. An attribution survives an Edit Images detour (details dialog
  → Prepare Images → details dialog, for new and existing observations) while
  Prepare Images keeps those coordinates; if Prepare Images replaces them the
  change is of unknown origin, except that a new observation attributes them
  as above on reopening. Prepare Images itself and every other coordinate
  writer do not attribute.
- **Push.** A changed point of an existing observation is the `set_point`
  location operation of `save_observation` (D3, D0 §5.1;
  `build_location_operation`), with NULL altitude and accuracy (the desktop
  stores neither) and the local pair when it is writable for the new
  coordinates; otherwise it sends `source` and `status` as JSON null (both
  keys are required) and the server stores NULL/NULL. A country sent
  without its point is bound to the cloud's exact point (`annotate_point`,
  no pair), or sent with a no-point `set_point` when the cloud has none,
  carrying the cloud's recorded no-location pair (NULL/NULL only when the
  cloud holds no valid one). Where the server clears `region_id` (a move,
  or a sent country that changes), the acknowledgement takes the cleared
  region locally with the acknowledged country. A new observation INSERT carries a writable pair, retried once without
  it on a target lacking the columns. The baseline is the save's acknowledged
  row.
- **Conflict review.** The review classifies the coordinates with the same
  bundle rule (one-sided bundle changes are automatic decisions; a two-sided
  one lists latitude and longitude as one choice). A plan applies one side to
  both coordinates and refuses mixed sides. Taking the cloud side applies its
  pair with the coordinates; keeping this device's side sends the point as
  the location operation of the resolution's save (coordinates equal to the
  cloud row are not resent). The reviewed drift fingerprints include the local
  pair and the cloud pair, altitude and accuracy, so a change to any of them
  after review refuses the plan before any write. A cloud change after the
  resolution read it answers the save with `conflict`, and nothing more is
  written (D3).
- **Images.** `ingest_method` is adopted locally as received (absent key:
  unchanged) when an image is created or matched on pull, including
  metadata-only anchors. No image write payload (`_IMG_PUSH_COLS`, anchor
  payloads) contains it and it is outside the image snapshot and media
  signature, so it causes no upload, media-key change or version bump.
- **Download from Cloud.** It never calls `save_observation`, so it sends
  no location to the cloud.
