# Changelog

All notable changes to Sporely are documented here.

## Unreleased

## 2026-12-27 (desktop 1.2.0)

No server migration is required. The bundled taxonomy is still `tax-2026.10.31-01`, the release active on the server.

### Changed
- **The sync conflict window is easier to read.** This computer is on the left in green and Sporely Cloud on the right in blue, with the field photos large at the top and the common name, date and place in the heading. Only what differs is marked, down to the word, and you click the version to keep. The long explanations are gone. What each choice does is unchanged.
- **One shared note for the web and the desktop.** "Open comment" in Edit is now **Notes**, the same note as in the web app: write or change it in one place and it shows in the other after a sync. Others see it on finds they can see. Older open comments stay as they were until you edit the text. The private comment stays on this computer.

### Fixed
- **"Decide later" works after you apply one of several conflicts.** The button stayed grey for the rest of the review.
- **A sync that sent something says so.** After sending a note, a photo detail or a spore mosaic, Sporely could still answer "Sporely Cloud already up to date".
- **The local checks before a sync are faster.** They could take half a minute while Sporely was busy with something else, even with nothing to send.
- **Sign-in says what is wrong when another program uses its port.** It names the port and what to do, instead of always blaming another Sporely window, and the browser no longer opens for a sign-in that cannot finish.
- **Shortcuts in the mode bar are written correctly on Windows and Linux,** "Alt+O" instead of "AltO".

## 2026-12-26 (desktop 1.1.1)

No server migration is required. The bundled taxonomy is still `tax-2026.10.31-01`, the release active on the server.

### Fixed
- **Unticking a measured microscope photo now removes its picture from Sporely Cloud.** Before, the picture stayed there although the photo was unticked. Its measurements stay in the cloud, in the statistics and in the spore mosaic.
- **A picture deleted on the web stays deleted.** When the web app removes only the picture of a measured photo, the photo is unticked on this computer instead of being uploaded again. Your file and measurements stay.
- **The image strip stays where it is when you tick or untick a photo's cloud checkbox.** It used to jump back to the start.

## 2026-12-25 (desktop 1.1.0)

Requires the server's save operation and photo inventory (sporely-web, D4a and D6; both are live). Against a server without them this version syncs nothing and says so. The bundled taxonomy is still `tax-2026.10.31-01`, the release active on the server.

### Changed
- **Cloud sync is rebuilt so that an edit on one device no longer overwrites one made on another.** Each change is sent with the version it was made from, and the cloud accepts it only if nothing else changed meanwhile. Edits to different fields are combined; when both sides changed the same field, Sporely asks which to keep. An interrupted sync finds out what arrived before it sends anything again.
- **Very large spore mosaics upload again.** A mosaic larger than the cloud accepts (20 megapixels, roughly 270 spores or more) now shows an even selection of the spores instead of failing on every sync. Statistics still count them all.
- **Measurements kept only on this device stay out of the shared summaries and spore mosaic.** A photo removed on the web leaves the cloud's count and mosaic, while this device keeps its copy and measurements.
- **A new main window: one mode bar instead of tabs.** The window now has **View**, **Edit**, **Images**, **Measure** and **Analysis** on the left and **Camera import** on the right. In Images, Measure and Analysis the observation list folds into a thin rail; click it to open the list as a drawer and switch observations without leaving the page. View, Edit, Images and Measure share one image strip. In Camera import, "Sync Shot" is now called "Camera time offset" and "Microscope sessions" are "Live lab sessions".
- **Edit opens the observation in the main window and saves as you go.** There is no Save button: changes are saved about a second after you stop typing, or when you leave the field. Taxonomy and AI suggestions sit side by side at the top, and **Status and publishing** shows Draft → Finished → Published, with **Finished and publish to …** to publish in one step. Cloud-only observations open here too, with **Import to this computer**.
- **New observations start from their photos.** New opens Images › **Files and SD card** for an observation that is not saved yet; nothing is written until you press **Save new observation**, and Edit then opens. **From SD card (new photos)** adds the photos on a memory card that are not in Sporely yet. The separate Prepare Images and New observation dialogs are gone.
- **Live Lab is now Images › Live (microscope), with a simpler panel.** Mount, stain, condition and source are chosen with chips that stay in place when you set or clear them; an unset row is outlined in red. A bar above the image shows the objective and contrast in the objective's colour (keys 1–6 and B/D/I/P switch them), each objective brings back its last contrast, and RAW settings are kept per objective and contrast. The scale bar follows the zoom, an uncalibrated objective says "Not calibrated" with **Calibrate…**, and the observation card chooses **Camera connected** or **Log only**.
- **Measure gives the image more room.** The scale settings fold into one summary line, the measuring tools sit in a toolbar above the image, and the view and image-info panels open as a drawer over it. Right-click in the strip › **Change microscope settings…** corrects objective, contrast, mount and stain for several images at once, with a preview of the measurements that will change.
- **Analysis: a reference drawer with range bars.** **Add reference…** opens a drawer beside the plot to search your library, community data and your own observations; tick a row to plot it. Each row draws the reference's length and width ranges (blue) against your own spores (green) on one scale shared by the whole list, so references compare at a glance. **Compare with** searches references for another taxon, and **New reference…** is a two-step dialog: source, then measurements.
- **Re-calibrating an objective: choose which images to update.** Saving a new calibration offers **New calibration only**, **Update existing images** or **Update recent images** (taken in the last days you choose), and lists the observations and images that will change. Updated images change by exactly the calibration's change, so images resampled on import keep their correct scale. To move a single image to the newest calibration, choose its objective again in Measure: Sporely asks, and shows how much its measurements change.
- **Publishing sends the photos checked under the image strip.** Artsobservasjoner, iNaturalist and Artportalen now get exactly the photos whose checkbox is on, the same choice that keeps them in Sporely Cloud. Before, publishing used a separate list, editable only in the species plate, that picked one microscope photo per objective. New microscope photos start unchecked, and photos moved to another observation keep their choice.
- **Messages appear in the bottom bar instead of pop-up boxes.** Results, warnings and errors show in the bar at the bottom of each screen, with Details and sometimes Undo; information clears itself, errors stay until you close them. Confirmations such as deletes are still dialogs. Import, backup and restore messages say in plain words what happened and what to do next, with the technical error under Show Details.
- **Release downloads come with a SHA256SUMS file** to check the installers against, and the installers are built from exactly pinned, checksum-verified components.

### Fixed
- **Linking an observation to its Sporely taxon keeps its red list category.** The category and the original species identifier in the cloud are kept when only the link is new.
- **Changing an image's scale now updates all its measurements.** Multi-line measurements were destroyed or kept their old length when the objective or scale changed; they are now rescaled, and measurement notes are kept. Shrinking or cropping an image moves multi-line paths with it, changing the objective for several selected images rescales all of them instead of only the first, and scale bars on shrunk images give the right scale. Rescaled measurements now always sync, and opening an image in Measure no longer quietly changes its stored scale or calibration.
- **Standard buttons and menus are translated.** OK, Cancel, Yes, No, Close, Show Details, the right-click menu in text fields and the macOS application menu were English in every language; they now follow the app's Norwegian, Swedish or German.
- **Live Lab remembers the chosen objective after a restart**, and each capture records the session it was taken in.
- **Signing out now ends the Sporely Cloud session.** Sign out clears the sign-in on this computer at once and then ends the session at Sporely Cloud. A browser sign-in cannot be ended from the desktop; Sporely now says it stays valid until it expires. After switching accounts, Preferences no longer keeps the previous account's username, name, bio or profile photo, and signing out in Preferences updates the main window.
- **Stricter checks on imported bundles, backups and restores.** Importing an older database bundle can no longer delete or move folders outside Sporely's images folder, attach its images to an observation already on your computer, or keep file paths pointing elsewhere on your computer. Backups and exports no longer pick up non-image files from outside your library. A restore refuses a backup with unknown database rules or oversized settings, and no longer carries over cloud deletions that another computer had pending.
- **Your data folder, sign-ins and keys are readable only by your user account.** At every start, Sporely sets its data folder, settings, databases and sign-in files to owner-only on macOS and Linux. Mushroom Observer keys are stored in the system keychain, and image previews go to a private temporary folder.
- **Safer connections to other services.** The Artsobservasjoner and Artportalen sign-ins talk only to those services' own secure addresses, AI result links and the update notice open only Artsdatabanken, iNaturalist or Sporely's release page, and profile photos load only from Sporely Cloud. A failed cloud image download no longer replaces a good local file, calibration reference images upload only from Sporely's images folder, and linking an unlinked database to an account requires that the account owns all of its sampled observations.
- **Thumbnails in the Analysis image strip could be cut in half.** After dragging the divider, or with a layout saved by an older version, the strip now keeps room for whole thumbnails and the plot gives way.
- **Some observations stayed "pending" after every sync.** When the desktop had confirmed an observation's species through a Norwegian species identifier the cloud held without a link, sync treated the two as a conflict and never settled. The desktop now sends its confirmed species to the cloud, and those observations stay synced after the next sync.

## 2026-11-22 (desktop 1.0.1)

No server migration is required. The bundled taxonomy is still `tax-2026.10.31-01`, the release active on the server.

### Fixed
- **Live Lab showed new captures a minute or more after the camera saved them.** Live Lab waited for macOS to report changes in the watched folder, and those reports could arrive minutes late. It now checks the folder itself four times a second and shows a new capture once the file has finished writing, usually within a second or two. A file still being written no longer holds up other captures or the Stop button.
- **Sporely no longer opens the database several times a second while it sits idle.** The activity indicator in the corner checked cloud sync every 0.4 s, which flooded macOS with file events and slowed the Live Lab folder watch. It now checks every 5 s, and at once when a sync starts or ends.

## 2026-11-15 (desktop 1.0.0)

No server migration is required. The bundled taxonomy is still `tax-2026.10.31-01`, the release active on the server.

### Changed
- **The Norwegian, Swedish and German app is translated throughout.** About 370 texts in Live Lab, Camera import, image export, the image gallery, Sync Shot, cloud sync and several dialogs were shown in English; they are now translated. "Ingestion Hub" is now called "Camera import".
- **Layout fixes.** Prepare Images no longer shows two Close buttons. The Analysis buttons "Add reference…" and "Manage reference library…" are stacked so neither label is cut off. "+ New (N)" is now "New (N)", since the icon already shows the plus. Preferences › Online publishing scrolls instead of letting a checkbox overlap the watermark row. The reference library keeps its Year and Missing columns aligned.

### Fixed
- **Importing a database bundle could change files outside the images folder or replace images in use.** A bundle can no longer write outside the images folder, read a file elsewhere on your computer, or replace an image file that existing observations use. A file whose name is taken is imported under a new name. Bundles exported on Windows now import on macOS and Linux with their images.
- **Switching to another database folder now re-checks the Sporely Cloud account.** Before, the profile's account link carried over to the new database, so a database holding another account's observations could sync into yours. The next sync now checks who owns the database, as for a first sign-in. Moving the same database to a new folder keeps the link.
- **Signing out while a background sync refreshed its sign-in could leave you signed in.** A refresh in progress no longer restores the session after you sign out, and no longer replaces a sign-in to another account.
- **Sign-in tokens and the Artsobservasjoner and Artportalen sessions are stored readable only by your user account.** This mattered on shared Linux computers.
- **An interrupted deletion of a cloud-only observation is now finished by the next sync.** Before, a failure partway left a partial observation in Sporely Cloud.

## 2026-11-04 (desktop 0.9.30)

Requires server migration `20261031120000` (sporely-web, national names from name associations), applied on 2026-11-04. The server's active taxonomy is already `tax-2026.10.31-01` (imported 2026-11-04); this version bundles the same release.

### Changed
- **Taxonomy release `tax-2026.10.31-01`: one entry per species name.** When the Catalogue of Life and the Norwegian or Swedish species list hold the same species under the same name, the species searches now show them as one taxon instead of two near-identical rows (for example *Flammulina velutipes*): in Edit Observation, in the main window's taxon fields and in the reference pickers. A name reached only through the national entry still finds the shared taxon, and picking it records the link. Species that share a name but are not the same entry (for example *Mycena pearsoniana*) are still listed separately with their source. Norwegian and Swedish identifiers, preferred scientific names, common names and Red List categories from the national lists now appear on that one taxon. No species identity changes: existing observations keep their taxon, and an observation linked to the national entry is shown under the shared entry. It is installed automatically at the first start.
- **The reference picker shows which AI service suggested each species, and its score.** Each AI suggestion row now ends with, for example, "Artsorakel 9% · iNaturalist 12%". A species suggested by both services is listed once. Before, an iNaturalist row marked "name only" could repeat a species that Artsorakel had already linked.

### Fixed
- **Species picked on the web or in the Android app showed as "not linked" on the desktop.** The desktop now keeps the identifier the web or app recorded with the selection and confirms it against the installed taxonomy.
- **Identities found through a Norwegian or Swedish identifier reach the cloud with that identifier**, and a species picked in the picker replaces an older provider identifier on the cloud observation instead of leaving it behind.
- **Picking the species an observation already has no longer changes its identity.**
- **An Artsorakel suggestion ranks the accepted name first.** Synonyms of the suggested species no longer appear above it.
- **Artsobservasjoner publishing:** an Artsdatabanken id that a taxon has only through a merged national entry is used only after Artsobservasjoner's own species search confirms it for the exact name; otherwise the upload asks for a verified id.
- **A copied or restored database no longer links itself to whichever account signs in first.** If it holds observations from another account, Sporely refuses to link it and explains why.
- **The app icon was still the old MycoLog logo.** The desktop app now uses the Sporely icon from the web and Android apps, and the Windows icon is sharp at every size instead of only 16 px. "Open latest release" and the update check use the Sporely repository address.

## 2026-10-30 (desktop 0.9.29)

Requires server migration `20261026180718` (sporely-web, reference statistics), already applied on 2026-10-26. The server's active taxonomy is already `tax-2026.10.23-11` (imported 2026-10-25); this version bundles the same release.

### Changed
- **One search field for the species in Edit Observation.** The Name, Genus, Species and Scientific fields are replaced by a single search that finds scientific and common names. Results show one row per name; when the Catalogue of Life and the Norwegian species list hold separate entries for the same name (for example *Flammulina velutipes*), the row lets you choose the source. The chosen species is shown on a card with Change and ✕. A name without a taxon can still be kept.
- **Full reference statistics.** Reference data keeps Q typical and extreme ranges, means and explicitly reported statistics through editing, plots, export and sync. Older literature stored only in the legacy table can be imported into the reference library.
- **Taxonomy release `tax-2026.10.23-11`.** The bundled taxonomy follows the September 2026 Catalogue of Life and the current Norwegian species list. It restores seven Norwegian group names (for example *kantareller*, *fingersopper*, *eggrøyksopper*) and adds Swedish names such as *kantarell*. It is installed automatically at the first start, and existing observations keep their species identity.

### Fixed
- **Saving an observation could remove its species identity.** Observations whose identity was repaired in October lost it when they were opened and saved, even without changes. The identity is now kept unless you change the species.
- **Saving an unchanged observation no longer reports a host change to the cloud.** An empty host genus or species was saved in a different form, which sync treated as an edit.
- **Link for Artsorakel species that Copy to taxonomy leaves unlinked.** For many species the taxonomy knows the Artsorakel identifier only through a name match (for example *Flammulina fennae*), so copying the suggestion showed "Not linked to a confirmed taxon". When the identifier and the entered name agree on one species, a Link offer now appears; pressing it links the species as if you had picked it in the search.
- **Picking a species binds the row you picked.** Same-name entries from the Catalogue of Life and the Norwegian species list stay separate until you choose or an Artsorakel identifier settles it. Keyboard picks, hyphenated epithets (*Cortinarius albo-ochraceus*) and long result lists are handled correctly, and Enter in a list no longer saves the observation.
- **Crash on macOS when refreshing the observation table.** Sporely now ships with Qt 6.10.3; newer Qt versions crashed with accessibility tools active.
- **Deleting a reference together with its uses** no longer reports false dependency warnings on the next sync.
- **Full backup** now succeeds with cloud sync settings present and keeps the cloud sign-in method with the session.

## 2026-10-19 (desktop 0.9.28)

No server changes; works with the same server as 0.9.27.

### Fixed
- **New images were uploaded but never linked (0.9.27).** After uploading a new image, the next step compared it with the cloud row it had just created and treated small formatting differences (an unset sample type, the last digit of the scale, a missing capture time) as a conflict. The image reached the cloud, but the desktop never linked it: the observation stayed unsynced and the sync reported issues. A new image is now linked in the same sync, and images left unlinked by 0.9.27 are linked on the next sync without creating duplicate cloud images.
- **Artsorakel suggestions for species known only in the Norwegian species list now keep their identity.** Accepting such a suggestion stored the name but no taxon identity, and could clear the Red List category. The suggestion now binds to its own Norwegian (NorTaxa) taxon and keeps the Red List category.
- **Such identities no longer fail the cloud sync.** When the cloud taxonomy does not contain a NorTaxa-only taxon, the sync now keeps the Norwegian identifier on the cloud observation instead of reporting an error.

## 2026-10-17 (desktop 0.9.27)

No server changes; works with the same server as 0.9.26.

### Fixed
- **Cloud sync could re-apply cloud images over local images (0.9.26).** When an observation had pending local image changes, a sync could forget which image versions it had last agreed with the cloud, so every following sync treated all cloud images as new and wrote them over the linked local images (metadata and microscope working files). The agreed state is now kept.
- **Image conflicts are no longer resolved silently.** When local and cloud images differ and there is no earlier agreed version, the difference is shown for review instead of the cloud version being applied automatically.
- **Every blocked conflict now reaches the conflict review.** Observations that sync reported as "needs review" could stay stuck with no way to open the review (images, measurements and spore-mosaic tiles with the same sync key but different content, including those found by the background measurement check).

### Notes
- Upgrade from 0.9.26 before syncing again. If an observation's images changed unexpectedly after syncing with 0.9.26, compare them with a backup taken before that sync.

## 2026-10-17 (desktop 0.9.26)

Requires server migrations `20261012105630`, `20261013210000`, `20261014120000` and `20261015090000` (sporely-web), and the media worker with the obsolete-desktop brake. They are applied as part of this release, before this version is published.

### Upgrade notice (read before upgrading)
- **Upgrade every computer that syncs to your account before syncing again.** Once the server update is live, older Sporely Desktop versions can no longer upload or delete anything in the cloud. Downloads still work. Do not keep syncing with an older version, even on a single computer.
- **Back up your Sporely database before upgrading**, and keep a note of observations and measurements that have not been synced yet.
- **An older desktop can overwrite unsynced local changes.** When an older version downloads from the cloud, it can pair a local, unsynced observation with a different cloud observation that has the same local number, and overwrite the local fields. Upgrading does not necessarily recover fields that were already overwritten this way.
- **Inherited wrong links remain until corrected.** If an older version has already linked a local observation or image to the wrong cloud record, edits and deletes can still affect that wrong cloud record after the upgrade, until the link is corrected.

### Changed
- **Per-record sync identity.** New observations, images and measurements, and existing ones whose cloud links are correct, are synced by their own independent sync keys instead of local numbers, and every cloud request identifies the new sync protocol. Two computers on one account therefore no longer collide on these records through shared local numbers. This does not repair history: a link that an older version already made to the wrong cloud record is kept until it is corrected (see the upgrade notice above), and fields already overwritten are not restored.
- **Metadata preservation.** Syncing keeps image and observation metadata that was previously cleared or rewritten; the accepted remaining behaviours are listed in `docs/verification/2026-10-desktop-metadata-known-risks.md`.
- **Photo location provenance.** Imported observations record where their location came from (photo GPS/EXIF, device or manual) and why a location is missing.

## 2026-10-02 (desktop 0.9.25)

Requires server migrations `20261001195524`, `20261001213000`, `20261002120000` and `20261002150000` (sporely-web), all already live in production.

### Added
- **Reference sharing (#7).** *My shared references* lists your shared references as Shared, Stopped or Hidden, with Stop sharing / Share again per reference. Add Reference has a role selector (including *Contradicts*) and can attach several references to an observation at once, reporting the result per reference. A reference's taxon is now independent of the observation's identification.
- **Reference v2 readiness (#10).** The desktop declares its capabilities and reports its device; reference pulls are feed-based; writes that an older client could not handle are held instead of sent.

### Changed
- **Species database `tax-2026.09.30-01`.** Shows national scientific names by UI language (display only; stored identities are unchanged) and adds Swedish names and Dyntaxa ids from the reviewed Dyntaxa source, bound only through owner-approved mappings. Duplicate concepts retired by approved reviews now resolve to their surviving species. Production already serves this release.
- **Publishing notices (#7).** "Make this observation public?" is simplified, with *Don't show again* (restorable in Preferences); the precise-location warning cannot be suppressed; new notices when attaching to a public observation and when spores become public. The Reference values list uses the available height, legacy literature ranges are drawn as range boxes, and the dialog has a hint bar.
- **Image file names no longer include a timestamp (#8).**

### Fixed
- **Shared catalogue citations (#10)** — the catalogue was always empty.
- **Reference set and treatment deletions now reach the cloud (#10).**
- **A sync with no changes no longer re-sends reference uses or rewrites local status rows (#12, issue #11).**
- **Copies of shared references store no contributor name and sync cleanly (#14).**

### Notes
- A local sync test harness (`tools/run_local_sync_harness.sh`) was added, and tests are isolated from the real user profile (#10, #13).

## 2026-09-26 (desktop 0.9.24)

### Changed
- **Species database `tax-2026.09.26-02`.** Replaces `tax-2026.09.23-01`, which had only Norwegian and Sámi common names and no Artportalen or iNaturalist species numbers, so with taxonomy v2 on (the 0.9.23 default) Swedish/English names were missing and Artportalen publishing could not resolve a taxon id. The new release carries Swedish, English, German, French, Finnish, Danish, Polish, Spanish, Portuguese and Italian names and Artportalen/iNaturalist numbers from the legacy names database; 815 Artportalen numbers accepted after review (including *Amanita muscaria* → 236537 s.str.); and 140 iNaturalist numbers re-validated against iNaturalist where the legacy data gave one number to two species. Contradictory iNaturalist numbers are no longer used. No species identity changed and no Sporely ID was allocated. See [docs/taxonomy-database.md](docs/taxonomy-database.md).

### Added
- **One-command taxonomy release build** (`database/taxonomy/scripts/build_release.py`) from a committed recipe (`database/taxonomy/release-recipe.json`), with input fingerprint checks, a built-in double build and promotion only after two independent runs agree.

## 2026-08-24

### Added
- **Child-change detection via a server-maintained `updated_at` cursor.** Cloud-side edits to `observation_images` / `spore_measurements` whose parent observation is unchanged are now detected by a per-sync keyset probe (`updated_at >= ts`, ordered `updated_at.asc,id.asc`, strict client-side `(updated_at, id) > (cursor_ts, cursor_id)` tuple filter). Parents of changed child rows are pulled via `forced_pull_cloud_ids` — never a blanket `full_pull`. Server side: sporely-web migration `20260824120000` adds `observation_images.updated_at` (historical backfill from server timestamps; unconditional every-role `BEFORE INSERT OR UPDATE` trigger; `(user_id, updated_at, id)` index). The per-leg `(ts, id)` cursor (v2) advances to the maximum inspected tuple only after `pull_all` succeeds; a missing/old cursor bootstraps with one full child reconciliation. (`034703b`, `f546541`, `c0a02ae`)

### Fixed
- **Pull-phase `desktop_id` echo loop.** Every pull PATCHed `set_image_desktop_id` for every already-linked image; the new unconditional `updated_at` trigger turned those ~2 500 no-op writes per sync into next sync's "child changes", forcing a permanent full child re-pull of every observation (confirmed in live testing 2026-08-24). All pull-path relink sites are now guarded by `_remote_image_desktop_id_current` and skip the PATCH when the remote link already matches; stale links still repair. New contract rule: no no-op cloud writes on sync paths. (`592cf1e`)
- **Cursor ids compared as strings.** `'10000' < '9999'` lexicographically, so new same-timestamp rows could be silently dropped once ids crossed a digit-length boundary. Probe filters and cursor advancement now share one numeric total order (`_child_change_cursor_id_key`); the watermark log prints the full `(ts, id)` tuple per leg. Regression: a real 3-page / 2 501-row same-timestamp cohort through the real paginated probe converges in one sync. (`592cf1e`)
- **Child-probe cursor timestamps were not percent-encoded** in PostgREST filter values (`+00:00` decoded as a space, breaking the `gte` comparison). (`2208926`)
- **Local-only-field dirty loop.** Two observations re-dirtied after every pull despite successful pushes: `ai_selected_at` stored locally with a `Z` suffix never string-matched the cloud's `+00:00` form (now compared as instants), and merge-filled AI-selection/red-list values (`_merge_cloud_selected_ai_fields`) protected the cloud row but were never adopted into the local row (now persisted locally after a successful push, so local, cloud, and snapshot converge). (`6c753e7`)

### Notes
- Docs updated: `docs/supabase-sync-contract.md` (child-change detection section; safety rules 24–25; both repository copies), `docs/cloud-sync-architecture.md` (probe in the sync flow, guarded `set_image_desktop_id`, lessons 23–24, test-map rows), `AGENTS.md` cloud-sync invariants.
- Test-fake cleanup: cloud fakes updated for the `remote_row=` keyword on `push_image_metadata` and `recovery_authorized=` on `upload_image_file` — signature-only, resolved ~30 pre-existing failures. (`a7863d1`, `eee56ff`)

## 2026-07-30

### Added
- **Stage 3B.5 desktop Red List runtime integration.** The observation editor now resolves the Norwegian Red List through `TaxonLookupService.get_redlist_lookup_with_overlay` and applies it after every identity commit (Artsorakel apply, explicit picker selection, manual genus/species editing-finished, or a country-change from the reverse-location lookup). Statuses `unique`, `multiple_same_category`, `conflict`, `none` are handled distinctly per the [redlist-overlay](database/taxonomy/docs/redlist-overlay.md) contract; degree-marked categories (`VU°`, `NT°`, `LC°`) are stored and displayed verbatim and never collapse with their undegraded counterparts. Assessment area is derived from ISO-3166-1 (`no` → `Norge`, `sj` → `Svalbard`, else `None`); `None` clears the derived category and preserves the Artsorakel source-snapshot JSON.
- **Manifest-driven taxonomy-v2 artifact resolution.** `utils.taxonomy_v2.ensure_installed` derives the gzip artifact path from `manifest.gz_artifact` (with an unsafe-path guard rejecting absolute paths, `..`, directory separators, and non-`.sqlite3.gz` suffixes). Explicit `gz_path` override remains for tests. The release-specific `TAXONOMY_V2_GZ_PATH` constant has been removed so future release rollovers cannot desynchronise from the manifest.
- **NorTaxa exact-name overlay on the Red List path.** When a bound `sporely_taxon_id` has no assessment for the requested `(area, source_release)`, the runtime consults NorTaxa canonical rows by *verbatim* `canonical_scientific_name` string. A unique matching NorTaxa counterpart with an assessment surfaces the assessment annotated with `overlay_source="nortaxa_name"` and `overlay_taxon_id`. Multiple counterparts, an unassessed counterpart, or a non-`none` primary status disable the overlay. Overlay never alters primary identity.
- **Vernacular Name → Genus autofill.** Typing an unambiguous Norwegian common name into the Name field auto-populates the Genus when the name resolves to exactly one distinct genus across all species. Multi-genus vernaculars (e.g. `trevlesopper`) leave Genus empty. Existing user-typed Genus is never overwritten; a committed picker snapshot is never overwritten; prior Red List badges are preserved (vernacular-only edit invariant).
- **Shared Artsdatabanken concept-link resolver** (`utils/artsdatabanken_link.py`). All three public `/arter/takson/{...}` link builders now resolve the Artsnavnebase scientific-name id to the taxon-concept id via `/Api/Taxon/ScientificName/{name-id}` with a 256-entry LRU cache (900 s negative TTL, 5 s network timeout). On any failure the URL falls back to the NorTaxa name-info page `https://nortaxa.artsdatabanken.no/name-info/{name-id}` — never to `/arter/takson/{name-id}`. Cloud-sync payload assembly passes `network=False` to prevent per-observation network stalls.

### Changed
- **AI Copy accepts genus-only Artsorakel/iNat suggestions.** Rows like `trevlesopper (Inocybe)` now populate Name and Genus and leave Species empty (previously they were refused with "Could not parse genus/species"). Genus-only copies clear any stale species-level Red List badge and skip the deferred red-list resolution (no species → no unambiguous local lookup).
- **"Unidentified" checkbox is no longer auto-checked** merely because identity fields are empty. Fresh observations and existing observations without an identification now open with Name/Genus/Species/Determination fields active. Explicit user-checked Unidentified still disables the fields; the checkbox state is not persisted (empty identity fields already express the saved state on reload).
- **Manual genus/species edit binds identity and refreshes the badge immediately** (previously required Save + Reopen). Uses `VernacularDB.taxon_id_from_scientific` (which returns `None` on multi-canonical). When multi-canonical resolution is required, `_resolve_manual_via_source_system_preference` prefers COL as the canonical authority (source-system preference, not name-based hardcoding); if only NorTaxa candidates exist, one NorTaxa row still binds. Genuinely ambiguous cases require the picker.
- **Same-category collapse in `get_redlist_lookup` keys on `(category_code, category_is_downgraded)`.** Differing rank / assessed name / criteria / expert group / explanation no longer promote an agreed category to `conflict` — they only mean the representative's metadata is not authoritative for those fields. `[VU, VU°]` still returns `conflict`; `[VU, VU]` differing rank returns `multiple_same_category`.
- **`create_observation` and `update_observation` persist `sporely_taxon_id`** interactively (not just via the offline backfill). Save/reopen restores the same primary identity so the Red List refresh is stable across sessions.

### Fixed
- **Red List badge did not refresh on manual `Cantharellus cibarius` entry.** Two layers: identity resolution refused multi-canonical, and the primary COL id has no Norwegian Red List assessment. Fix uses COL source-system preference for identity and consults the exact-name NorTaxa counterpart only to surface the assessment. Verified against `tax-2026.07.30-02`: COL `168873` is bound; overlay finds NorTaxa `626243` with the LC-Norge assessment.
- **Deferred Red List resolution rejects stale callbacks** using a monotonic `_redlist_generation` counter bumped on every schedule, identity clear, observation load, and dialog close. Prevents an in-flight resolve from writing into a different observation loaded into the same dialog even when the four identity signals happen to coincide.
- **Order-dependent RAW discard test.** A stray focused `QPushButton` leaked from a prior test broke `LiveLabTab._raw_review_shortcut_allowed`. The Python-side text-input focus guard now scopes to widgets inside the tab, matching Qt's `WidgetWithChildrenShortcut` context — behaviour-preserving in production.
- **Cloud partial-update Red List preservation** (`5eeb94e`) and **cloud media deletion client identity** (`d5f8e9b`). See commit bodies.

### Notes
- **Cortinarius vs Aureonarius `limonius` audit.** COL treats `Aureonarius limonius` (B2NK4) as accepted with `Cortinarius limonius` (YLCZ) as its synonym; NorTaxa keeps the reverse (52796 accepted, 297477 synonym). Both are separately compiled into `taxon_min` with distinct `sporely_taxon_id`s (139099 for COL, 624905 for NorTaxa) and no cross-source mapping exists in the release. Runtime does not silently unify them; the picker exposes the disagreement via `link_kind: synonym_of_accepted`. Regression tests in `tests/test_taxonomy_v2_cortinarius_limonius_audit.py` pin this disposition. Proper unification is a compile-pipeline / cross-source mapping concern.

## 2026-07-12

### Added
- **Structured observation-level spore summaries.** Sporely-py now computes deterministic per-observation summary rows (min / p05 / mean / median / p95 / max / sample SD for length, width, Q, plus paired/length/width/spore counts) directly from the raw `spore_measurements` table joined with each image's preparation context (`mount_medium` / `stain` / `sample_type` / `contrast`). Multiple contexts on one observation produce multiple summary rows keyed by a deterministic SHA-256 `context_hash`. Canonical Lm/Wm/Qm are always mean-of-paired; Qm is the mean of individual length_i/width_i ratios, never `Lm/Wm`.
- **Cloud table `public.observation_spore_summaries`** in the shared Supabase project. Structured summaries are upserted from `sporely-py` on each cloud sync, keyed by `(observation_id, context_hash)`. Existing observations backfill automatically on the next sync. Owner-only RLS on the table; public reads go exclusively through the new RPC below.
- **Public RPC `get_public_observation_spore_summaries(p_observation_ids, [p_sample_type, p_mount_reagent, p_stain_reagent, p_contrast_method])`** returns structured measured summary rows for public/community-visible observations, respecting `is_draft`, `can_read_observation`, and `can_access_spore_data`. Optional context filters narrow rows to a single preparation. Every non-empty filter must match the SAME summary row — cross-row satisfaction is not possible.
- **Observation-balanced species profiles on the landing site.** `ExploreSporePanel` now fetches structured measured summaries for the observations on screen, aggregates them with unweighted arithmetic means (Parmasto-style), and shows canonical Lm/Wm/Qm plus between-observation SD, contributor count, and profile status (`Insufficient measured data` / `Provisional` / `Community-supported` / `Strong`). Rendered `—` for Mean cells when no eligible measured summaries exist.
- **Legacy fallback preserved** for older observations whose only spore data lives in `observations.spore_statistics` text. The landing parser wraps them as `meanSource='legacy_text'` rows and never fabricates Lm/Wm from p05/p95 midpoints. Only `meanSource='measured'` rows contribute to the canonical species profile.

### Changed
- **Removed spore-count-weighted canonical means.** `poolSporeSummaries` in the landing bundle no longer emits `length_mean_um` / `width_mean_um` / `q_mean` — those were spore-count weighted and violated the Parmasto-style rule that a specimen with 300 spores must not dominate a specimen with 20. Canonical means now come exclusively from `poolObservationSporeSummaries` (unweighted arithmetic mean across eligible observation/context means). The pool function's remaining role is envelope ranges only.
- **`observations.spore_statistics` literature text is untouched** — the writer still emits it and existing displays continue to render it verbatim. It is no longer parsed to invent means for canonical profiles.

### Fixed
- **Metadata-only microscope image leak.** `search_public_observation_images` and `get_public_observation_images` no longer return metadata-only microscope anchors (`storage_path IS NULL`) as gallery images. Those anchors continue to contribute measurements, summaries, and mosaic tiles — they just do not surface as displayable images. `storage_exif_safe` / `fullUrl` gate preserved verbatim.

### Migrations (Supabase, in this order)
1. `20260712120000_add_observation_spore_summaries.sql`
2. `20260713120000_add_public_spore_summary_rpc.sql`
3. `20260714120000_add_context_filters_to_public_spore_summary_rpc.sql`
4. `20260714130000_fix_search_public_observation_images_hide_metadata_only.sql`

All four are forward-only and backward-compatible: older desktop clients keep syncing without writing to the new table; older landing bundles keep working via `DEFAULT NULL` on the new filter args.

### Not shipping in this release
- Parmasto-style matcher (planned as a separate stage; no z-score / Mahalanobis / distance scoring yet).
- Removal of the legacy `observations.spore_statistics` string.
- Historical backfill scripts — backfill happens automatically as users upgrade sporely-py.

Full design and stage-by-stage progress notes live in the
[completed spore-statistics plan](docs/plans/completed/2026-07-13-spore-statistics-species-profiles.md).

## 2026-06-22

### Performance
- **Cloud sync preflight**: instrumented and sped up the no-change sync pause. EXIF backfill now uses a per-file signature cache (skips unchanged files without opening them); remote measurement/image fetches batch by 100 IDs instead of 50 (halves request count); added scoped timing logs and truthful UI progress text for each preflight sub-step.

### Fixed
- **QThread shutdown**: `ObservationsTab.shutdown()` now interrupts, waits for, and parks the Artsobs mobile-link-check worker, fixing the "QThread: Destroyed while thread is still running" warning on close.

## 2026-04-21 (v0.7.6)

### Removed
- **Legacy Mobile Uploads**: Removed the dead `ArtsobsMobileUploader` and `ArtsObservasjonerClient` classes. Sporely now exclusively uses the web-based form submission strategy for Artsobservasjoner.
- **Dead Code**: Cleaned up unused EXIF helpers (`get_camera_settings`), unused image format checks (`is_raw_format`), and empty UI stubs left over from the `v0.7.5` refactoring pass.

## 2026-04-06

### Added
- **Community spore search**: search by genus only (species now optional) — results list includes species name so you can distinguish entries across species.
- **Spore data visibility per observation**: new "Spore data sharing" collapsible section in the Analysis tab sidebar. Each observation can be set to Public (default), Friends only, or Private. The setting is synced to and from Sporely Cloud.
- **Spore measurement sync**: spore measurements are now pushed to Sporely Cloud during observation sync. Measurements are upserted by desktop ID so repeated syncs are safe. Requires running `../sporely-web/supabase/migrations/supabase_spore_measurements_sync.sql` in the Supabase SQL editor once.
- `spore_data_visibility` column added to local SQLite `observations` table; migrated automatically on first launch.
- `cloud_id` column added to local SQLite `spore_measurements` table to track which rows have been synced; migrated automatically on first launch.

### Fixed
- Crash when closing the community search dialog while a search or detail fetch was in progress. Root cause: custom `finished` signals on `_CloudSearchWorker` / `_CloudDetailWorker` shadowed `QThread.finished`, causing the PySide6 wrapper to be garbage-collected while the OS thread was still running. Signals renamed to `search_done` / `detail_done`; workers are now kept alive until `QThread.finished` fires after `run()` returns.
- False conflict on first sync after pulling a new observation from the cloud. The snapshot stored after pull was built from pre-pull image metadata (without `desktop_id` values), so the next sync saw a key shift from `cloud:<id>` to `desktop:<id>` as a conflict. The snapshot is now refreshed from the cloud after all `set_image_desktop_id` calls complete.
- Same snapshot staleness fixed for the existing-observation update path during pull.

## 2026-04-02

### Added
- Automatic Sporely Cloud sync on startup and from **Refresh** in the Observations tab.
- Shared publish-content support for cloud uploads, including checked gallery images, measure plot, thumbnail gallery, and species plate export.
- Persistent cloud-import star marking on imported local observations until a later pull imports newer cloud observations.

### Changed
- Sporely Cloud sharing is now controlled from the global **Online publishing** settings instead of per observation.
- Cloud pulls now import observation images into the local database and generate local thumbnails immediately.
- The Observations table now shows cloud imports as normal local observations instead of temporary cloud-only rows.

### Fixed
- Prevented cloud observations from appearing briefly as one row and then reappearing elsewhere after startup sync.
- Synced local observation deletion now also removes the linked cloud copy when possible.

## 2026-03-30

### Added
- Full app rename from **MycoLog** to **Sporely**, including renamed app assets, build outputs, installer metadata, and translation file names.
- Legacy storage migration for app data, window/settings state, secure login entries, and saved path references so existing installs can move from `MycoLog` storage to `Sporely`.
- Unified taxonomy lookup improvements with merged Norwegian and Swedish vernacular names, scientific-name aliases/synonyms, and mixed-name lookup in the observation editor.
- Swedish Artportalen support in the observation workflow, including publish-target handling and `AP.se` links alongside `AdB.no` in AI suggestions.
- Persistent AI lookup state for observations, so saved suggestions reopen with the observation instead of requiring a new lookup each time.

### Changed
- Measure overlays can now use configurable rectangle appearance styles in the Measure tab, with the same styling shared in Fine tune and the Analysis gallery.
- Measure/Analysis galleries gained stronger keyboard and resize behavior, including `Tab` / `Shift+Tab` image navigation and splitter-based gallery resizing in observation dialogs.
- Observation taxonomy entry now supports searching scientific and vernacular names together while still keeping the internal scientific/common-name fields needed for uploads.
- Analysis defaults now favor `Spores` as the active category, while the old `All` view is now `All except spores`.
- The Analysis sidebar now uses Qt accordion-style sections for plot/reference controls, with gallery settings kept separate at the bottom.

### Fixed
- Migrated legacy database path settings and stored absolute file paths so observations, thumbnails, calibration images, and image folders continue to resolve after the rename.
- Corrected several measurement overlay issues, including text halo alignment, rectangle color matching for dark palette colors, and consistent thick/thin rectangle switching.
- Resetting analysis filters now clears the selected scatter-point highlight as expected.
- Manual location names in Edit Observation are no longer overwritten by reverse-geocode lookups; the API-provided name can be reapplied explicitly with `Get name`.

## 2026-02-08

### Added
- Field measurement category and a 2-click Line tool for length-only measurements.
- Sampling assessment for microscope images based on objective NA.
- Calibration history metadata: camera, megapixels, and overlay export.
- Multiple reference datasets in Analysis with a plot table and clear labels.

### Changed
- Objective definitions now use Magnification + NA + Objective name.
- Gallery tags show magnification and contrast (e.g. `63X DIC`).
- Scale mismatch warnings appear when image resolution differs from calibration.

### Fixed
- Updated calibration megapixels to reflect full image size instead of crop area.
- Various UI and workflow refinements in Prepare Images and Analysis.

## 2026-02-05

- Auto calibration workflow improvements.

## 2026-02-02

- AI species lookup via Artsorakelet (initial support).
