# Changelog

## 1.0.28 — 2026-11-29

- **macOS Watcher File-Descriptor Exhaustion Fix (`[Errno 24] Too many open files`)**: Added dual-API compatibility in bundled `watchdog/observers/fsevents.py` for both `watchdog` 7.x (`_fsevents.Stream`) and `watchdog` ≤ 6.x (`add_watch` / `read_events`), automatically bootstrapped native macOS `FSEvents` in `librarymanager_bootstrap.py` across Python upgrades (including Python 3.15+), switched Darwin fallback from per-file `KqueueObserver` to `PollingObserver`, and raised soft `RLIMIT_NOFILE` to `65,536` at watcher startup.
- **Completed `.part` Download Recovery Across Watcher Restarts**: Enabled `track_temporary_downloads` prior to `_restore_candidates()` and updated `_restore_candidates()` to transition completed `.part` / temporary downloads to `moved` and immediately adopt their promoted video files on restart (marking removed partial files `gone` when the incoming folder is mounted).
- **Unindexed Media Prompt Auto-Pruning & Fast Ingestion**: Cleared `unindexed_external_media` rows immediately upon Stash scene creation, ran `metadataGenerate` asynchronously in Stash's job queue so `+ ADD TO STASH` never hits HTTP timeouts on large videos, auto-pruned already-indexed paths in `dashboard_data()` / `monitor_health`, and surfaced `unindexed_media` in `live_status`.

## 1.0.27 — 2026-11-10

- **SQLite 64-bit Integer Overflow Resolution**: Mapped unsigned 64-bit filesystem metadata (`st_ino`, `st_dev`, `st_mtime_ns`) into SQLite's signed 64-bit `INTEGER` range ($[-2^{63}, 2^{63} - 1]$) using a two's-complement projection (`to_sqlite_int`). Resolves `OverflowError: Python int too large to convert to SQLite INTEGER` on Linux/Docker (OverlayFS/ZFS) during live status polling, duplicate detection, and file reconciliation without requiring database migrations or full library rehashing.
- **Filesystem Metadata Validation & Pre-1970 Timestamp Support**: Enforced strict validation in `get_file_stat_snapshot()` to reject invalid/negative file sizes while properly preserving legitimate pre-1970 negative nanosecond timestamps.
- **Windows Inventory Progress Atomic Replacement Resiliency**: Added bounded backoff retries in `write_inventory_progress()` for transient Windows file-lock errors (`WinError 5 Access is denied`, `WinError 32 Sharing violation`). Made progress reporting non-fatal to the underlying inventory indexing process with guaranteed PID-and-timestamp-isolated temporary file cleanup.
- **Single-Runner Inventory Concurrency & Progress Ownership**: Guaranteed that only one inventory run executes at a time by introducing pre-flight active run detection (`get_active_inventory_run`), explicit process ownership (`run_id` and `pid` in progress reporting), and fast-fail database lock probing (`PRAGMA busy_timeout = 250`). Concurrent requests exit immediately with a graceful message without waiting 30 seconds or overwriting active run progress.
- **Upgraded Database Backward Compatibility**: Fully verified that existing installations with populated SQLite databases upgrade seamlessly without cache invalidation, table resets, or full library rehashing.

## 1.0.26 — 2026-10-15

- **Major Modular Subsystem Architecture**: Deconstructed the monolithic codebase into structured, domain-driven packages under `librarymanager/`:
  - `librarymanager/database/`: Extracted database connection factories (`connection.py`), persistent WAL/busy-timeout pragmas, and versioned, transactional DDL schema migrations (`migrations.py`, `schema.py`).
  - `librarymanager/integrations/`: Extracted Stash GraphQL integration (`stash_graphql.py`) with batch querying, persistent API key authorization, and error handling.
  - `librarymanager/scanning/`: Extracted filesystem scanning (`filesystem.py`), token-based and regex naming rules (`naming_rules.py`), and multi-root reconciliation (`reconciliation.py`).
  - `librarymanager/services/`: Extracted discrete service engines for automatic filing & transfer execution (`filing.py`, `filing_rules.py`), renaming workers (`renaming.py`), visual contact sheet generation (`contact_sheets.py`), inventory tracking (`inventory.py`), and on-demand manual synchronization (`manual_sync.py`).
- **Decoupled Disk I/O & SQLite Transactions**: Completely separated slow filesystem operations (cryptographic hashing, directory walking, file moves, and network calls) from SQLite write transactions. All database transactions are strictly bounded and sub-millisecond, completely eliminating long locks and cross-process `OperationalError: database is locked` stalls during heavy file processing.
- **Automated Packaging & Integrity Pipeline**: Introduced `build_package.sh` featuring automated sandbox extraction, package manifest verification, Python syntax checks, and automated package integrity regression tests (`test_package_integrity.py`) to guarantee archive quality prior to release.
- **Unified Filing & Renaming Workflow**: Integrated pending rename proposals directly inside filing attention and proposal cards with inline `▶ RENAME NOW` and `✕ CANCEL RENAME` controls and live settlement countdowns. Suppressed duplicate rename cards from `HAPPENING NOW` when a filing card is already displayed for the scene, presenting a single cohesive card per incoming file.
- **Base Stem Preservation on Performer Removal**: Fixed an issue where removing a performer on a scene without a studio caused an empty-string studio comparison bug (`_same_filename_name("", "") == False`), falsely triggering `metadata_changed` and overwriting the clean base stem with the physical filename. Updated `incoming_summary` to read `base_stem` from `filename_state` to accurately calculate proposed filenames and prevent premature queue deletion before settlement.
- **Filing & Renaming Debounce Synchronization**: Preserved filing proposals across Stash metadata renames and allowed immediate in-place recalculation without losing destination selection. Clicking `Refresh Choices` or retrying filing immediately flushes any pending rename debounces so updated filenames are instantly reflected in destination paths.
- **Database Integrity & Transactional Migrations**: Separated standard SQLite connection creation from DDL schema migration checks. Standard connections enforce WAL mode and busy timeouts without executing schema scripts. Database migrations now execute DDL statements transactionally (`_execute_script_transactionally`) with atomic rollback on failure, eliminating implicit transaction commits from `executescript()`, and resolving lock-timeout handling to prevent false-success reporting.
- **Filesystem Move Safety & Verified Companion Rollback**: Implemented safe, no-overwrite file moves (`_move_file` and `_safe_cross_device_move`) across filing, renaming, and reconciliation services. Hard-link atomic moves prevent destination collisions on same-filesystem transfers; cross-filesystem moves stage to isolated hidden files (`.wt_tmp_*`) with exclusive creation (`O_CREAT | O_EXCL`), verify byte counts, and delete sources only after successful transfer. Companion relocation rollback explicitly inspects and verifies source and destination file states on disk, reporting exact discrepancies without claiming unverified restoration.
- **Network Share Scan Resiliency & Lock Protection**: Replaced unbounded directory recursion (`rglob`) with a cooperative bounded iterator (`_iter_directory_bounded`) enforcing per-scan deadlines and network disconnect handling (`is_network_disconnect_error`). Continuation scan workers detect still-running previous workers and abort to prevent overlapping worker execution while preserving active-scan locks.
- **Unmatched Companion Aging & Bounded Retries**: Implemented bounded retry attempts (`max_companion_attempts`, default 24) and maximum age limits (`max_companion_age_seconds`, default 24h) for unmatched companions in `_save_companion_waiting`. Retired orphan companions are cleanly transitioned to `'unmatched'`, purged from in-memory candidate tracking to prevent memory leaks and infinite retry loops, and recorded in `activity_log`. Companions actively waiting on an in-progress downloading video are preserved.
- **Operational Limitations & Notes**:
  - *OS-level SMB/NFS Blocking*: While traversal timeouts cooperatively bound directory walking between entries, an individual OS-level SMB/NFS system call (`os.scandir` or `stat`) can remain blocked in the kernel driver if a network mount freezes. WatchTower protects concurrency by keeping that root's scan lock held so overlapping workers are never spawned.
  - *Post-Aging Companion Arrival*: A companion retired after its age or attempt limit is marked `'unmatched'` and removed from active memory. If its matching video arrives days or weeks later, pairing can be triggered via a rescan or "Process Now" on that folder.

## 1.0.25 — 2026-10-14

- **Packaging Hotfix: Distribution Archive Dependency Bootstrap**: Included `librarymanager_bootstrap.py` in the release archive (`librarymanager.zip`). Resolves `ModuleNotFoundError: No module named 'librarymanager_bootstrap'` and `Live status could not be refreshed: exit status 1` after updating.

## 1.0.24 — 2026-10-14

- **Cross-Process SQLite Lock Contention Resolution**: Eliminated `sqlite3.OperationalError: database is locked` errors caused by routine status polling (`filesystem_monitor_summary`, `live_status`) executing multi-statement DDL scripts (`executescript(SCHEMA)`) concurrently with the background filesystem monitor. `_ensure_schema` now checks `sqlite_master` first and skips DDL table creation when tables already exist, and enforces `PRAGMA busy_timeout=30000;` and `PRAGMA journal_mode=WAL;`.
- **Dedicated "Clean Deleted from Stash" Lifecycle & UI Pruning**: Added the `clean_deleted_from_stash` operation. When dead records are cleaned from Stash via `metadataClean`, Watchtower immediately prunes the orphaned scene records from `files`, `filename_state`, and `filename_previews`, marks pending `filesystem_events` for those paths as `reviewed`, clears `unindexed_external_media`, and drops `missing_files_count` to 0 so alert messages clear immediately.
- **On-Demand Manual Sync for Cold Storage Drives**: Fixed Manual Sync root handling so cold storage drives are included by default when manual synchronization is triggered on demand. Added clear feedback when selected drives are unmounted or offline (`Selected library drive(s) are currently offline or unavailable.`).
- **Eliminated False Positive Unindexed Media Discovery**: Cross-referenced native Stash `findFiles` index via GraphQL in `reconcile_missing_media_across_roots()` so existing Stash scenes on disk are never falsely flagged as unindexed media on fresh Watchtower database initializations. Corrected table primary key indexing in `get_unindexed_external_media()`.
- **Clean Sync Severity Indicator**: Fixed activity log severity logic so a clean manual or scheduled drive sync with 0 missing files logs as `[INFO]` (green) instead of `[WARN]` (orange).

## 1.0.23 — 2026-10-13

- **Cold Storage Library Drives (Zero-I/O Sleep Protection)**: Designate secondary or archive library drives as Cold Storage (`coldStorageRoots`). Drives remain 100% accessible in Stash for video playback, but are completely excluded from background filesystem watchers (`watchdog` / `FSEvents`), startup disk probing, periodic heartbeat polling, incoming folder checks, and transcoder candidate queries. External mechanical USB and NAS drives remain asleep with zero disk spin-ups or head chatter when modifying files on other drives.
- **On-Demand Manual Sync & Scheduled Sweeps**: Added a dedicated **`⚡️ MANUAL SYNC`** button on the dashboard header to synchronize cold storage or all library roots on demand. Added a configurable **Periodic Drive Sync Interval** (`periodicReconcileInterval`: manual [default], 1h, 6h, 12h, 24h, 7d) for libraries modified remotely via network shares (SMB) or mobile devices.
- **Unindexed External Media Discovery & Management**: Detects new video files discovered on library drives that are not yet indexed in Stash, with dedicated action cards under Needs Attention (**`Add to Stash`**, **`Add All`**, **`Ignore`**, **`Ignore All`**, and **`Reset Ignored`**). Added **`Automatically Ingest Discovered Media`** (`autoIngestUnindexedMedia`) setting to automatically add discovered videos into Stash with full previews and contact sheets during sweeps.
- **Cross-Drive Missing Media Reconnection**: Re-links missing Stash files relocated across library drives or while Stash was offline by verifying file size and cryptographic hash (oshash), moving companion sidecars and updating the file path without losing metadata, performers, tags, or markers.
- **Transcoder & FSEvents Stat Storm Elimination**: Reordered transcoder replacement candidate checks to evaluate in-memory string matching and folder prefixes before executing filesystem `stat` syscalls, eliminating thousands of AFP/SMB network calls during file moves. Suppressed kernel filesystem events and bypassed `stat` calls on cold storage paths and mount points in the custom FSEvents emitter.
- **Zero-Touch Dashboard Payload**: Replaced physical disk probing with cold root recognition in dashboard status payloads, preventing browser page opens or auto-refreshes from waking sleeping external drives.
- **In-App Manual Expansion**: Added Section 11 (*Cold Storage Drives & Manual Sync*) to the built-in reference manual under Help & Guide, and updated Section 4 (*Filesystem Monitor & Moves*) with live watched vs cold storage root guidance.

## 1.0.22 — 2026-10-13

- **Direct Library Copy Full Onboarding Pipeline**: When approving a directly copied library file with **`⟳ ADD TO STASH`**, Watchtower now executes the full post-import pipeline: passes Stash task preferences (`scanGeneratePreviews`, `scanGenerateSprites`, `scanGenerateCovers`, `scanGeneratePhashes`) so preview videos and scrub sprites are generated on import, immediately indexes the new scene and file ID into Watchtower's local inventory database (`refresh_scene_inventory`), links the scene badge in the Live Event Feed, and automatically generates contact sheets if enabled.
- **Backlog Organiser Counter Synchronization**: Synchronized the `📁 ORGANISE EXISTING FILES` button count between background status polling (`incoming_summary`) and modal discovery (`get_backlog_items`). Verified folder containment, resolved activity log renames, and integrated cached incoming discovery so the header counter accurately reflects eligible files without fluctuating on page refreshes.
- **Concurrent-Startup Race Resolution**: When two monitor startups race (e.g. the Stash startup hook racing the UI start button or an automatic restart), the second monitor instance's clean exit (code 0) is no longer reported as a crash. Watchtower now waits (up to 60s) for the winning monitor to reach `running` and reports success.
- **Stale Monitor Termination & Reset (`RESTART WATCHER`)**: Fixed an issue where `stop_filesystem_monitor` checked `heartbeat_age` instead of `heartbeat_age_seconds`. When evicting or stopping a monitor that has missed heartbeats (>30s), Watchtower now forcefully terminates the hung process at the OS level and cleanly resets the database state to `stopped`.
- **Non-blocking Root Unscheduling**: When a monitored library root becomes unreachable or disconnected, unscheduling the watchdog emitter now runs asynchronously in a background thread, preventing slow or hung filesystem mounts from freezing the daemon's heartbeat loop.
- **Graceful Monitor Process Superseding**: When a newer monitor instance claims database ownership, older monitor processes immediately detect that their token was superseded on the next heartbeat and exit cleanly instead of lingering.
- **Dependency Bootstrap Hardening**: Cleared Python import caches after `stashapp-tools` is installed so it is reliably importable in the same process, and reduced the per-attempt pip timeout from 90s to 60s so stalled networks fail faster.

## 1.0.21 — 2026-10-12

- **Automated Runtime Dependency Bootstrapping (Windows & Fresh Python Installs)**: Added `librarymanager_bootstrap.py` which automatically detects missing `stashapp-tools` (`stashapi`) at startup and silently installs it into the active Python interpreter environment. This eliminates `ModuleNotFoundError: No module named 'stashapi'` (`exit status 1`) errors for users who install or upgrade Python on Windows without pre-installing pip dependencies.
- **Cross-Platform Stale Monitor Lock Eviction (Linux PID Recycling)**: Hardened `claim_monitor_ownership` in `librarymanager_monitor.py` to inspect process commandlines (`_pid_matches_monitor`) and heartbeat age. When a Linux server or service restarts and a recycled PID belongs to an unrelated process or the previous monitor's heartbeat is dead (>45s), Watchtower now automatically evicts the stale lock and launches cleanly instead of blocking startup with `Another Watchtower monitor already owns this database`.
- **Responsive Stale Monitor Recovery**: Enhanced `stop_filesystem_monitor` to immediately reset stale monitor database status to `stopped` without hanging when an orphaned PID or expired heartbeat is detected.

## 1.0.20 — 2026-10-11

- **Persistent API Key Authentication for Long-Running Daemons**: Instantiated background filesystem monitor daemons with `force_api_key=True` and proactively embedded Stash API keys into the monitor runtime. This prevents GraphQL queries from expiring or failing with `401 Unauthorized` during long-running background tasks (such as Tdarr/external transcoder replacements and file moves) when web session cookies expire.
- **Actionable 401 Error Guidance**: When Stash authentication fails or credentials expire, Watchtower now displays clear, actionable guidance advising users to verify their API key in Stash Settings → Security rather than displaying raw GraphQL errors.

## 1.0.19 — 2026-09-26

- **Amber Lighthouse Alert & Quick Actions for Failed Renames**: Top navbar lighthouse beacon now glows amber (`warning` tone) whenever an automatic rename fails or requires attention. Failed renames appear directly under **Needs Attention** with full error descriptions, direct **`⟳ RETRY RENAME`**, **`✕ DISMISS ALERT`**, and **`⚡ EDIT WITH FASTTAG`** / **`🎬 OPEN SCENE`** links, plus batch retry/dismiss.
- **Self-Healing Duplicate & Ghost File Pruning**: When scenes are updated or refreshed, Watchtower now automatically purges stale or deleted duplicate file records from its inventory (`DELETE FROM files WHERE scene_id=? AND file_id NOT IN (...)`) and prioritizes active on-disk files. This permanently prevents ghost file references from causing rename errors after duplicate resolution in Stash.
- **Failed Rename Queue Recovery**: Calling retry on a pending rename immediately resets failed renames to available with cleared errors, allowing immediate reprocessing without database intervention.

## 1.0.18 — 2026-09-24

- **Rename & Filing Action Controls**: Enabled `Rename Now` and `Cancel Rename` action buttons while idle and properly disabled during in-flight operations, ensuring quick execution without race conditions.
- **Pending Rename Countdown**: Added real-time countdown timer to pending rename proposals indicating settling status and remaining debounce time.
- **Cascade Renames Opt-In Safeguard**: Added `renameOnPerformerStudioUpdates` setting (defaulting to OFF) to protect against unintended mass renames when third-party scrapers or bulk edits modify performers or studios.

## 1.0.17 — 2026-09-23

- **Unresolved Filing Attention Actions**: Added **`✕ DISMISS ALERT`** to safely clear unresolved filing warnings from Needs Attention, plus direct **`⚡ EDIT WITH FASTTAG`** / **`🎬 OPEN SCENE`** buttons to assign missing metadata without leaving Watchtower.
- **Interactive Scene Navigation**: Replaced static text with interactive `[Scene ID]` pills on unresolved filing cards for one-click Stash scene access and FastTag right-click triggers.
- **Real-Time Backlog Tally**: Dismissed incoming videos now immediately increment the `📁 ORGANISE EXISTING FILES` header counter in real time, ensuring dismissed media remains trackable for later batch organization.
- **Expanded In-App User Guide & Safety Guidance**: Added dedicated sections for Automatic Filing and external file moves in Finder/Explorer, explicitly reinforcing safety checks, testing on small sample folders, and backup practices.

## 1.0.16 — 2026-09-23

- **Background Filing Queue**: Transformed proposal execution into non-blocking server-side background tasks via Stash's task system, allowing users to safely navigate away or queue multiple approvals without stalled or aborted transfers.
- **Interrupted Transfer Recovery**: Added automatic startup and periodic recovery to verify file positions on disk, reconcile Stash scene associations, and restore abandoned or stalled transfers without data loss.
- **Cross-Drive Companion Moves**: Fixed companion relocation across separate filesystem volumes and physical mount points (`shutil.move` cross-device stream fallback), preventing `[Errno 18] Cross-device link` errors.
- **OS Junk-File Filtering**: Excluded system metadata files (`.DS_Store`, `Thumbs.db`, `desktop.ini`) from incoming baseline scans and companion tracking so clean folders show zero remaining files.
- **Filing Approval & Navigation UX**: Enforced single-candidate destination selection, added in-place button confirmation with zero layout shift, auto-scrolled to progress and review proposals, and aligned search controls.

## 1.0.15 — 2026-09-22

- **On-Demand Disk Rescan**: Added **`⟳ Rescan Folders & Recalculate`** to the filing proposal actions menu (`⋮ ACTIONS`), immediately invalidating the 1-hour directory cache to discover newly created, deleted, or renamed folders on physical storage drives without waiting or restarting Stash.
- **Rescan Visual Feedback**: Added immediate in-progress scanning toast notifications, card inline loading spinner banners, and completion confirmation notices so disk sweep activity is always visible.
- **Custom Folder Mappings Filter & Scroll**: Bound the custom folder mappings list inside a scrollable container (`max-height: 340px`) with a real-time client-side search box matching name, entity type, and destination path, keeping `+ Add Custom Folder Mapping` controls persistently visible above.

## 1.0.14 — 2026-09-22

- **Backlog Organiser**: Preserve batch evaluation results and summary counts when re-evaluating individual items after metadata updates.
- **FastTag Keyboard Search**: Disable React-Bootstrap modal focus trap (`enforceFocus: false`) on the Organise Existing Files modal so FastTag search inputs retain focus and keyboard typing immediately upon opening.
- **Onboarding Wizard**: Bound wizard dialog to viewport height (`max-height: calc(100dvh - 3rem)`) with dedicated vertical scrolling on `.lm-wizard-body` and non-shrinking headers/footers, ensuring users with many Stash library roots can scroll Step 2 and always reach navigation buttons.

## 1.0.13 — 2026-09-22

### ⚡ External Moves & Folder Renames (Grouped Reconciliation)
- **Folder Rename & Move Detection**: External folder renames and moves in Finder, Windows Explorer, or scripts are automatically detected and coalesced into single grouped operations rather than generating dozens of individual missing-file errors.
- **Review-Driven Grouped Recovery**: Grouped folder moves and cross-volume relocations are presented in a unified Overview card showing source/destination paths, member counts, and verification status before any changes are committed.
- **Single-Pass Stash Reconciliation**: Once approved, Watchtower executes a single targeted directory scan in Stash, verifying member files by size and checksum/OSHash without full-library sweeps or hashing entire video bodies.
- **Cross-Volume Move Correlation**: Detects cross-device moves (which the OS manifests as delete+create pairs) by matching cryptographic and size fingerprints within a settling window.
- **Duplicate & Copy Group Safety**: Classifies copied folders as duplicate content (`folder_copy`) rather than moves, preserving original scene identities and requiring explicit user review before any new scene ingest.
- **Daemon Restart & Crash Resilience**: All grouped batches and member states are durably tracked in SQLite. Interrupted or in-flight reconciliations automatically recover and resume upon Watchtower restart.
- **Single-File Move Automation**: Unambiguous single-file moves on the same monitored library root continue to reconnect automatically in real-time.
- **Explicit Boundary Handling**: Documented behavior for offline mounts (gated until reconnect), externally re-encoded files (routed to partial review on checksum mismatch), and multi-destination folder splits.

### 📁 Backlog Organiser & Ingest Reliability (Work Package A)
- **Dynamic Backlog Working Set**: The Backlog Organiser dynamically tracks real-time unresolved files, retiring completed or moved items immediately.
- **Atomic Staged Snapshot Replacement**: Protection snapshot regeneration uses atomic staging to prevent baseline corruption if interrupted.
- **Incomplete Download Exclusion**: In-flight downloads (.part, .crdownload, .tmp) and active downloaders are cleanly excluded from backlog scans.
- **Unavailable Storage Root Handling**: Unmounted or offline drive roots display clear warning banners and disable destructive actions without crashing the monitor or losing state.
- **Cached Dynamic Directory Discovery**: Substantially accelerated folder discovery through intelligent TTL-bounded caching.

### 🏷️ Video Quality Filename Token (Work Package B)
- **Optional Canonical Quality Token**: Added `includeVideoQuality` option to embed standard resolution tags (e.g. `[1080p]`, `[720p]`, `[2160p]`) into filenames.
- **Configurable Token Placement**: Choose `start` (prefix) or `end` (suffix) positioning with responsive inline UI controls.
- **Zero-Rescan Ingestion Resolution**: Stored video dimensions from Stash's files table supply the resolution immediately for canonical filenames and read-only test previews without requiring full library rescans.

### 🛡️ Renaming & Filing Architecture Simplification
- **Decoupled Filing & Renaming**: Automatic Filing moves files to destination folders preserving original filenames without creating permanent rename protection locks.
- **Master Renaming Control**: Automatic Renaming toggle exclusively governs whether metadata edits in Stash trigger renames on disk.
- **Safe Schema Migration**: Clears legacy `rename_protected` flags safely in SQLite without enqueuing renames or triggering bulk renaming.
- **Cleaned Configuration**: Removed redundant `autoFilingPreserveFilename` switch from settings and UI.

### 🧹 Operational Retention & Maintenance
- **Bounded Retention Policy**: `prune_operational_records` bounds historical completed/resolved events while preserving actionable proposals and unreviewed issues indefinitely.


## 1.0.12 — 2026-09-21

- Isolate the native Windows filesystem monitor from Stash's console so plugin-operation cleanup cannot interrupt the watcher or terminate Stash.
- Replace Unix-style PID signal probes with non-destructive Windows process-handle checks, preventing liveness checks from terminating the watcher or an unrelated reused PID.
- Save Automatically Start Filesystem Monitor only after watcher startup succeeds, preventing failed starts from enabling an automatic retry loop.
- Preserve the existing detached monitor behaviour on macOS and Linux.

## 1.0.11 — 2026-09-19

- File-move reliability & transient retry: bounded retries with exponential backoff for transient filesystem permission and lock errors (EPERM, EACCES, EBUSY) during moved file verification, preserving moves for safe later retry rather than abandoning them.
- Rapid chained move support: follow persistent move history and verify final destination identity for rapid chained/consecutive moves (A -> B -> C).
- Safe NAS recovery: retain in-flight moves across network-share disconnects and recover unverified moves automatically on startup or root reconnection.
- Automatic companion resolution: automatically verify and resolve companion image sidecars (.jpg, .png, etc.) alongside reconnected videos upon successful Stash reconciliation.
- Monitor lifecycle logging: record MONITOR STARTED and MONITOR STOPPED events in activity history with timestamps, using process ownership and state transitions to prevent duplicate entries during plugin reloads.
- Reconnecting status & attention accuracy: distinguish in-flight file moves actively being processed by MoveWorker as "Reconnecting" (or "Waiting for retry") in HAPPENING NOW, eliminating false "Needs Attention" warnings.
- Early companion grace window: add a bounded 5-second grace period displaying "WAITING FOR VIDEO" for companion JPGs that arrive ahead of their video move.
- Strict ambiguity & failure visibility: ambiguous companions matching multiple videos and standalone JPGs without video association remain visible and actionable under Needs Attention, never hidden.

## 1.0.10 — 2026-09-17

- Non-blocking incoming scans: fallback checks, startup recovery, and network reconnect recovery never execute synchronous recursive `rglob()` on worker or caller threads.
- Bounded per-folder single-flight scan isolation: strictly at most one active scan thread per configured incoming folder, preventing thread growth or queue unboundedness.
- Independent folder failure isolation: if one network mount or incoming folder hangs during directory traversal, healthy incoming folders continue scanning independently.
- Non-blocking directory ingest (`submit_tree`): zero filesystem I/O before dispatch, ensuring directory create/move events never freeze the watchdog event loop on hung NAS mounts.
- Bounded directory scan locking: nested directory events are keyed to their owning configured incoming folder, sharing the single-flight scan lock.
- Process shutdown safety: all incoming scan threads run as daemon threads, ensuring unkillable kernel filesystem hangs never prevent clean daemon or Stash shutdown.

## 1.0.9 — 2026-09-17

- Add robust network-share disconnect and hang resilience for NAS/SMB/NFS mounts with non-blocking availability probing and thread pool isolation.
- Add bounded single-flight deletion scheduler preventing thread exhaustion during bulk or rapid deletion operations.
- Replace full inventory table scans with indexed range queries in find_scene_for_companion.
- Propagate notification preference hot-reloads dynamically without requiring a daemon restart.
- Enhance image companion pairing with explicit rules for generic artwork, ambiguous matches, and unrelated images, adding Review actions for Dismiss and Ignore.
- Seamlessly preserve single logical candidates across browser download lifecycles (Chrome .com.google.Chrome.* -> Unconfirmed *.crdownload -> .mp4, Firefox .part, Safari .download), eliminating intermediate fragmentation into false problem events.
- Strictly classify only true companion extensions as companions, preventing temporary download files from triggering false companion moves.
- Register temporary downloads completing outside incoming folders as newly created videos rather than uninventoried moves.


## 1.0.8 — 2026-09-15

- Bundle `watchdog` 6.0.0 with Watchtower so filesystem monitoring works in clean Stash Docker containers without a separate `pip install`.
- Keep the dependency private to the plugin so container and host Python installations are not modified.
- Add an isolated filesystem-event test that verifies the bundled package without access to system site-packages.
- Generate contact sheets with FFmpeg when ImageMagick is unavailable, using a bundled Roboto font and lossless intermediate images.

## 1.0.7 — 2026-09-14

- Warn users and require confirmation when enabling the beta Automatic Renaming feature.
- Add an optional Stash scene date to generated filenames, using the fixed sortable `YYYY-MM-DD` format.
- Allow the optional scene date at the beginning or end while keeping it disabled by default.
- Prevent duplicate dates by conservatively recognising an exact matching Stash date at title boundaries.
- Preserve previous managed dates so scene-date edits cannot produce both old and new dates in a filename.
- Correct connective-word boundary matching used when removing duplicated studio and performer metadata.
- Add focused date, collision, companion-file, compatibility and UI regression coverage.

## 1.0.6 — 2026-09-13

- Track plausible encoded replacements as neutral, persistent work in progress while the original remains available.
- Preserve overnight and batch transcoding candidates across Watchtower and Stash restarts without raising premature problem alerts.
- Reconcile only after the original disappears and the five-second decision window finds exactly one unowned candidate.
- Keep ambiguity and ownership conflicts fail-closed before scanning, after scanning and during the final inventory update.
- Let users explicitly review a candidate as an independent new file without cancelling other scheduled reconciliation work.
- Clear abandoned candidates when their encoded output disappears and expose failed reconciliation as an actionable review.

## 1.0.5 — 2026-09-13

- Fail closed when a transcoder replacement destination belongs to another file or scene.
- Consider every plausible same-folder replacement and refuse ambiguous candidates before scanning or reconnecting.
- Revalidate replacement ownership and uniqueness before scanning, after scanning and inside the final inventory transaction.
- Allow the detached filesystem monitor to reload itself when a plugin update replaces its code on disk.
- Treat Dismiss as applying to one filesystem-event occurrence so a later identical event becomes actionable again.

## 1.0.4 — 2026-09-13

- Prevent weak or ambiguous companion-file matches from moving artwork, subtitles or other sidecars to the wrong scene.
- Restrict weak companion matching to the video's directory while allowing only explicit, unique compound matches across directories.
- Preserve manual external video renames unless Stash reports an explicit naming-metadata change.
- Add opt-in compatibility for strong same-folder replacements created by FileFlows, HandBrake, Tdarr and similar transcoders.
- Support both delete-first and created-first transcoder replacement workflows, including extension changes and videos without companions.
- Keep strict size/hash move verification as the default and leave ambiguous replacement candidates for review.
- Prevent companion destination collisions from overwriting existing files and resolve stale create/delete events after confirmed reconnection.

## 1.0.3 — 2026-09-13

- Keep renamed videos and companion files together if Stash succeeds but Watchtower's local cache update fails, then recover the cache from Stash when possible.
- Enable SQLite foreign-key enforcement on every database connection.
- Repair pairing-title detection by replacing corrupt control characters with valid word-boundary matching.
- Measure abandoned rename work from processing start rather than original enqueue time.
- Make companion relocation for verified external moves preflighted and rollback-safe.
- Require explicit trust before executing a custom contact-sheet program, with executable validation and clearer guidance.
- Verify the monitor process command and unique token so a reused PID cannot be mistaken for Watchtower.

## 1.0.2 — 2026-09-13

- Recheck deleted paths immediately before removing a stale Stash scene.
- Refuse automatic removal for multi-file scenes, including files on offline storage.
- Show live file counts and percentage while onboarding builds its baseline inventory.
- Correct the remaining macOS-only startup wording in the help guide.
- Add executable onboarding-state, progress-formatting, and inventory-progress tests.

## 1.0.1 — 2026-09-13

- Make guided setup require an online Stash library root and a completed baseline inventory.
- Lock onboarding navigation while indexing, and provide clear retry guidance after failures.
- Prevent unsafe deletion of multi-file Stash scenes during filesystem review.
- Restrict bulk filesystem review to dismissal; corrective actions remain per-item.
- Harden Windows notification handling and protect startup connection data permissions.
- Correct multi-folder, cross-platform, database, and incoming-file guidance.
- Improve long activity-name wrapping and accessibility labels.
- Add automated UI and regression coverage for the new safeguards.
