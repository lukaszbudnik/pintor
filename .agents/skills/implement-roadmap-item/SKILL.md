---
name: implement-roadmap-item
description: >-
  Implements a single item from ROADMAP.md end-to-end following pintor's
  backward-compatibility, storage format v1, Java 17/Gradle verification,
  documentation, and PR workflow. Use when asked to implement, build, or ship
  a specific roadmap item (e.g., "1.1", "1.3", "2.1") or the next pending item
  in ROADMAP.md.
---

# Implement Roadmap Item

Follow this procedure for **one** `ROADMAP.md` item per branch/PR. Always enforce `AGENTS.md`.

## Steps

1. **Sync and branch**
   - Run `git fetch origin && git checkout main && git merge --ff-only origin/main`.
   - Select the requested item ID in `ROADMAP.md` (or the first `⬜` item top-to-bottom if none was specified; parked `⏸️` items are only picked when explicitly requested).
   - Create a branch off `main` using a descriptive prefix (`feat/<slug>`, `fix/<slug>`, `perf/<slug>`, `docs/<slug>`, `chore/<slug>`).

2. **Design and compatibility check**
   - Read the item's **Problem**, **Proposal**, and **Acceptance criteria** in `ROADMAP.md`, then inspect `ARCHITECTURE.md` and all affected classes in `src/main/java/com/github/lukaszbudnik/wal/`.
   - Verify backward compatibility for existing public APIs (`WriteAheadLog`, `FileBasedWAL` constructors, `WALEntry`, `WALMetrics`, `FileRotationCallback`) and storage format version `1` fixtures in `src/test/resources/v1-wal-files/`.
   - If a requirement has unresolved design ambiguity (e.g., choosing between Option A and Option B in `1.1`, or `CHECKPOINT_ENTRY` in `3.2`) or a breaking change not settled in `ROADMAP.md`, clarify with the user before coding (interactive mode) or choose the safest backward-compatible default and document the rationale and escape hatch in the PR description (unattended mode).

3. **Mark in progress and implement**
   - Update the item's status in `ROADMAP.md` to `🟨`.
   - Implement the minimal, cohesive solution plus focused JUnit tests covering every acceptance criterion (happy path, corruption/error path, crash/reopen recovery path, multi-threaded concurrency path, and backward-compatibility path as applicable).
   - Never leave disabled or no-op `assertTrue(true)` tests in touched test classes.

4. **Run mandatory local verification gates**
   - Format Java sources if needed: `./gradlew spotlessApply`.
   - Run and verify zero errors/warnings:
     - `./gradlew spotlessCheck`
     - `./gradlew build` (compiles on Java 17 toolchain, passes unit/integration tests, runs `spotlessCheck`, and enforces JaCoCo `>= 0.80` coverage)
   - If write, read, spanning, range-query, or recovery hot paths changed, also run `./gradlew performanceTest`.
   - For benchmark work (`4.1`), document hardware, JDK version, and reproducible `./gradlew` commands in `PERFORMANCE.md`.
   - Confirm no untracked build outputs or temporary WAL files remain in the working tree.

5. **Adversarial self-review**
   - Inspect `git diff main...HEAD` and check specifically for:
     - Silent behavior changes, broken public constructors, or storage format v1 regressions against `src/test/resources/v1-wal-files/`
     - Unreleased `ReadWriteLock` locks, leaked `RandomAccessFile` / `FileChannel` handles (especially on stream cancellation or exceptions), or unsynchronized access to `walFiles` / `currentSequenceNumber`
     - Spanning-entry edge cases: single-file atomicity on rotation, post-`LAST_PART` page buffer reset/state, and alignment across all supported page sizes (`4KB`–`64KB`)
     - Missing `WALException` context, unvalidated inputs, or skipped acceptance criteria

6. **Update documentation and `ROADMAP.md`**
   - Update `README.md` (API examples, configuration, durability notes, and removing resolved limitations under **Current Status & Known Limitations**) and `ARCHITECTURE.md` (keeping it strictly accurate to the updated implementation).
   - Verify any new or updated Java snippets in `README.md` match the real public API and compile cleanly.
   - Check off completed acceptance criteria in `ROADMAP.md`, flip the item status to `✅`, and append a concise row to the **Work log** table.

7. **Commit and hand off**
   - Verify `git status` contains only intended tracked changes.
   - Commit locally using Conventional Commits (e.g., `fix(wal): ...`, `feat(query): ...`, `perf(read): ...`).
   - If the user asked for unattended PR creation and `gh` is installed and authenticated: push the branch, open a PR via `gh pr create` (listing summary, verification results, and compatibility notes), and monitor `gh pr checks --watch` (`Java CI with Gradle`).
   - Otherwise, do not push; provide the exact `git push -u origin <branch>` command and a concise summary of changes and verification results.
