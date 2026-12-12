# Contributing to Pintor

Thanks for your interest in contributing to Pintor! Human and well-tested AI-assisted pull requests are both welcome.

## Finding Something to Work On

1. Open [ROADMAP.md](ROADMAP.md) and pick the highest-priority pending item (`⬜`). Parked items (`⏸️`) should be discussed in an issue before implementing.
2. Read the item's **Problem**, **Proposal**, and **Acceptance criteria** carefully.
3. Read [ARCHITECTURE.md](ARCHITECTURE.md) before modifying `FileBasedWAL` or storage/query internals so your change preserves all binary-format, concurrency, and rollback invariants.

## Prerequisites

- **Java 25 LTS** (auto-provisioned by Gradle's toolchain and daemon JVM configuration via Foojay if not installed locally)
- **Gradle Wrapper** (`./gradlew` included in the repository)

## Development Workflow

1. Sync `main` and create a focused branch off it (`feat/<slug>`, `fix/<slug>`, `perf/<slug>`, `docs/<slug>`, `chore/<slug>`):
   ```bash
   git fetch origin && git checkout main && git merge --ff-only origin/main
   git checkout -b fix/my-change
   ```
2. Keep **one logical change per PR** — do not bundle unrelated refactors.
3. Write focused JUnit tests covering every acceptance criterion (happy path, corruption/error path, crash/reopen recovery, and concurrency as applicable). Never leave disabled or no-op `assertTrue(true)` tests.
4. Keep runtime dependencies minimal (`slf4j-api` and `reactor-core` only unless a roadmap item explicitly specifies otherwise).
5. Use [Conventional Commits](https://www.conventionalcommits.org/) (`fix(wal): ...`, `feat(query): ...`, `docs: ...`) with a concise body summarizing key changes and verification results.

## Backward Compatibility (Non-Negotiable)

- Existing public APIs (`WriteAheadLog`, `FileBasedWAL` constructors, `WALEntry`, `WALMetrics`, `FileRotationCallback`, `WALException`) must remain backward compatible. Any unavoidable behavioral change requires an explicit config/builder option or deprecation path documented in [README.md](README.md) and [ARCHITECTURE.md](ARCHITECTURE.md).
- Storage format version `1` fixtures under `src/test/resources/v1-wal-files/` are **immutable**. Never modify or delete them to make tests pass; `BackwardCompatibilityTest` must stay green against untouched fixtures.

## Local Verification Gates

Run these checks before opening or updating a PR (the same gates run in `.github/workflows/gradle.yml` on every PR):

```bash
# Auto-format with Google Java Format (Spotless)
./gradlew spotlessApply

# Full verification: compile (Java 25), JUnit tests, spotlessCheck, JaCoCo >= 80% instruction coverage
./gradlew spotlessCheck build

# Also run when changing write, read, spanning, range-query, or recovery hot paths
./gradlew performanceTest
```

Before pushing, update:
- [README.md](README.md) if public APIs, defaults, durability notes, or **Current Status & Known Limitations** changed.
- [ARCHITECTURE.md](ARCHITECTURE.md) if internal format, concurrency, error-handling, or query behavior changed.
- [ROADMAP.md](ROADMAP.md) acceptance criteria checkboxes and inline item heading status (`✅ (YYYY-MM-DD)`).

## Submitting a Pull Request

- Fill out [.github/pull_request_template.md](.github/pull_request_template.md) completely, referencing the `ROADMAP.md` item ID and checking all compatibility and verification items honestly.
- Confirm the required CI check (`Java CI with Gradle / build`) passes (`dependency-submission` runs automatically on pushes to `main` and same-repo PRs, and is skipped on external fork PRs where `GITHUB_TOKEN` is read-only).

## AI-Assisted Contributions

Coding agents and AI-assisted contributors should follow these repo-local specifications as the single source of truth (rather than duplicating them here):

- [AGENTS.md](AGENTS.md) — non-negotiable engineering rules, repository map, and mandatory verification gates.
- [.agents/skills/implement-roadmap-item/SKILL.md](.agents/skills/implement-roadmap-item/SKILL.md) — end-to-end roadmap implementation procedure, rework-round traceability, and deterministic development metrics collection (`collect_dev_metrics.py`).
