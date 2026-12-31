# Releasing rust-airflow

This repository follows the Apache Airflow release shape: a release candidate is built, signed and
exercised before the final release, and the final release promotes the tested candidate instead of
rebuilding it. The project version is its own SemVer; the Apache Airflow version it implements is
compatibility metadata.

## Versioning

- The single version is `[workspace.package] version` in `Cargo.toml`; every crate inherits it with
  `version.workspace = true`.
- The project version starts at `0.1.0`. Until `1.0.0`, a breaking change bumps the minor version
  (`bump-minor-pre-major`), a feature bumps the minor and a fix bumps the patch.
- `airflow version` and `GET /api/v2/version` keep reporting `3.4.1` for Airflow parity. Our version
  is exposed in the OCI labels (`org.opencontainers.image.version`), in the release notes and in the
  image tags. The Airflow version is in
  `io.github.rodrigomcoelho.airflow-rust.airflow-version=3.4.1`.

| rust-airflow | Apache Airflow |
| --- | --- |
| `0.x` | `3.4.1` |

## The flow

A release is cut from a `release/X.Y.x` branch, so `main` stays open while the candidate is
validated (ADR-133). In the diagram, "push" and "release PR" mean that branch.

```
push to release/X.Y.x (image.yml also runs on main)
  │
  ├─ image.yml ──────────────► build and test only (no image tags published)
  │    └─ quickstart.yml ────► compose from the commit under test, image built in the run
  └─ release-please.yml ─────► opens or updates the release PR "chore: release X.Y.Z"
                                   │
              maintainer runs      │  Release candidate (workflow_dispatch from main, branch=release/X.Y.x)
                                   ▼
                        reads the open release PR; builds from its head commit
                        image.yml (workflow_call) ─► :X.Y.Z-rc.N, SBOM + provenance
                        cosign keyless sign + immediate verify
                        quickstart.yml (workflow_call) ─► exact image, amd64 + arm64
                        GitHub pre-release vX.Y.Z-rc.N (created after the checks)
                          notes: the release PR changelog
                          assets: docker-compose.yaml pinned to the RC, SHA256SUMS
                                   │
                        testers pull :X.Y.Z-rc.N and vote
                                   │  fix → release-please updates the PR → new RC
                                   ▼
                        merge the release PR (squash)
                                   │
                        release-please creates tag vX.Y.Z and the GitHub Release
                                   │
                                   ▼
                        release.yml (chained from release-please)
                          pick the latest vX.Y.Z-rc.N
                          require tree(vX.Y.Z) == tree(vX.Y.Z-rc.N)
                          require the RC pre-release records a passing quickstart
                          require a valid cosign signature on the RC digest
                          imagetools create :X.Y.Z, :X.Y, :X (>= 1.0), :latest
                          upload docker-compose.yaml + SHA256SUMS to the release
```

An RC is a vote, not a release: it is a pre-release, its image tag is never `latest`, and it never
moves the stable tags.

## 1. Validation on main and pull requests

`image.yml` runs on every push to `main` and every pull request. It builds amd64 and arm64 on
`main` and only amd64 on a pull request, then calls `quickstart.yml` against the commit under test,
with the image built in the run and the browser smoke. A pull request that changes only
documentation or harness scripts skips the build. These runs publish no image tags: only the
release candidate (through the reusable `workflow_call` path) and the final promotion do. To run
unreleased code, build from a checkout with `compose.build.yaml`.

## 2. The release PR

`release-please` runs on every push to `release/X.Y.x` with Conventional Commits and keeps one
open release PR per branch, titled `chore: release X.Y.Z`. The PR contains:

- `CHANGELOG.md`
- `version.txt`
- `.release-please-manifest.json`
- `Cargo.toml` (`[workspace.package] version`)
- `Cargo.lock` (all workspace crates)
- the pinned version in `README.md`, `README.pt-BR.md` and `docker-compose.yaml`

The configuration uses the `simple` release strategy and TOML extra files. release-please's `rust`
strategy (and its `cargo-workspace` plugin) cannot handle `version.workspace = true` members today,
so the same release PR updates the workspace version and every lockfile entry through
`extra-files`. A stale lockfile fails the locked image build, so the release PR cannot ship with a
mismatched `Cargo.lock`.

## Release branch

There is no release PR on `main`, so read the version from the commits since the last release:

```bash
git fetch origin
base=$(git show origin/main:release-please-config.json | jq -r '."last-release-sha"')
git log --format=%s "$base"..origin/main | grep -E '^(feat(\([^)]*\))?!?|[a-z]+(\([^)]*\))?!):'
```

A line means a minor release: at the freeze, create `release/X.Y.x` from `main`, with `Y` one above
the last release (until `1.0.0` a breaking change bumps the minor too):

```bash
git push origin origin/main:refs/heads/release/X.Y.x
```

No line means a patch: cherry-pick the fixes to the branch of the current line.

release-please then opens the release PR that targets the branch, and computes its version from the
manifest and the commits.

- A fix lands on `main` first, through a normal PR. Then it is cherry-picked on a branch from
  `release/X.Y.x` and merged with a PR into `release/X.Y.x` (`git cherry-pick -x <commit on main>`,
  keeping the commit title, so the changelog has it). No other commit goes to a release branch.
- A patch of an older line uses the branch of that line, see [Patch an older line](#patch-an-older-line).
- A new branch is cut from `main` only for a minor release: the RC workflow refuses a version that
  does not belong to `X.Y`.

### After the promotion

For a patch of an older line, follow [Patch an older line](#patch-an-older-line) instead.

The release commit is on the branch only, so bring it to `main` in a PR titled
`chore: port the X.Y.Z release files to main`, before anything else is released:

1. Cherry-pick the release commit (`git cherry-pick -x vX.Y.Z`): `CHANGELOG.md`, `version.txt`,
   `.release-please-manifest.json`, `Cargo.toml`, `Cargo.lock`, the READMEs and
   `docker-compose.yaml`.
2. In the same PR set `"last-release-sha"` at the top level of `release-please-config.json` to
   `git merge-base origin/main origin/release/X.Y.x`. A release branch cut later from `main` does
   not have `vX.Y.Z` in its history; without this, release-please lists up to 500 old commits in its
   changelog. Fixes that were cherry-picked appear again in that changelog; remove them from the
   release PR if needed.

### Patch an older line

A patch `X.Y.Z` whose line has no branch, or whose `main` already has work for the next minor, starts
from the last tag of the line:

```bash
git fetch origin --tags && git push origin vX.Y.W:refs/heads/release/X.Y.x   # W: last patch of X.Y
```

A tag older than ADR-133, such as `v0.3.1`, has workflows that ignore release branches, so
release-please opens nothing. For `0.3.2`, create `release/0.3.x` from `v0.3.1`, then merge this into
it with a PR before the fixes:

```bash
git switch -c ci/release-0.3.x origin/release/0.3.x
git checkout origin/main -- .github/workflows/release-please.yml .github/workflows/lint.yml \
  .github/workflows/parity-harness.yml
git commit -m "ci: accept release branches"
```

Then cherry-pick the fixes and release as usual. What goes back to `main` depends on the line:

- **It is still the newest release** (no later `X.Y` is out): do all of
  [After the promotion](#after-the-promotion).
- **A later `X.Y` is already out:** port only the new `CHANGELOG.md` section. Do not cherry-pick the
  release commit, which would take the version, manifest and compose file of `main` back, and leave
  `last-release-sha` as it is.

## 3. Cut a release candidate

The maintainer dispatches **Release candidate** from `main` with `branch` = `release/X.Y.x` (`rc`
and `ref` empty; `ref` is only for [a release PR merged before its RC](#troubleshooting)). The
workflow definitions come from `main`, the released tree from the branch. The workflow:

1. Finds the single open release PR into `branch` labelled `autorelease: pending`.
2. Reads `X.Y.Z` from the PR head and checks that `version.txt` agrees.
3. Chooses `N` as the highest existing `vX.Y.Z-rc.N` plus one (or uses the optional input).
4. Calls `image.yml` with the PR head commit, so the image is built from the same tree the final
   release would contain. The push is `:X.Y.Z-rc.N`, built natively on amd64 and arm64.
5. Signs the manifest digest with cosign keyless. The signing job is the only job with
   `id-token: write`. The CI identity is
   `release-candidate.yml@refs/heads/main`; run the workflow from `main`.
6. Calls `quickstart.yml` with that exact image on both architectures, including the browser smoke.
7. Creates the git tag `vX.Y.Z-rc.N` on the PR head and the GitHub pre-release. The tag is created
   last, so a failed build or quickstart does not leave a tag behind.

The pre-release body carries the changelog section from `CHANGELOG.md`, the Airflow compatibility
line and the machine-readable marker
`<!-- rust-airflow:quickstart-passed version=X.Y.Z-rc.N -->`. The final promotion checks that marker.
Assets are the compose file pinned to the RC image and `SHA256SUMS`.

Testers verify and run the RC, in a directory with the `.env` from the README quick start. Verifying
needs cosign v3: cosign 2.4.1 answers `no signatures found`.

```bash
cosign verify ghcr.io/rodrigomcoelho/airflow-rust:0.1.0-rc.1 \
  --certificate-identity https://github.com/rodrigomcoelho/airflow-rust/.github/workflows/release-candidate.yml@refs/heads/main \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com

curl -Lfo docker-compose.yaml \
  https://github.com/rodrigomcoelho/airflow-rust/releases/download/v0.1.0-rc.1/docker-compose.yaml
docker compose up airflow-init
docker compose up -d
```

## 4. Cut the final release

Merging the release PR (squash) makes release-please create the tag `vX.Y.Z` and the GitHub
Release. The `promote` job in the same workflow run calls `release.yml`, which **promotes the RC
manifest and never rebuilds**:

1. Validate that the tag is a stable `vX.Y.Z`.
2. Find the latest `vX.Y.Z-rc.N` tag.
3. Require that the RC pre-release exists, is a pre-release, and contains the
   `quickstart-passed` marker.
4. Require `cosign verify` on the RC manifest digest with the release-candidate workflow identity.
5. `docker buildx imagetools create -t ...:X.Y.Z -t ...:X.Y [-t ...:X] [-t ...:latest] <digest>`.
6. Assert every promoted tag resolves to the same digest. Signatures and attestations are attached
   to the digest, so they stay valid for the promoted tags.
7. Upload `docker-compose.yaml` (pinned to `vX.Y.Z`) and `SHA256SUMS` to the GitHub Release, and add
   the Apache Airflow compatibility line to the notes.

### The tree-equality check

The RC tag points at the release PR head commit. The final tag points at the squash merge of that
PR. If the PR is unchanged and its base branch has not moved since the RC, the squash commit has exactly the
same tree:

```bash
git rev-parse "vX.Y.Z^{tree}"         # final tag, created by release-please
git rev-parse "vX.Y.Z-rc.N^{tree}"    # RC tag, created on the release PR head
```

If the base branch moved or the release PR changed after the RC, the trees differ and `release.yml` stops with
a message telling the maintainer to cut a new RC. This is intentional: the tested tree must be the
released tree.

`latest` moves only when `vX.Y.Z` is the highest stable tag. The major tag (`X`) is added from
`1.0.0` on and only for the latest stable release. A patch release on an older line still publishes
`X.Y.Z` and `X.Y`, but does not move `latest` or `X`.

## Maintainer steps for a release

1. [Create the release branch](#release-branch) and wait for its release PR `chore: release X.Y.Z`.
2. Actions → **Release candidate** → *Run workflow*, branch `main`, input `branch` =
   `release/X.Y.x`, `rc` and `ref` empty.
3. Wait for the pre-release `vX.Y.Z-rc.N`. Confirm its assets, the green quickstart on both
   architectures and the image `ghcr.io/rodrigomcoelho/airflow-rust:X.Y.Z-rc.N`.
4. Testers run the RC compose or set
   `AIRFLOW_IMAGE_NAME=ghcr.io/rodrigomcoelho/airflow-rust:X.Y.Z-rc.N` and verify the signature.
5. If anything fails: fix it on `main`, cherry-pick it to the release branch, wait for
   release-please to update the release PR, and run the RC workflow again; do not merge the release
   PR until an RC of the current tree has passed.
6. Squash-merge the release PR into `release/X.Y.x`. Push nothing else to that branch between the RC
   and the merge.
7. release-please creates `vX.Y.Z` and the GitHub Release; **Promote the release** runs
   automatically.
8. Verify the release assets, the tags `X.Y.Z`, `X.Y`, `latest`, the signature on
   `ghcr.io/rodrigomcoelho/airflow-rust:X.Y.Z`, and the OCI label
   `io.github.rodrigomcoelho.airflow-rust.airflow-version=3.4.1`.
9. [Port the release files to `main`](#after-the-promotion).

### Promoting a release by hand

`release.yml` also has `workflow_dispatch` with a `tag` input. Use it only to retry a failed
promotion or to promote an existing stable tag after fixing infrastructure. It performs the same
tree, quickstart, signature and digest checks.

## Operational notes

- **Release PRs do not trigger CI.** release-please uses `GITHUB_TOKEN`, so PR checks are skipped by
  design. The RC workflow is the validation gate: it builds and runs the release PR tree.
- **Repository settings.** Enable *Allow GitHub Actions to create and approve pull requests* so
  release-please can open the release PR. The package `ghcr.io/rodrigomcoelho/airflow-rust` must be
  writable by the repository's `GITHUB_TOKEN` (the default for a package linked to the repository).
- **Permissions.** Workflows default to `contents: read`; `packages: write` is limited to the image,
  signing and promotion jobs, `id-token: write` only to the RC signing job, and `contents: write` only to the
  release PR, RC and promotion jobs.
- **Concurrency.** `release-please` has one group per branch; release candidates and releases share
  `release-flow`, both with `cancel-in-progress: false`, so two RCs or two releases cannot race and a
  new RC cannot run in the middle of a promotion.
- **No visible commits.** release-please only opens a release PR when there is a commit in a visible
  changelog section (`feat`, `fix`, `perf`, `refactor`, `docs`, `ci`, `chore`). `build`, `test` and
  `style` are hidden. Dependabot writes `chore(deps)`, which release-please parses as `chore`; that
  section is named **Dependencies**.
- **Image labels.** RC images carry the target stable version in `org.opencontainers.image.version`
  (`0.1.0`) and the RC tag in `org.opencontainers.image.ref.name` (`0.1.0-rc.1`). That way the
  promoted stable image keeps the correct version label without a rebuild.
- **Failed RC.** The git tag is only created after the image, signature and quickstart pass. If an
  earlier step fails, rerun the workflow with the same RC number (or leave it empty).

## Troubleshooting

- **Promotion fails with a tree mismatch or without a release candidate.** The stable image tags
  were not moved. If the release PR is still open, do not merge it: run the RC workflow again on the
  current PR head. If it was already merged, release-please has created `vX.Y.Z`: run **Release
  candidate** from `main` with `ref` = `vX.Y.Z`, then run **Promote the release** with
  `tag` = `vX.Y.Z`.
- **Promotion fails on the signature.** The identity is
  `release-candidate.yml@refs/heads/main`; an RC dispatched from another branch or tag is rejected.
  Re-cut the RC from `main`.
- **The RC workflow cannot find a release PR.** release-please only opens one when there is a
  visible commit since the last release. Merge a `feat`, `fix`, `perf`, `refactor`, `docs`, `ci` or
  `chore` commit, or wait for the next feature.
- **An RC failed before the tag was created.** Rerun the workflow with the RC input empty; it reuses
  the same number until a tag exists and overwrites the image tag with the current release PR tree.
  Set the input explicitly only to skip a number on purpose.

## Release checklist

Do not merge the release PR before every step below is done. Merging it cannot be undone: it creates
the tag and the GitHub Release.

1. Merge what belongs in the release, including the upgrade notes
   ([`docs/UPGRADING.md`](docs/UPGRADING.md)) and both READMEs.
2. Freeze: [create the release branch](#release-branch). `main` stays open.
3. Check that the release PR of the branch contains the head of the branch.
4. Require the full parity run (`gh workflow run parity-harness.yml --ref release/X.Y.x -f all=true`,
   12 groups at once) and CI to be green on that commit.
5. Cut a release candidate.
6. With the candidate image: run the [upgrade check](#upgrade-and-rollback) and the
   [soak](#soak) for 260 minutes ([patch releases](#patch-releases) soak less).
7. Squash-merge the release PR, check the promotion and
   [port the release files to `main`](#after-the-promotion).

A fix found on the way goes to `main`, is cherry-picked to the release branch, and the checklist
restarts at step 3.

## Upgrade and rollback

```bash
gh workflow run upgrade-check.yml -f image=X.Y.Z-rc.N
```

The **Upgrade check** workflow runs the quick start of the previous release on one GitHub-hosted
runner (linux/amd64) under `harness/upgrade/`, creates runs, variables, a connection and a pool,
and then follows [`docs/UPGRADING.md`](docs/UPGRADING.md): upgrade to the candidate, roll back,
upgrade again. It fails when a finished run, task, XCom, asset event or task log is lost or changed,
when a variable, connection, pool or user differs, when a run fails, or when a service is unhealthy
or restarts. When `docs/UPGRADING.md` gets a new step, add it to `harness/upgrade/run.sh`.

It does not cover arm64, `LocalExecutor`, plugins, extra providers, an external database or restoring
a dump.

## Soak

```bash
gh workflow run soak.yml -f image=X.Y.Z-rc.N -f minutes=260
```

The **Soak** workflow runs the candidate with its compose file on one GitHub-hosted runner
(linux/amd64) under `harness/soak/`: seven Dags (per-minute ETL, asset consumer, mapped,
deferrable, retry, reschedule sensor, 4-minute task) and a loop of API calls. It samples every
minute, fails on any criterion below and keeps the samples and logs as an artifact for 14 days.
The job limit of 6 h caps the load at 300 minutes.

1. No container restart or OOM; every long-running service healthy in every sample.
2. No failed or `upstream_failed` task and no failed Dag run.
3. No stuck work: no queued or scheduled task older than 5 min, no running task over 10 min, no
   deferred or retrying task untouched for 7 min, no run unfinished after 20 min.
4. No panic and no error line. The workflow fails on every `error`, `fatal`, `panic` or `traceback`
   line; the maintainer may accept the run only after showing that a line does not come from a
   product bug.
5. Memory per service: median of the last hour at most median of hour 2 x 1.15 + 20 MiB, and no
   steady rise. The workflow checks the formula and prints the slope; the rise is judged by reading
   it. It needs a run of 3 h or more, so a 60 minute soak does not check memory.
6. Database connections: below 80, none idle in transaction over 60 s, and (runs of 2 h or more)
   last-hour median at most first-hour median + 5.
7. API: at least 99.5 % 2xx, no 5xx, p95 under 2 s.
8. Each time-scheduled Dag gets at least 98 % of its scheduled runs.

The workflow does not cover upgrade and rollback (see above), arm64, or many Dags.

## Patch releases

- A bug in security, data, tasks, or a service that does not start gets a patch release within
  24 hours. Other fixes are released as soon as they are merged.
- Every patch goes through a release candidate on its release branch; `main` stays open.
- Do not hold a patch to collect more fixes.
- Step 6 of the checklist is shorter for a patch: run the upgrade check always; soak for 60 minutes when
  the patch changes the scheduler, the worker or database access, and skip the soak otherwise.
  Releases with new features keep the 260 minute soak.
- The fix PR updates the documentation and both READMEs.

## Local validation

```bash
actionlint
cargo build --workspace --locked
cargo test --workspace --locked
gh auth token | xargs -I{} release-please release-pr --dry-run --token={} \
  --repo-url=rodrigomcoelho/airflow-rust --target-branch=release/X.Y.x
```
