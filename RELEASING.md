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
| `0.1.x` | `3.4.1` |

## The flow

```
push to main
  │
  ├─ image.yml ──────────────► build only, amd64 + arm64 (nothing published)
  ├─ quickstart.yml ─────────► compose from the commit under test, image built in the run
  └─ release-please.yml ─────► opens or updates the release PR "chore: release X.Y.Z"
                                   │
              maintainer runs      │  Release candidate (workflow_dispatch, from main)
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

Every push to `main` and every pull request builds the image for both architectures and runs
`quickstart.yml` against the commit under test, with the image built in the run and the browser
smoke. Neither workflow publishes anything: no branch, commit, version or RC tags. Only the release
candidate (through the reusable `workflow_call` path) and the final promotion publish image tags.
To run unreleased code, build from a checkout with `compose.build.yaml`.

## 2. The release PR

`release-please` runs on every push to main with Conventional Commits and keeps one open release PR
titled `chore: release X.Y.Z`. The PR contains:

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

## 3. Cut a release candidate

The maintainer dispatches **Release candidate** from `main` (`rc` empty). The workflow:

1. Finds the single open release PR labelled `autorelease: pending`.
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

Testers verify and run the RC:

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
PR. If the PR is unchanged and main has not moved since the RC, the squash commit has exactly the
same tree:

```bash
git rev-parse "vX.Y.Z^{tree}"         # final tag, created by release-please
git rev-parse "vX.Y.Z-rc.N^{tree}"    # RC tag, created on the release PR head
```

If main moved or the release PR changed after the RC, the trees differ and `release.yml` stops with
a message telling the maintainer to cut a new RC. This is intentional: the tested tree must be the
released tree.

`latest` moves only when `vX.Y.Z` is the highest stable tag. The major tag (`X`) is added from
`1.0.0` on and only for the latest stable release. A patch release on an older line still publishes
`X.Y.Z` and `X.Y`, but does not move `latest` or `X`.

## Maintainer steps for the first release

### `0.1.0-rc.1`

1. Merge the release-flow PR to `main` with a squash merge and a visible conventional title (for
   example `ci: add the release flow`). Do not add `Release-As`: the first release is `0.1.0` by
   configuration.
2. Wait for **Release please** to open `chore: release 0.1.0`. Confirm it is the only open PR with
   the `autorelease: pending` label.
3. Actions → **Release candidate** → *Run workflow*, branch `main`, `rc` empty.
4. Wait for the pre-release `v0.1.0-rc.1`. Confirm its assets, the green quickstart on both
   architectures and the image `ghcr.io/rodrigomcoelho/airflow-rust:0.1.0-rc.1`.
5. Testers run the RC compose or set
   `AIRFLOW_IMAGE_NAME=ghcr.io/rodrigomcoelho/airflow-rust:0.1.0-rc.1` and verify the signature.
6. If anything fails: fix it on `main`, wait for release-please to update the release PR, and run
   the RC workflow again. It creates `v0.1.0-rc.2`; do not merge the release PR until an RC of the
   current tree has passed.

### `0.1.0`

1. Confirm `v0.1.0-rc.N` belongs to the current release PR tree and its quickstart passed.
2. Squash-merge the release PR. Do not push other commits to `main` between the RC and the merge.
3. release-please creates `v0.1.0` and the GitHub Release; **Promote the release** runs
   automatically. If it fails, the error says why; cut a new RC and repeat.
4. Verify the release assets, the tags `0.1.0`, `0.1`, `latest`, the signature on
   `ghcr.io/rodrigomcoelho/airflow-rust:0.1.0`, and the OCI label
   `io.github.rodrigomcoelho.airflow-rust.airflow-version=3.4.1`.
5. From then on, `main` is validated on every push but publishes nothing; the next release PR
   starts from `0.1.0`.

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
- **Permissions.** Workflows default to `contents: read`; `packages: write` is limited to the image
  and signing jobs, `id-token: write` only to the RC signing job, and `contents: write` only to the
  release PR, RC and promotion jobs.
- **Concurrency.** `release-please` has its own fixed group; release candidates and releases share
  `release-flow`, both with `cancel-in-progress: false`, so two RCs or two releases cannot race and a
  new RC cannot run in the middle of a promotion.
- **No visible commits.** release-please only opens a release PR when there is a commit in a visible
  changelog section (`feat`, `fix`, `perf`, `refactor`, `docs`, `ci`, `chore`). `build`, `test` and
  `style` are hidden. Dependabot writes `chore(deps)`, which release-please parses as `chore`; that
  section is named **Dependencies**.
- **Image labels.** RC images carry the target stable version in `org.opencontainers.image.version`
  (`0.1.0`) and the RC tag in `org.opencontainers.image.ref.name` (`0.1.0-rc.1`). That way the
  promoted stable image keeps the correct version label without a rebuild.
- **First release.** `.release-please-manifest.json` starts empty and `initial-version` is `0.1.0`,
  so the first release PR is `0.1.0` even though the workspace already carries that version.
- **Failed RC.** The git tag is only created after the image, signature and quickstart pass. If an
  earlier step fails, rerun the workflow with the same RC number (or leave it empty).

## Troubleshooting

- **Promotion fails with a tree mismatch.** The tested tree is not the released tree. If the release
  PR is still open, do not merge it: run the RC workflow again on the current PR head. If the PR was
  already merged, release-please already created `vX.Y.Z`; the stable image tags were not moved.
  Do not advertise that release. Cut the next patch from `main` and release it with its own RC, or
  delete the untested GitHub release and tag explicitly before retrying the same version.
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
2. Freeze `main`: merge nothing until the promotion has finished.
3. Update the release PR so that it contains the head of `main`.
4. Require the full parity run (`parity-harness.yml` with `all=true`) and CI to be green on that
   commit.
5. Cut a release candidate.
6. With the candidate image: upgrade from the previous release, roll back, and soak for at least
   4 hours.
7. Squash-merge the release PR and check the promotion.

A fix found on the way goes to `main`, and the checklist restarts at step 3.

## Patch releases

- A bug in security, data, tasks, or a service that does not start gets a patch release within
  24 hours. Other fixes are released weekly.
- Every patch goes through a release candidate with `main` frozen.
- The fix PR updates the documentation and both READMEs.

## Local validation

```bash
actionlint
cargo build --workspace --locked
cargo test --workspace --locked
gh auth token | xargs -I{} release-please release-pr --dry-run --token={} \
  --repo-url=rodrigomcoelho/airflow-rust --target-branch=main
```
