# Candidate verification and publishing

Release operations for [mountainash-data](README.md). Requires Python 3.12 or later.

Versions are the PEP 440 string in `src/mountainash_data/__version__.py` (for example
`0.1.0`), set in the `release/*` PR. CalVer and workflow-applied prerelease suffixes
are retired.

## Dependency setup

CI uses the MountainAsh sibling-checkout convention. The dependency manifest is
`.github/config/mountainash_release_dependencies.yml`. The checkout action selects a
matching source branch, falling back to the PR base branch, the manual
`fallback_branch` input, or `main` on tag pushes, and installs dependencies from
`temp/`.

Configure `CI_APP_ID` and `CI_APP_PRIVATE_KEY` for a GitHub App with read access to
the sibling repositories. Fork PRs do not receive these secrets.

## What the workflow does

`build-and-release-package.yml` separates two checks. The **development rehearsal**
(`build-and-verify`) builds one wheel and sdist, builds sibling wheels from the
checked-out sources, and verifies the candidate and sdist-derived wheel in fresh
external Python 3.12 environments, retaining install reports, `pip check`, module
origins, sibling revisions/hashes and SBOMs as evidence.

The **public-only readiness gate** (`verify-public`) downloads those exact artifact
IDs, rechecks names and hashes, and installs the wheel and an sdist-derived wheel
with public PyPI only. It runs on a manual dispatch with `verify_public=true` and on
every release tag push.

| Trigger | PyPI |
| --- | --- |
| Open or updated PR | No; build and verify only |
| Merged PR | No |
| Manual, default inputs | No; development rehearsal only |
| Manual, `verify_public=true` | No; public-only readiness rehearsal |
| Push of tag `v<__version__>` on a commit on `main` | Yes, after tag validation, public-only verification and `pypi` environment approval |

Merging a PR performs no release action: no tag, no GitHub release, no wheels
repository PR. Manual runs and pull requests never upload.

To rehearse public-only readiness without publishing anything:

```sh
gh workflow run build-and-release-package.yml --repo mountainash-io/mountainash-data \
  --ref develop -f verify_public=true -f fallback_branch=develop
```

## Publishing

After the promotion PR merges to `main`, tag the `main` commit with `v` plus exactly
`__version__`, push the tag, then approve the `pypi` deployment:

```sh
../mountainash-central/05.devops/releases/shared/release.sh mountainash-data   # checks, tags v<__version__> on main, follows the run, confirms PyPI
```

The tag push runs the workflow. `build-and-verify` first validates, before building,
that the tag equals `v` + `__version__`, that the tagged commit is an ancestor of
`origin/main`, and that the version is canonical PEP 440 (`str(Version(v)) == v`);
any failure stops the run. The publish job then requires the protected-environment
preflight and a successful public-only gate, and uploads exactly the verified
artifacts without rebuilding. Post-publication installation uses only
`distribution==version` from public PyPI.

Configure a `pypi` GitHub environment requiring human reviewers and a deployment
policy of exactly one tag rule `v*` (no branch rules; the preflight job checks this),
plus PyPI Trusted Publishing for this repository, workflow filename
`build-and-release-package.yml`, and environment `pypi`. Release tags are never moved
or reused.

## Troubleshooting

- **Tag validation fails:** the tag, `__version__`, or main ancestry is wrong. Do not
  move the tag; fix the cause on `main` and cut a new version if the tag was already
  pushed.
- **Preflight fails:** the `pypi` environment is missing reviewers or its deployment
  policies are not exactly the single `v*` tag rule.
- **Public verification fails:** a required MountainAsh dependency may be absent from
  public PyPI; this is a correct failure, not a claim that a public install succeeded.
