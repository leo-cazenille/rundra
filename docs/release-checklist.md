# Release checklist

This reusable checklist turns a validated stable `X.Y.Z` source tree into a
release. Checking it does not itself authorize publishing, pushing, tagging, or
changing external services. Manual workflow dispatch publishes to TestPyPI; a
published GitHub release from exact tag `vX.Y.Z` publishes to PyPI.

## Scope and contracts

- [ ] Confirm the release contains only the documented local, SSH/Slurm,
  SSH/OpenPBS, SSH/HTCondor, and optional MCP paths and exclusions.
- [ ] Review [`CHANGELOG.md`](../CHANGELOG.md), confirm the candidate version,
  date, and contents, and leave a new empty Unreleased section.
- [ ] Review the [CLI reference](cli-reference.md),
  [stability policy](stability.md), and every checked
  [version-1 contract](schemas/README.md).
- [ ] Confirm any public behavior change updates its fixture, contract test,
  specification, and changelog together.
- [ ] Confirm the documented result readers remain the only supported Python
  API.

## Clean validation

Run from a clean checkout using Python 3.12:

```bash
uv sync --locked
tools/check.sh
uv build --out-dir dist
tools/check_distribution.sh dist/*.whl dist/*.tar.gz
```

- [ ] Default tests pass with every real-cluster test explicitly skipped.
- [ ] Lint, format, strict typing, and diff hygiene pass.
- [ ] Build produces both an sdist and wheel; inspect their expected project
  metadata, source contents, installed package, and `rundr` entry point.
- [ ] Install the wheel into a clean Python 3.12 environment; run `rundr
  --help`, one JSON `validate`, and one JSON `plan`.
- [ ] Run the minimal example twice with the same explicit seed and compare raw
  `result.json` files byte-for-byte.
- [ ] Parse every checked JSON fixture and verify every local Markdown link.
- [ ] Confirm the full `docker-slurm-system` GitHub Actions job passed on the
  exact release candidate commit. It includes the failure matrix, compact SSH
  retry and export, and cached-versus-full journal reconciliation under Apptainer.

## Security and live evidence

- [ ] Inspect the final diff for credentials, private hosts/keys, command
  values, generated RunRecords, and temporary results.
- [ ] Confirm default tests cannot contact SSH, Slurm, rsync peers, or a remote
  Apptainer runtime.
- [ ] Review the dated [M6.6 Shoal evidence](shoal.md) or, when site state or
  execution code changed, rerun all authorized resource-gated tests exactly as
  documented there.
- [ ] Confirm CPU, GPU, failure, array, disconnected lifecycle, active
  cancellation, repeated fetch/cancel, and retrieval-state evidence remains
  accurate.
- [ ] Confirm no account, partition, QOS, host-verification, or authentication
  policy was bypassed.

## Version and publication

- [ ] Confirm `pyproject.toml`, `uv.lock`, `rundr --version`, and artifact
  metadata all report the same stable candidate version.
- [ ] Rebuild from the exact intended commit and repeat the clean wheel smoke
  test against the final artifacts.
- [ ] Confirm the GitHub repository and PyPI project names are `rundra`, while
  the console command remains `rundr`.
- [ ] Commit the release metadata and changelog, obtain project-owner approval,
  then create/push the matching signed or annotated `vX.Y.Z` tag according to
  repository policy.
- [ ] Publish the exact validated sdist and wheel to PyPI only with explicit
  authorization; verify their hashes and installed `rundr` behavior.

## After release

- [ ] Verify the GitHub release, PyPI metadata, installation instructions, and
  changelog point to the same tag/version.
- [ ] Restore a development version for subsequent work if development
  continues.
- [ ] Record any platform-specific release failure before changing a frozen
  v0.1 contract.
