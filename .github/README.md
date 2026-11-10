# CI

GitHub Actions for pp-market-data (E0.6-md). The first of four domain repos; the others copy this pattern.

| Workflow | Runs when | Same check locally |
|---|---|---|
| `ci.yml` | every pull request and every push to `main` | `make lint test` in the repo root (it fans out to every component) |
| `ci-contracts-pin.yml` | the same | `contracts.version` must be one line `contracts/vX.Y.Z` ending in one LF. From the pp-platform checkout: `make -C contracts check-pins`. CI also checks out pp-platform at that exact tag |
| `ci-secrets.yml` | the same | [gitleaks](https://github.com/gitleaks/gitleaks) `v8.30.1` (MIT) on the commits in that pull request or push |

**The pin job needs the secret `CONTRACTS_READ_TOKEN`:** a fine-grained, read-only token for the pp-platform repo, stored as an Actions secret in this repo. It expires (2027-02-08); when it does, the pin job fails with a checkout error until the token is renewed. If the secret is missing, the job fails with "CONTRACTS_READ_TOKEN is not set".

Third-party actions are pinned to a commit SHA, with the release tag in a comment. Every workflow sets `permissions: contents: read`. The gitleaks GitHub Action is not used (its license is a commercial end-user agreement); the job downloads the CLI and checks its sha256.

**Adding a component's toolchain.** Components are stubs today, so `ci.yml` has no toolchain setup. When a component's first real WP lands, it adds the setup step to `ci.yml`, reading the version from the component's own pin file (`go.mod`, `global.json`, `.python-version`, `.nvmrc`), and splits the job out with `paths:` filters if it becomes slow.
