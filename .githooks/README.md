# Git hooks

Enable once per clone: `make hooks` (from the umbrella; it sets `core.hooksPath=.githooks` in all five repos).

## `pre-commit`
1. **Secret scan** (E0.13), on every branch: `secret-scan.mjs --scan` reads only the staged, added lines and the staged file names. It refuses the commit when it finds a private-key header, a GitHub, AWS, Slack, Stripe or Google key, or a key-named file (case-insensitive: `*.pem`, `*.key`, `*.p12`, `*.pfx`, `id_rsa*`, `id_dsa*`, `id_ecdsa*`, `id_ed25519*`, `*_id`, `*_id.pub`, `.env`, `.env.*` other than `.env.example`). Files git calls binary, or marks `-diff`, are scanned too.
2. **Branch rule**: WP code is not committed directly on `main` (AGENTS.md "WP checklist", ADR-013).

### The scan
- The output names the file, the line and the rule. **The matched text is never printed.**
- A known-fake test fixture can carry the comment `secret-scan: allow` on that line. There is **no override variable** on purpose, so an agent cannot switch the check off.
- Deleted lines and untouched files are not scanned, so a clean-up commit is never blocked by an old secret.
- Known limits: a secret split across lines, base64-wrapped or inside an archive is not found; `.env.sample`, `.env.template` and extensionless names ending in `_id` (for example `user_id`) are blocked on purpose (rename them, or use `.env.example`); a file name is printed as is.
- If Node is missing or the scan itself fails, the commit is refused (fail closed). Check tools with `make check-tools`.
- It is a safety net: `git commit --no-verify` and a clone without `make hooks` bypass it. CI runs gitleaks after a push.
- If it blocks you, remove the secret, and rotate it if it was ever pushed.

### Tests
`node --test .githooks/secret-scan.test.mjs`. The secret-looking samples in the tests are built at runtime, so the test file itself never trips the scan. The same three files (`secret-scan.mjs`, `secret-scan.test.mjs`, `README.md`) live in all five repos and must stay byte-identical: `sha256sum` them when you change one.
