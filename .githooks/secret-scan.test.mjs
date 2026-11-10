// Tests for secret-scan.mjs (E0.13). Run: node --test .githooks/secret-scan.test.mjs
// Every secret-looking sample is BUILT AT RUNTIME, so this file never contains a string the scanner flags
// and no real secret exists anywhere.
import { test } from "node:test";
import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { scanDiff, scanNames, formatFindings } from "./secret-scan.mjs";

const SCRIPT = fileURLToPath(new URL("./secret-scan.mjs", import.meta.url));

// ---- samples (built at runtime) --------------------------------------------
const SAMPLES = {
  "private-key": () => "-----BEGIN " + "RSA PRIVATE KEY-----",
  "private-key-openssh": () => "-----BEGIN " + "OPENSSH PRIVATE KEY-----",
  "private-key-bare": () => "-----BEGIN " + "PRIVATE KEY-----",
  "github-token": () => "gh" + "p_" + "a".repeat(36),
  "github-token-pat": () => "github" + "_pat_" + "A1".repeat(15),
  "aws-access-key": () => "AK" + "IA" + "ABCDEFGHIJKLMNOP",
  "slack-token": () => "xo" + "xb-" + "1234567890-abcdefghij",
  "stripe-live-key": () => "sk" + "_live_" + "a".repeat(24),
  "google-api-key": () => "AI" + "za" + "a".repeat(35),
};
const RULE_OF = (name) => name.replace(/-(openssh|bare|pat)$/, "");

function diff(file, start, lines, { deleted = [] } = {}) {
  const body = [...deleted.map((l) => "-" + l), ...lines.map((l) => "+" + l)].join("\n");
  const del = deleted.length;
  return [
    `diff --git a/${file} b/${file}`,
    "index 1111111..2222222 100644",
    `--- a/${file}`,
    `+++ b/${file}`,
    `@@ -${start},${del} +${start},${lines.length} @@`,
    body,
    "",
  ].join("\n");
}

// ---- every rule is detected, with file and line -----------------------------
for (const [name, make] of Object.entries(SAMPLES)) {
  test(`detects ${name}`, () => {
    const findings = scanDiff(diff("src/config.txt", 10, ["ok line", `value = ${make()}`]));
    assert.deepEqual(findings, [{ file: "src/config.txt", line: 11, rule: RULE_OF(name) }]);
  });
}

// ---- line numbers ------------------------------------------------------------
test("line numbers follow the hunk header across consecutive added lines", () => {
  const findings = scanDiff(diff("a.txt", 3, ["x", "y", SAMPLES["github-token"](), "z", SAMPLES["aws-access-key"]()]));
  assert.deepEqual(findings.map((f) => f.line), [5, 7]);
});

test("a hunk header without a count means one line", () => {
  const d = ["diff --git a/f b/f", "--- a/f", "+++ b/f", "@@ -4 +9 @@", "+" + SAMPLES["slack-token"](), ""].join("\n");
  assert.deepEqual(scanDiff(d), [{ file: "f", line: 9, rule: "slack-token" }]);
});

test("several hunks and several files are all scanned", () => {
  const d =
    diff("one.txt", 1, [SAMPLES["private-key"]()]) +
    ["@@ -20,0 +30,1 @@", "+" + SAMPLES["stripe-live-key"](), ""].join("\n") +
    diff("two/three.txt", 7, [SAMPLES["google-api-key"]()]);
  assert.deepEqual(scanDiff(d).map((f) => [f.file, f.line, f.rule]), [
    ["one.txt", 1, "private-key"],
    ["one.txt", 30, "stripe-live-key"],
    ["two/three.txt", 7, "google-api-key"],
  ]);
});

test("a path with a space is read correctly (git adds a trailing tab)", () => {
  const d = ["diff --git a/dir x/f b/dir x/f", "--- a/dir x/f\t", "+++ b/dir x/f\t", "@@ -0,0 +1 @@", "+" + SAMPLES["aws-access-key"](), ""].join("\n");
  assert.deepEqual(scanDiff(d), [{ file: "dir x/f", line: 1, rule: "aws-access-key" }]);
});

// ---- what is NOT flagged -----------------------------------------------------
test("a clean diff has no findings", () => {
  assert.deepEqual(scanDiff(diff("README.md", 1, ["# title", "some text, a token is mentioned here", "ghp_ is a prefix"])), []);
});

test("a secret on a DELETED line is ignored (clean-up commits are never blocked)", () => {
  assert.deepEqual(scanDiff(diff("old.txt", 1, ["fine"], { deleted: ["key = " + SAMPLES["github-token"]()] })), []);
});

test("a deleted file (+++ /dev/null) is ignored", () => {
  const d = ["diff --git a/gone b/gone", "deleted file mode 100644", "--- a/gone", "+++ /dev/null", "@@ -1 +0,0 @@", "-" + SAMPLES["github-token"](), ""].join("\n");
  assert.deepEqual(scanDiff(d), []);
});

test("the allow marker skips that line only", () => {
  const marked = SAMPLES["github-token"]() + "  # secret-scan: allow";
  const findings = scanDiff(diff("fixture.txt", 1, [marked, SAMPLES["aws-access-key"]()]));
  assert.deepEqual(findings, [{ file: "fixture.txt", line: 2, rule: "aws-access-key" }]);
});

test("a no-newline marker line is ignored and does not shift line numbers", () => {
  const d = ["diff --git a/f b/f", "--- a/f", "+++ b/f", "@@ -0,0 +1,2 @@", "+first", "\\ No newline at end of file", "+" + SAMPLES["slack-token"](), ""].join("\n");
  assert.deepEqual(scanDiff(d), [{ file: "f", line: 2, rule: "slack-token" }]);
});

test("near misses are not flagged", () => {
  const near = ["ghp_" + "a".repeat(35), "AKIA" + "A".repeat(15), "xoxb-123", "sk_live_" + "a".repeat(23), "AIza" + "a".repeat(34), "-----BEGIN PUBLIC KEY-----"];
  assert.deepEqual(scanDiff(diff("near.txt", 1, near)), []);
});

// ---- file names --------------------------------------------------------------
test("key-like and env file names are flagged", () => {
  const names = ["server.pem", "keys/tls.key", "store.p12", "store.pfx", "id_rsa", "home/id_rsa.pub", "id_ed25519", "pp-trade_id", "pp-trade_id.pub", ".env", ".env.local", "svc/.env.production"];
  assert.deepEqual(scanNames(names).map((f) => f.file), names);
  assert.ok(scanNames(names).every((f) => f.rule === "key-file-name"));
});

test("ordinary names, .env.example and look-alikes are not flagged", () => {
  const ok = [".env.example", "svc/.env.example", "README.md", "monkey.ts", "keyboard.md", "my.key.md", "environment.ts", "provider.pemx", "valid.json", "user_id.json"];
  assert.deepEqual(scanNames(ok), []);
});

// ---- output never contains the secret ----------------------------------------
test("the formatted output names file, line and rule, and never the secret", () => {
  const secret = SAMPLES["github-token"]();
  const out = formatFindings(scanDiff(diff("src/a.txt", 4, [`token=${secret}`])));
  assert.match(out, /src\/a\.txt:4/);
  assert.match(out, /github-token/);
  assert.ok(!out.includes(secret), "the secret must not be printed");
  assert.ok(!out.includes(secret.slice(0, 12)), "not even a prefix");
});

// ---- performance: no catastrophic backtracking -------------------------------
test("a very long line is scanned quickly", () => {
  const long = "gh" + "p_" + "a".repeat(300000) + " " + "AK" + "I" + "x".repeat(200000);
  const t0 = performance.now();
  scanDiff(diff("long.txt", 1, [long, "A".repeat(500000), "-----BEGIN " + "x".repeat(100000)]));
  assert.ok(performance.now() - t0 < 1500, `took ${Math.round(performance.now() - t0)} ms`);
});

// ---- the real command in a throwaway repo ------------------------------------
function repo() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "e013-"));
  const git = (...a) => execFileSync("git", ["-c", "user.name=t", "-c", "user.email=t@example.com", ...a], { cwd: dir, encoding: "utf8" });
  git("init", "-q", "-b", "main");
  fs.writeFileSync(path.join(dir, "base.txt"), "base\n");
  git("add", "base.txt");
  git("commit", "-q", "-m", "base");
  return { dir, git };
}
const run = (dir) => spawnSync("node", [SCRIPT, "--scan"], { cwd: dir, encoding: "utf8" });

test("command: a staged fake token is refused, and the output is redacted", () => {
  const { dir, git } = repo();
  const secret = SAMPLES["github-token"]();
  fs.writeFileSync(path.join(dir, "cfg.txt"), `a\nb\ntoken=${secret}\n`);
  git("add", "cfg.txt");
  const r = run(dir);
  assert.equal(r.status, 1);
  assert.match(r.stderr, /cfg\.txt:3 github-token/);
  assert.ok(!r.stderr.includes(secret) && !r.stdout.includes(secret));
});

test("command: a staged key-named file is refused, .env.example is allowed", () => {
  const { dir, git } = repo();
  fs.writeFileSync(path.join(dir, "fake.pem"), "not really a key\n");
  git("add", "fake.pem");
  const bad = run(dir);
  assert.equal(bad.status, 1);
  assert.match(bad.stderr, /fake\.pem key-file-name/);
  git("rm", "-q", "--cached", "fake.pem");
  fs.writeFileSync(path.join(dir, ".env.example"), "NAME=\n");
  git("add", ".env.example");
  assert.equal(run(dir).status, 0);
});

test("command: a clean staged change and an empty stage pass", () => {
  const { dir, git } = repo();
  assert.equal(run(dir).status, 0);
  fs.writeFileSync(path.join(dir, "base.txt"), "base\nmore\n");
  git("add", "base.txt");
  assert.equal(run(dir).status, 0);
});

test("command: a marked line passes; an unstaged secret in the working tree is not read", () => {
  const { dir, git } = repo();
  fs.writeFileSync(path.join(dir, "fx.txt"), SAMPLES["aws-access-key"]() + " # secret-scan: allow\n");
  git("add", "fx.txt");
  fs.writeFileSync(path.join(dir, "unstaged.txt"), SAMPLES["github-token"]() + "\n");
  assert.equal(run(dir).status, 0);
});

test("command: outside a git repository it fails closed (exit 2), not silently", () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "e013-nogit-"));
  const r = run(dir);
  assert.equal(r.status, 2);
  assert.match(r.stderr, /secret-scan/);
});

// ---- regressions from the fresh-context review (E0.13) -------------------------
test("a token directly after an underscore or after an escape is still found (no leading word boundary)", () => {
  const t = SAMPLES["github-token"]();
  const d = diff("env.txt", 1, [`MY_${t}`, `"line one\\n${t}"`, "x" + SAMPLES["aws-access-key"](), "id" + SAMPLES["google-api-key"]()]);
  assert.deepEqual(scanDiff(d).map((f) => [f.line, f.rule]), [[1, "github-token"], [2, "github-token"], [3, "aws-access-key"], [4, "google-api-key"]]);
});

test("a longer token body is still found (formats may grow)", () => {
  assert.equal(scanDiff(diff("t.txt", 1, ["gh" + "p_" + "a".repeat(40)])).length, 1);
  assert.equal(scanDiff(diff("t.txt", 1, ["AI" + "za" + "a".repeat(39)])).length, 1);
});

test("key file names are matched case-insensitively, and id_ecdsa / id_dsa are covered", () => {
  const names = [".ENV", ".Env.Local", "ID_RSA", "Server.PEM", "id_ecdsa", "id_dsa", "ID_ED25519.pub"];
  assert.deepEqual(scanNames(names).map((f) => f.file), names);
  assert.deepEqual(scanNames([".ENV.EXAMPLE", ".Env.Example"]), []);
});

test("command: a secret in a file git calls binary (NUL byte) is still refused", () => {
  const { dir, git } = repo();
  fs.writeFileSync(path.join(dir, "b.txt"), Buffer.concat([Buffer.from("x\0\n"), Buffer.from(`x=${SAMPLES["github-token"]()}\n`)]));
  git("add", "b.txt");
  const r = run(dir);
  assert.equal(r.status, 1);
  assert.match(r.stderr, /b\.txt:\d+ github-token/);
});

test("command: a secret in a file marked -diff in .gitattributes is still refused", () => {
  const { dir, git } = repo();
  fs.writeFileSync(path.join(dir, ".gitattributes"), "*.cfg -diff\n");
  fs.writeFileSync(path.join(dir, "c.cfg"), `x=${SAMPLES["github-token"]()}\n`);
  git("add", ".gitattributes", "c.cfg");
  const r = run(dir);
  assert.equal(r.status, 1);
  assert.match(r.stderr, /c\.cfg:1 github-token/);
});

test("command: a type change (symlink replaced by a regular file) is scanned", () => {
  const { dir, git } = repo();
  const blob = execFileSync("git", ["hash-object", "-w", "--stdin"], { cwd: dir, input: "target", encoding: "utf8" }).trim();
  git("update-index", "--add", "--cacheinfo", `120000,${blob},f`);
  git("commit", "-q", "-m", "a symlink named f");
  fs.writeFileSync(path.join(dir, "f.tmp"), `x=${SAMPLES["github-token"]()}\n`);
  const blob2 = execFileSync("git", ["hash-object", "-w", "f.tmp"], { cwd: dir, encoding: "utf8" }).trim();
  git("update-index", "--cacheinfo", `100644,${blob2},f`);
  assert.match(git("diff", "--cached", "--name-status"), /^T\s+f/m);
  const r = run(dir);
  assert.equal(r.status, 1);
  assert.match(r.stderr, /f:1 github-token/);
});

test("command: running through a symlink or a copy at another path still scans (no path comparison)", () => {
  const { dir, git } = repo();
  fs.writeFileSync(path.join(dir, "cfg.txt"), `x=${SAMPLES["github-token"]()}\n`);
  git("add", "cfg.txt");
  const copy = path.join(dir, "elsewhere-secret-scan.mjs");
  fs.copyFileSync(SCRIPT, copy);
  const r = spawnSync("node", [copy, "--scan"], { cwd: dir, encoding: "utf8" });
  assert.equal(r.status, 1);
});

test("command: without --scan it is a usage error, never a silent success", () => {
  const { dir } = repo();
  const r = spawnSync("node", [SCRIPT], { cwd: dir, encoding: "utf8" });
  assert.equal(r.status, 2);
  assert.match(r.stderr, /usage/);
});
