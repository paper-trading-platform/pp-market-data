// Pre-commit secret scan (E0.13). Reads ONLY the staged, added lines and the staged file names.
//   node .githooks/secret-scan.mjs --scan     exit 0: clean, 1: a finding, 2: the scan itself failed (fail closed)
// A line containing the marker `secret-scan: allow` is skipped (for known-fake test fixtures).
// The matched text is never printed. This is a safety net: CI runs gitleaks after a push.
import { spawnSync } from "node:child_process";
import path from "node:path";

const MARKER = "secret-scan: allow";

// Every pattern is linear: fixed or single-character-class quantifiers, no nested repetition.
const CONTENT_RULES = [
  ["private-key", /-----BEGIN (?:[A-Z]+ ){0,5}PRIVATE KEY/],
  // No leading word boundary: a token after "_" or after an escape such as "\n" must still match.
  ["github-token", /gh[pousr]_[A-Za-z0-9]{36,}|github_pat_[A-Za-z0-9_]{22,}/],
  ["aws-access-key", /(?:AKIA|ASIA)[0-9A-Z]{16}(?![0-9A-Z])/],
  ["slack-token", /xox[baprs]-[A-Za-z0-9-]{10,}/],
  ["stripe-live-key", /sk_live_[0-9a-zA-Z]{24,}/],
  ["google-api-key", /AIza[0-9A-Za-z_-]{35,}/],
];

// Mirrors .gitignore: key and credential file names, and .env files except .env.example.
// Case-insensitive, because Windows and macOS file systems are.
function isKeyFileName(file) {
  const base = file.split("/").pop().toLowerCase();
  if (base === ".env.example") return false;
  return (
    /^\.env(\..+)?$/.test(base) ||
    /\.(pem|key|p12|pfx)$/.test(base) ||
    /^id_(rsa|dsa|ecdsa|ed25519)/.test(base) ||
    /_id(\.pub)?$/.test(base)
  );
}

export function scanNames(names) {
  return names.filter(isKeyFileName).map((file) => ({ file, rule: "key-file-name" }));
}

function headerPath(raw) {
  let p = raw.replace(/\t.*$/, "").trim(); // git adds a tab after names that contain spaces
  if (p === "/dev/null") return null;
  if (p.startsWith('"') && p.endsWith('"')) p = p.slice(1, -1);
  return p.replace(/^b\//, "");
}

// diffText: `git diff --cached --unified=0` output. Returns [{ file, line, rule }] for added lines only.
export function scanDiff(diffText) {
  const findings = [];
  let file = null;
  let inHunk = false;
  let newLine = 0;
  for (const text of diffText.split("\n")) {
    if (text.startsWith("diff --git ")) {
      inHunk = false;
      file = null;
      continue;
    }
    if (!inHunk) {
      if (text.startsWith("+++ ")) file = headerPath(text.slice(4));
      else if (text.startsWith("@@")) {
        const m = /^@@ -\d+(?:,\d+)? \+(\d+)(?:,\d+)? @@/.exec(text);
        if (m) {
          newLine = Number(m[1]);
          inHunk = true;
        }
      }
      continue;
    }
    if (text.startsWith("@@")) {
      const m = /^@@ -\d+(?:,\d+)? \+(\d+)(?:,\d+)? @@/.exec(text);
      if (m) newLine = Number(m[1]);
      continue;
    }
    if (text.startsWith("\\")) continue; // "\ No newline at end of file"
    if (text.startsWith("-")) continue; // deleted lines are never scanned
    if (text.startsWith("+")) {
      const content = text.slice(1);
      if (file && !content.includes(MARKER)) {
        for (const [rule, re] of CONTENT_RULES) {
          if (re.test(content)) findings.push({ file, line: newLine, rule });
        }
      }
      newLine++;
    } else if (text.startsWith(" ")) {
      newLine++; // context line
    }
  }
  return findings;
}

export function formatFindings(findings) {
  const lines = findings.map((f) => (f.line ? `secret-scan: ${f.file}:${f.line} ${f.rule}` : `secret-scan: ${f.file} ${f.rule}`));
  lines.push(
    "secret-scan: commit refused. The matched text is not printed. Remove the secret and rotate it if it was ever pushed.",
    `secret-scan: a known-fake test fixture can carry the comment "${MARKER}" on that line. There is no override variable.`,
  );
  return lines.join("\n");
}

function git(args) {
  const r = spawnSync("git", args, { encoding: "utf8", maxBuffer: 512 * 1024 * 1024 });
  if (r.error) throw new Error(`cannot run git: ${r.error.message}`);
  if (r.status !== 0) throw new Error(`git ${args[0]} failed: ${(r.stderr || "").trim() || "exit " + r.status}`);
  return r.stdout;
}

function main() {
  try {
    // --diff-filter=d: everything except deletions (so type changes T are scanned too).
    // --text: scan files git would call binary (a NUL byte, or a -diff attribute); --no-textconv: see the real bytes.
    const names = git(["diff", "--cached", "--name-only", "--diff-filter=d", "-z"]).split("\0").filter(Boolean);
    const diffText = git(["diff", "--cached", "--text", "--no-textconv", "--no-ext-diff", "--no-color", "--no-renames", "--unified=0", "--diff-filter=d"]);
    const findings = [...scanNames(names), ...scanDiff(diffText)];
    if (findings.length > 0) {
      console.error(formatFindings(findings));
      process.exitCode = 1; // exitCode (not exit) so stderr is flushed on a Windows pipe
    }
  } catch (err) {
    console.error(`secret-scan: the scan failed, so the commit is refused (fail closed): ${err.message}`);
    process.exitCode = 2;
  }
}

// The hook always passes --scan, so a symlinked or junctioned path can never make the scan silently not run.
// Running the file by hand without --scan is a usage error, not a silent success. Importing it (tests) does nothing.
if (process.argv.includes("--scan")) {
  main();
} else if (process.argv[1] && path.basename(process.argv[1]) === "secret-scan.mjs") {
  console.error("secret-scan: usage: node secret-scan.mjs --scan   (reads the staged changes; exit 0 clean, 1 finding, 2 failure)");
  process.exitCode = 2;
}
