#!/usr/bin/env python3
# Copyright (c) 2026, Salesforce, Inc.
# SPDX-License-Identifier: Apache-2
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Redaction scanner for the release artifact tree (stdlib only).

Usage: redaction_scan.py [--allowlist FILE] [--deny-pattern REGEX ...] [--json] PATH [PATH ...]

Exit codes: 0 clean, 1 findings, 2 usage/IO error.

Findings print as `file:line: [rule] masked-match`. The matched text is always
masked (first 2 chars + stars + length), never echoed in full.

Site-specific terms (internal hostnames, project codenames, ...) are not built in: pass each as
`--deny-pattern REGEX` (case-insensitive, repeatable); matches are reported under the rule
`deny_pattern`.

Allowlist file (reviewed false positives), one entry per line, `#` comments:
    <glob-on-relative-path>                 # all rules in matching files
    <glob-on-relative-path>:<line>          # one line
    <glob-on-relative-path>:<line>:<rule>   # one line, one rule
    <glob-on-relative-path>::<rule>         # one rule anywhere in the files
Paths are relative to the scanned root (the directory argument), fnmatch style.
Each allowlist entry that suppresses nothing is reported as stale on stderr.
"""
import argparse
import fnmatch
import json
import os
import re
import sys

SAFE_EMAIL_DOMAINS = {"example.com", "example.org", "example.net", "localhost", "invalid", "test"}

RULES = [
    ("aws_presign", re.compile(
        r"X-Amz-(?:Signature|Credential|Security-Token|Algorithm|Date|Expires|SignedHeaders)\b(?:=[^\s&\"']*)?",
        re.I)),
    ("signature_param", re.compile(r"\bSignature=[A-Za-z0-9%/+_-]{8,}")),
    ("jwt_like", re.compile(r"\beyJ[A-Za-z0-9_-]{16,}(?:\.[A-Za-z0-9_-]{6,}){0,2}")),
    ("org_tenant_id", re.compile(r"\b00D[A-Za-z0-9]{12}(?:[A-Za-z0-9]{3})?\b")),
    ("internal_host", re.compile(
        r"\b(?:[A-Za-z0-9-]+\.)+(?:internal|corp|intranet|lan|local)\b|"
        r"\b(?:10\.\d{1,3}|192\.168|172\.(?:1[6-9]|2\d|3[01]))\.\d{1,3}\.\d{1,3}\b", re.I)),
    ("email", re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}\b")),
    ("bearer_token", re.compile(r"\bBearer\s+[A-Za-z0-9._~+/=-]{16,}")),
    ("aws_access_key", re.compile(r"\b(?:AKIA|ASIA)[A-Z0-9]{16}\b")),
    ("known_token_prefix", re.compile(
        r"\b(?:ghp_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,}|xox[abprs]-[A-Za-z0-9-]{10,}|"
        r"sk-ant-[A-Za-z0-9_-]{10,})")),
    ("private_key", re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----")),
    ("credential_assignment", re.compile(
        r"(?i)\b(?:aws_secret_access_key|client_secret|refresh_token|access_token|session_token|api[_-]?key)\b"
        r"[\"']?\s*[:=]\s*[\"']?[A-Za-z0-9._~+/=-]{16,}")),
]
SKIP_DIRS = {".git", "__pycache__", "node_modules", ".venv"}


def mask(s):
    """Return a masked form of a matched string so findings never echo the full value."""
    s = s.strip()
    if len(s) <= 4:
        return "*" * len(s) + "(%d)" % len(s)
    return s[:2] + "*" * min(len(s) - 2, 12) + "(%d chars)" % len(s)


def load_allowlist(path):
    """Parse an allowlist file into a list of (glob, line, rule) entries."""
    entries = []
    if not path:
        return entries
    with open(path, encoding="utf-8") as f:
        for raw in f:
            line = raw.split("#", 1)[0].strip()
            if not line:
                continue
            parts = line.split(":")
            glob = parts[0]
            lno = parts[1] if len(parts) > 1 and parts[1] else None
            rule = parts[2] if len(parts) > 2 and parts[2] else None
            entries.append({"glob": glob, "line": int(lno) if lno else None, "rule": rule, "hits": 0, "raw": line})
    return entries


def allowed(entries, rel, lno, rule):
    """Return the allowlist entry index that suppresses this finding, or None."""
    ok = False
    for e in entries:
        if not fnmatch.fnmatch(rel, e["glob"]):
            continue
        if e["line"] is not None and e["line"] != lno:
            continue
        if e["rule"] is not None and e["rule"] != rule:
            continue
        e["hits"] += 1
        ok = True
    return ok


def scan_line(text, extra_rules=()):
    """Yield (rule, matched_text) for each built-in or extra rule that matches a line of text."""
    for rule, rx in list(RULES) + list(extra_rules):
        for m in rx.finditer(text):
            val = m.group(0)
            if rule == "email":
                dom = val.rsplit("@", 1)[1].lower()
                if dom in SAFE_EMAIL_DOMAINS or dom.endswith(".example.com"):
                    continue
            yield rule, val


def iter_files(paths):
    """Yield (root, relative_path) for every file under the given paths, skipping caches."""
    for p in paths:
        if os.path.isfile(p):
            yield os.path.dirname(os.path.abspath(p)), os.path.abspath(p)
            continue
        root = os.path.abspath(p)
        for d, dirs, files in os.walk(root):
            dirs[:] = sorted(x for x in dirs if x not in SKIP_DIRS)
            for fn in sorted(files):
                yield root, os.path.join(d, fn)


def scan(paths, allowlist=None, extra_rules=()):
    """Scan paths and return the list of findings (file, line, rule, masked match)."""
    findings = []
    entries = allowlist or []
    for root, fp in iter_files(paths):
        rel = os.path.relpath(fp, root)
        try:
            with open(fp, "rb") as f:
                data = f.read()
        except OSError as e:
            print("cannot read %s: %s" % (fp, e), file=sys.stderr)
            continue
        if b"\0" in data:
            continue  # binary
        text = data.decode("utf-8", errors="replace")
        for lno, line in enumerate(text.splitlines(), 1):
            for rule, val in scan_line(line, extra_rules):
                if allowed(entries, rel, lno, rule):
                    continue
                findings.append({"file": rel, "line": lno, "rule": rule, "match": mask(val)})
    return findings


def main(argv=None):
    """Command-line entry point. Exit 0 if clean, 1 on findings, 2 on usage/IO errors."""
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("paths", nargs="+")
    ap.add_argument("--allowlist")
    ap.add_argument("--deny-pattern", action="append", default=[], metavar="REGEX")
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args(argv)
    for p in a.paths:
        if not os.path.exists(p):
            print("no such path: %s" % p, file=sys.stderr)
            return 2
    try:
        entries = load_allowlist(a.allowlist)
    except (OSError, ValueError) as e:
        print("bad allowlist: %s" % e, file=sys.stderr)
        return 2
    try:
        extra = [("deny_pattern", re.compile(x, re.I)) for x in a.deny_pattern]
    except re.error as e:
        print("bad --deny-pattern: %s" % e, file=sys.stderr)
        return 2
    findings = scan(a.paths, entries, extra)
    for e in entries:
        if e["hits"] == 0:
            print("stale allowlist entry (suppresses nothing): %s" % e["raw"], file=sys.stderr)
    if a.json:
        print(json.dumps(findings, indent=2))
    else:
        for f in findings:
            print("%s:%d: [%s] %s" % (f["file"], f["line"], f["rule"], f["match"]))
        print("%d finding(s)" % len(findings), file=sys.stderr)
    return 1 if findings else 0


if __name__ == "__main__":
    sys.exit(main())
