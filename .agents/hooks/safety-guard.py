#!/usr/bin/env python3
"""Antigravity PreToolUse safety guard mirroring OutrunBackend .claude/settings.json.

OutrunBackend has no .harness/policy.json, so the global Rust
destructive-git-guard is a no-op here. This guard mirrors all git, docker,
database, and secret-env deny rules in OutrunBackend/.claude/settings.json.
"""

import json
import os
import re
import shlex
import sys

REPO_LABEL = "OutrunBackend"
BLOCKED_GIT_SUBCOMMANDS = frozenset({"push", "restore", "checkout", "clean", "stash"})
GIT_VALUE_FLAGS = frozenset({"-C", "-c", "--git-dir", "--work-tree", "--namespace", "--exec-path"})
COMPOSE_VALUE_FLAGS = frozenset(
    {"-f", "--file", "-p", "--project-name", "--profile", "--env-file", "--project-directory"}
)
ENV_VALUE_FLAGS = frozenset({"-u", "--unset", "-C", "--chdir", "-S", "--split-string"})
TIMEOUT_VALUE_FLAGS = frozenset({"-s", "--signal", "-k", "--kill-after"})
SUDO_VALUE_FLAGS = frozenset({"-u", "--user", "-g", "--group", "-h", "--host", "-p", "--prompt", "-C", "-D", "-R", "-T"})
NICE_VALUE_FLAGS = frozenset({"-n", "--adjustment"})
EXEC_VALUE_FLAGS = frozenset({"-a"})
WRAPPER_EXES = frozenset({"env", "command", "exec", "nohup", "nice", "timeout", "sudo"})
VAR_ASSIGN_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*=")
TRUNCATE_RE = re.compile(r"\bTRUNCATE\b", re.IGNORECASE)


def deny(reason: str) -> dict:
    return {"decision": "deny", "reason": reason}


HEREDOC_OP_RE = re.compile(r"<<(-?)\s*(?:'([^']+)'|\"([^\"]+)\"|\\(\S+))")


def strip_quoted_heredocs(cmd: str) -> str:
    """Remove bodies of single/double/backslash-quoted heredocs (literal text, not shell substitutions)."""
    lines = cmd.splitlines(keepends=True)
    if len(lines) <= 1:
        return cmd
    out: list[str] = []
    pending: list[tuple[str, bool]] = []
    for line in lines:
        if pending:
            marker, strip_tabs = pending[0]
            content = line.rstrip("\r\n")
            if strip_tabs:
                content = content.lstrip("\t")
            if content == marker:
                pending.pop(0)
            continue
        out.append(line)
        in_s = False
        in_d = False
        esc = False
        i = 0
        while i < len(line):
            ch = line[i]
            if esc:
                esc = False
                i += 1
                continue
            if in_s:
                if ch == "'":
                    in_s = False
                i += 1
                continue
            if ch == "\\":
                esc = True
                i += 1
                continue
            if ch == "'" and not in_d:
                in_s = True
                i += 1
                continue
            if ch == '"':
                in_d = not in_d
                i += 1
                continue
            if not in_d and ch == "<" and i + 1 < len(line) and line[i + 1] == "<":
                m = HEREDOC_OP_RE.match(line, i)
                if m:
                    strip_tabs = bool(m.group(1))
                    marker = m.group(2) or m.group(3) or m.group(4)
                    pending.append((marker, strip_tabs))
                    i = m.end()
                    continue
            i += 1
    return "".join(out)


def extract_substitutions(cmd: str) -> list[str]:
    """Extract inner commands from $(...) and backtick substitutions (outside single quotes)."""
    found: list[str] = []
    in_single = False
    in_double = False
    escaped = False
    i = 0
    n = len(cmd)
    while i < n:
        ch = cmd[i]
        if escaped:
            escaped = False
            i += 1
            continue
        if in_single:
            if ch == "'":
                in_single = False
            i += 1
            continue
        if ch == "\\":
            escaped = True
            i += 1
            continue
        if ch == "'" and not in_double:
            in_single = True
            i += 1
            continue
        if ch == '"':
            in_double = not in_double
            i += 1
            continue
        if ch == "$" and i + 1 < n and cmd[i + 1] == "(":
            if i + 2 < n and cmd[i + 2] == "(":
                i += 3
                continue
            start = i + 2
            depth = 1
            j = start
            s_q = False
            d_q = False
            esc = False
            while j < n and depth > 0:
                c = cmd[j]
                if esc:
                    esc = False
                elif s_q:
                    if c == "'":
                        s_q = False
                elif c == "\\":
                    esc = True
                elif d_q:
                    if c == '"':
                        d_q = False
                elif c == "'":
                    s_q = True
                elif c == '"':
                    d_q = True
                elif c == "(":
                    depth += 1
                elif c == ")":
                    depth -= 1
                j += 1
            if depth == 0:
                found.append(cmd[start : j - 1])
                i = j
                continue
        if ch == "`":
            start = i + 1
            j = start
            esc = False
            while j < n:
                c = cmd[j]
                if esc:
                    esc = False
                elif c == "\\":
                    esc = True
                elif c == "`":
                    break
                j += 1
            if j < n:
                found.append(cmd[start:j])
                i = j + 1
                continue
        i += 1
    return found


def split_shell_segments(cmd: str) -> list[str]:
    segments: list[str] = []
    buf: list[str] = []
    in_single = False
    in_double = False
    escaped = False
    i = 0
    n = len(cmd)
    while i < n:
        ch = cmd[i]
        if escaped:
            buf.append(ch)
            escaped = False
            i += 1
            continue
        if in_single:
            buf.append(ch)
            if ch == "'":
                in_single = False
            i += 1
            continue
        if ch == "\\":
            buf.append(ch)
            escaped = True
            i += 1
            continue
        if in_double:
            buf.append(ch)
            if ch == '"':
                in_double = False
            i += 1
            continue
        if ch == "'":
            in_single = True
            buf.append(ch)
            i += 1
            continue
        if ch == '"':
            in_double = True
            buf.append(ch)
            i += 1
            continue
        if ch in ";\n":
            seg = "".join(buf).strip()
            if seg:
                segments.append(seg)
            buf = []
            i += 1
            continue
        if ch in "&|":
            seg = "".join(buf).strip()
            if seg:
                segments.append(seg)
            buf = []
            i += 2 if i + 1 < n and cmd[i + 1] == ch else 1
            continue
        buf.append(ch)
        i += 1
    seg = "".join(buf).strip()
    if seg:
        segments.append(seg)
    return segments


def strip_grouping(seg: str) -> str:
    s = seg.strip()
    while s:
        if s.startswith("("):
            s = s[1:].strip()
        elif s.startswith("{") and (len(s) == 1 or s[1].isspace()):
            s = s[1:].strip()
        else:
            break
    while s:
        if s.endswith(")"):
            s = s[:-1].strip()
        elif s.endswith("}") and (len(s) == 1 or s[-2].isspace()):
            s = s[:-1].strip()
        else:
            break
    return s


def skip_wrapper(tokens: list[str]) -> list[str]:
    i = 0
    while i < len(tokens):
        tok = tokens[i]
        if VAR_ASSIGN_RE.match(tok):
            i += 1
            continue
        base = os.path.basename(tok)
        if base not in WRAPPER_EXES:
            break
        i += 1
        if base == "env":
            while i < len(tokens):
                t = tokens[i]
                if t == "--":
                    i += 1
                    break
                if t in ENV_VALUE_FLAGS:
                    i += 2
                elif t.startswith("-"):
                    i += 1
                elif VAR_ASSIGN_RE.match(t):
                    i += 1
                else:
                    break
        elif base == "timeout":
            while i < len(tokens):
                t = tokens[i]
                if t == "--":
                    i += 1
                    break
                if t in TIMEOUT_VALUE_FLAGS:
                    i += 2
                elif t.startswith("-"):
                    i += 1
                else:
                    i += 1
                    break
        elif base == "sudo":
            while i < len(tokens):
                t = tokens[i]
                if t == "--":
                    i += 1
                    break
                if t in SUDO_VALUE_FLAGS:
                    i += 2
                elif t.startswith("-"):
                    i += 1
                elif VAR_ASSIGN_RE.match(t):
                    i += 1
                else:
                    break
        elif base == "nice":
            while i < len(tokens):
                t = tokens[i]
                if t in NICE_VALUE_FLAGS:
                    i += 2
                elif t.startswith("-"):
                    i += 1
                else:
                    break
        elif base == "exec":
            while i < len(tokens):
                t = tokens[i]
                if t in EXEC_VALUE_FLAGS:
                    i += 2
                elif t.startswith("-"):
                    i += 1
                else:
                    break
        elif base == "command":
            while i < len(tokens) and tokens[i].startswith("-"):
                i += 1
    return tokens[i:]


def find_subcommand(args: list[str], value_flags: frozenset[str]) -> tuple[str | None, list[str]]:
    i = 0
    while i < len(args):
        tok = args[i]
        if tok == "--":
            i += 1
            break
        if tok in value_flags:
            i += 2
            continue
        if any(tok.startswith(f + "=") for f in value_flags if f.startswith("--")):
            i += 1
            continue
        if tok.startswith("-"):
            i += 1
            continue
        return tok, args[i + 1 :]
    if i < len(args):
        return args[i], args[i + 1 :]
    return None, []


def has_flag_before_double_dash(args: list[str], flag: str) -> bool:
    for tok in args:
        if tok == "--":
            return False
        if tok == flag:
            return True
    return False


def check_command(cmd: str, depth: int = 0) -> str | None:
    if depth > 4 or not cmd:
        return None
    sanitized = strip_quoted_heredocs(cmd)
    for inner in extract_substitutions(sanitized):
        hit = check_command(inner, depth + 1)
        if hit:
            return hit
    for raw_seg in split_shell_segments(sanitized):
        seg = strip_grouping(raw_seg)
        if not seg:
            continue
        try:
            tokens = shlex.split(seg, comments=False)
        except ValueError:
            tokens = seg.split()
        tokens = skip_wrapper(tokens)
        if not tokens:
            continue
        exe = os.path.basename(tokens[0])
        rest = tokens[1:]

        if exe == "eval" and rest:
            hit = check_command(" ".join(rest), depth + 1)
            if hit:
                return hit
            continue

        if exe in {"sh", "bash"}:
            for idx, tok in enumerate(rest):
                if tok in {"-c", "-lc"} and idx + 1 < len(rest):
                    hit = check_command(rest[idx + 1], depth + 1)
                    if hit:
                        return hit
                    break
            continue

        if exe == "git":
            sub, sub_args = find_subcommand(rest, GIT_VALUE_FLAGS)
            if sub in BLOCKED_GIT_SUBCOMMANDS:
                return f"{REPO_LABEL}: blocked destructive/remote git command 'git {sub}'."
            if sub == "reset" and has_flag_before_double_dash(sub_args, "--hard"):
                return f"{REPO_LABEL}: blocked 'git reset --hard'."
            continue

        if exe == "docker-compose":
            sub, _ = find_subcommand(rest, COMPOSE_VALUE_FLAGS)
            if sub == "down":
                return f"{REPO_LABEL}: blocked 'docker-compose down'."
            continue

        if exe == "docker":
            i = 0
            while i < len(rest) and rest[i] != "compose":
                if rest[i] in COMPOSE_VALUE_FLAGS:
                    i += 2
                else:
                    i += 1
            if i < len(rest) and rest[i] == "compose":
                sub, _ = find_subcommand(rest[i + 1 :], COMPOSE_VALUE_FLAGS)
                if sub == "down":
                    return f"{REPO_LABEL}: blocked 'docker compose down'."
            continue

        if exe in {"pg_restore", "dropdb"}:
            return f"{REPO_LABEL}: blocked destructive database command '{exe}'."
        if exe == "psql" and any(TRUNCATE_RE.search(a) for a in rest):
            return f"{REPO_LABEL}: blocked 'psql' containing TRUNCATE."
    return None


def is_blocked_env_path(path: str) -> bool:
    if not path:
        return False
    base = os.path.basename(path)
    return base == ".env" or (base.startswith(".env.") and base != ".env.example")


def evaluate(payload: dict) -> dict:
    tool_call = payload.get("toolCall") or {}
    name = tool_call.get("name") or ""
    args = tool_call.get("args") or {}

    if name == "read_file":
        path = str(args.get("Path") or "")
        if is_blocked_env_path(path):
            return deny(f"{REPO_LABEL}: reading secret env file '{os.path.basename(path)}' is blocked.")
        return {}

    if name == "run_command":
        reason = check_command(str(args.get("CommandLine") or ""))
        if reason:
            return deny(reason)
        return {}

    return {}


def self_test() -> int:
    cases: list[tuple[str, dict, str]] = [
        ("allow git status", {"toolCall": {"name": "run_command", "args": {"CommandLine": "git status"}}}, "allow"),
        ("allow echo git push", {"toolCall": {"name": "run_command", "args": {"CommandLine": 'echo "git push"'}}}, "allow"),
        ("allow commit msg", {"toolCall": {"name": "run_command", "args": {"CommandLine": 'git commit -m "avoid git checkout"'}}}, "allow"),
        ("block git push", {"toolCall": {"name": "run_command", "args": {"CommandLine": "git push origin main"}}}, "deny"),
        ("block $(git push)", {"toolCall": {"name": "run_command", "args": {"CommandLine": "echo $(git push)"}}}, "deny"),
        ("block backtick push", {"toolCall": {"name": "run_command", "args": {"CommandLine": "echo `git push`"}}}, "deny"),
        ("block subshell", {"toolCall": {"name": "run_command", "args": {"CommandLine": "(git push)"}}}, "deny"),
        ("block brace group", {"toolCall": {"name": "run_command", "args": {"CommandLine": "{ git push; }"}}}, "deny"),
        ("block timeout wrapper", {"toolCall": {"name": "run_command", "args": {"CommandLine": "timeout 10 git push"}}}, "deny"),
        ("block command wrapper", {"toolCall": {"name": "run_command", "args": {"CommandLine": "command git push"}}}, "deny"),
        ("block env -u wrapper", {"toolCall": {"name": "run_command", "args": {"CommandLine": "env -u FOO git push"}}}, "deny"),
        ("block eval git push", {"toolCall": {"name": "run_command", "args": {"CommandLine": "eval 'git push'"}}}, "deny"),
        ("allow quoted heredoc $(git stash)", {"toolCall": {"name": "run_command", "args": {"CommandLine": "python3 - <<'PY'\nx = \"sh -c 'echo $(git stash)'\"\nPY"}}}, "allow"),
        ("allow quoted heredoc git push", {"toolCall": {"name": "run_command", "args": {"CommandLine": "cat <<'EOF'\ngit push origin main\nEOF"}}}, "allow"),
        ("block command after heredoc", {"toolCall": {"name": "run_command", "args": {"CommandLine": "cat <<'EOF'\nhello\nEOF\ngit push origin main"}}}, "deny"),
        ("block reset --hard", {"toolCall": {"name": "run_command", "args": {"CommandLine": "git reset --hard HEAD"}}}, "deny"),
        ("allow reset --soft", {"toolCall": {"name": "run_command", "args": {"CommandLine": "git reset --soft HEAD~1"}}}, "allow"),
        ("allow reset -- --hard", {"toolCall": {"name": "run_command", "args": {"CommandLine": "git reset -- --hard"}}}, "allow"),
        ("block compose down", {"toolCall": {"name": "run_command", "args": {"CommandLine": "docker compose -f compose.prod.yml down"}}}, "deny"),
        ("block docker-compose down", {"toolCall": {"name": "run_command", "args": {"CommandLine": "docker-compose -f compose.prod.yml down"}}}, "deny"),
        ("allow docker-compose exec echo down", {"toolCall": {"name": "run_command", "args": {"CommandLine": "docker-compose exec db echo down"}}}, "allow"),
        ("allow docker compose exec echo down", {"toolCall": {"name": "run_command", "args": {"CommandLine": "docker compose exec db echo down"}}}, "allow"),
        ("block pg_restore", {"toolCall": {"name": "run_command", "args": {"CommandLine": "pg_restore db.dump"}}}, "deny"),
        ("block dropdb", {"toolCall": {"name": "run_command", "args": {"CommandLine": "dropdb outrun"}}}, "deny"),
        ("block psql truncate", {"toolCall": {"name": "run_command", "args": {"CommandLine": 'psql "$DATABASE_URL" -c "TRUNCATE verse_metrics"'}}}, "deny"),
        ("allow psql select", {"toolCall": {"name": "run_command", "args": {"CommandLine": 'psql "$DATABASE_URL" -c "SELECT 1"'}}}, "allow"),
        ("block read .env", {"toolCall": {"name": "read_file", "args": {"Path": "/repo/.env"}}}, "deny"),
        ("block read .env.local", {"toolCall": {"name": "read_file", "args": {"Path": "/repo/.env.local"}}}, "deny"),
        ("allow read .env.example", {"toolCall": {"name": "read_file", "args": {"Path": "/repo/.env.example"}}}, "allow"),
    ]
    failed = 0
    for label, payload, expected in cases:
        res = evaluate(payload)
        got = res.get("decision", "allow")
        if got != expected:
            print(f"FAIL {label}: expected {expected}, got {got} ({res})", file=sys.stderr)
            failed += 1
    if failed:
        return 1
    print(f"safety-guard ({REPO_LABEL}): OK ({len(cases)} cases)")
    return 0


def main() -> int:
    if len(sys.argv) > 1 and sys.argv[1] == "--self-test":
        return self_test()
    try:
        raw = sys.stdin.read()
        payload = json.loads(raw) if raw.strip() else {}
        result = evaluate(payload)
    except Exception:
        result = {}
    print(json.dumps(result))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
