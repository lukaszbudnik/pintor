#!/usr/bin/env python3
"""Minimal deterministic dev & verification metrics collector for pintor PRs.

Stores per-branch session state in /tmp so `git status` stays clean.
Subcommands: `start`, `run -- ./gradlew ...`, and `report`.
Supports exact token extraction from Antigravity and Claude Code JSONL logs,
falling back cleanly to `n/a` for runtimes that do not expose local transcripts.
"""

import argparse, datetime as dt, glob, json, pathlib, re, subprocess, sys, time
import xml.etree.ElementTree as ET


def git(*args, cwd=None):
    r = subprocess.run(["git", *args], cwd=cwd, capture_output=True, text=True, check=False)
    return r.stdout.strip() if r.returncode == 0 else ""


def state_path(root, branch):
    safe = re.sub(r"[^A-Za-z0-9._-]+", "_", branch).strip("_") or "detached"
    return pathlib.Path("/tmp") / f"{root.name}-dev-metrics-{safe}.json"


def find_transcript(conv_id, transcript):
    if transcript:
        p = pathlib.Path(transcript).expanduser()
        return p if p.exists() else None
    if conv_id:
        p = pathlib.Path.home() / ".gemini/antigravity/brain" / conv_id / ".system_generated/logs/transcript.jsonl"
        return p if p.exists() else None
    return None


def latest_user_step(path):
    step = 0
    for line in path.read_text(encoding="utf-8", errors="ignore").splitlines():
        try:
            ev = json.loads(line)
        except json.JSONDecodeError:
            continue
        if ev.get("type") == "USER_INPUT" and ev.get("source") == "USER_EXPLICIT" and isinstance(ev.get("step_index"), int):
            step = ev["step_index"]
    return step


def fmt_dur(sec):
    s = max(0, int(round(sec)))
    h, rem = divmod(s, 3600)
    m, s = divmod(rem, 60)
    return f"{h}h {m}m {s}s" if h else (f"{m}m {s}s" if m else f"{s}s")


def parse_junit_and_jacoco(root):
    tests = failed = skipped = 0
    xmls = glob.glob(str(root / "build/test-results/test/TEST-*.xml"))
    for f in xmls:
        try:
            el = ET.parse(f).getroot()
            tests += int(el.attrib.get("tests", 0))
            failed += int(el.attrib.get("failures", 0)) + int(el.attrib.get("errors", 0))
            skipped += int(el.attrib.get("skipped", 0))
        except (ET.ParseError, ValueError, OSError):
            pass

    line_pct = branch_pct = None
    jxml = root / "build/reports/jacoco/test/jacocoTestReport.xml"
    if jxml.exists():
        try:
            for c in ET.parse(jxml).getroot():
                if c.tag == "counter":
                    m, cov = int(c.attrib.get("missed", 0)), int(c.attrib.get("covered", 0))
                    if m + cov > 0:
                        pct = round(cov * 100.0 / (m + cov), 1)
                        if c.attrib.get("type") == "LINE":
                            line_pct = pct
                        elif c.attrib.get("type") == "BRANCH":
                            branch_pct = pct
        except (ET.ParseError, ValueError, OSError):
            pass
    return (tests if xmls else None, failed if xmls else None, skipped if xmls else None, line_pct, branch_pct)


def parse_diff(root, base):
    files = added = deleted = 0
    for ln in git("diff", "--numstat", base, cwd=root).splitlines():
        parts = ln.split("\t")
        if len(parts) >= 3:
            files += 1
            added += int(parts[0]) if parts[0].isdigit() else 0
            deleted += int(parts[1]) if parts[1].isdigit() else 0
    return files, added, deleted


def parse_transcript(path, start_step, started_iso):
    out = dict(token_source="unavailable", llm_turns=None, tool_calls=None, input_tokens=None,
               cache_read_tokens=None, output_tokens=None, total_tokens=None, cache_hit_pct=None, gradle_calls=0)
    if not path or not path.exists():
        return out

    started_dt = dt.datetime.fromisoformat(started_iso.replace("Z", "+00:00")) if started_iso else None
    ag_rows, cc_rows = [], []
    for line in path.read_text(encoding="utf-8", errors="ignore").splitlines():
        try:
            ev = json.loads(line)
        except json.JSONDecodeError:
            continue
        if "step_index" in ev and ev.get("type") == "PLANNER_RESPONSE":
            if not isinstance(ev["step_index"], int) or ev["step_index"] >= start_step:
                ag_rows.append(ev)
        elif isinstance(ev.get("message"), dict) and isinstance(ev["message"].get("usage"), dict):
            ts_str = ev.get("timestamp")
            if ts_str and started_dt:
                try:
                    if dt.datetime.fromisoformat(ts_str.replace("Z", "+00:00")) < started_dt:
                        continue
                except ValueError:
                    pass
            cc_rows.append(ev["message"])

    if ag_rows:
        in_t = sum(int(e.get("input_tokens") or 0) for e in ag_rows)
        ca_t = sum(int(e.get("cache_read_tokens") or 0) for e in ag_rows)
        ou_t = sum(int(e.get("output_tokens") or 0) for e in ag_rows)
        tcs = [tc for e in ag_rows for tc in (e.get("tool_calls") or [])]
        g_calls = sum(1 for tc in tcs if tc.get("name") == "run_command" and "./gradlew" in str((tc.get("args") or {}).get("CommandLine", "")))
        src, turns, n_tcs = "antigravity_transcript", len(ag_rows), len(tcs)
    elif cc_rows:
        in_t = sum(int(m["usage"].get("input_tokens") or 0) + int(m["usage"].get("cache_creation_input_tokens") or 0) for m in cc_rows)
        ca_t = sum(int(m["usage"].get("cache_read_input_tokens") or 0) for m in cc_rows)
        ou_t = sum(int(m["usage"].get("output_tokens") or 0) for m in cc_rows)
        src, turns, n_tcs, g_calls = "claude_code_transcript", len(cc_rows), None, 0
    else:
        return out

    hit = round(ca_t * 100.0 / (in_t + ca_t), 1) if (in_t + ca_t) > 0 else 0.0
    out.update(token_source=src, llm_turns=turns, tool_calls=n_tcs, input_tokens=in_t,
               cache_read_tokens=ca_t, output_tokens=ou_t, total_tokens=in_t + ca_t + ou_t,
               cache_hit_pct=hit, gradle_calls=g_calls)
    return out


def cmd_start(args, root, sf):
    tp = find_transcript(args.conversation_id, args.transcript)
    st = {
        "item_id": args.item, "base_ref": args.base, "start_epoch_s": round(time.time(), 3),
        "started_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "conversation_id": args.conversation_id, "transcript_path": str(tp) if tp else None,
        "start_step_index": latest_user_step(tp) if tp else 0, "runs": [],
    }
    sf.write_text(json.dumps(st, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"status": "started", "state_file": str(sf), "item_id": args.item, "transcript_tracked": bool(tp)}))
    return 0


def cmd_run(args, root, sf):
    cmd = args.command[1:] if args.command and args.command[0] == "--" else args.command
    if not cmd:
        return 2
    st = json.loads(sf.read_text(encoding="utf-8")) if sf.exists() else {"start_epoch_s": round(time.time(), 3), "runs": []}
    t0 = time.perf_counter()
    rc = subprocess.run(cmd, cwd=root, check=False).returncode
    tasks = [t for t in cmd[1:] if not t.startswith("-")] or ["default"]
    st.setdefault("runs", []).append({"tasks": " ".join(tasks), "exit_code": rc, "duration_s": round(time.perf_counter() - t0, 2)})
    sf.write_text(json.dumps(st, indent=2) + "\n", encoding="utf-8")
    return rc


def cmd_report(args, root, sf):
    st = json.loads(sf.read_text(encoding="utf-8")) if sf.exists() else {}
    tp = find_transcript(args.conversation_id or st.get("conversation_id"), args.transcript or st.get("transcript_path"))
    start_step = int(st.get("start_step_index") or (latest_user_step(tp) if tp and not st.get("transcript_path") else 0))
    tr = parse_transcript(tp, start_step, st.get("started_at_utc"))
    runs = st.get("runs") or []
    passes = sum(1 for r in runs if r["exit_code"] == 0) if runs else None
    fails = (len(runs) - passes) if runs else None
    b_dur = round(sum(r["duration_s"] for r in runs), 1) if runs else None
    rounds = len(runs) if runs else tr["gradle_calls"]
    tests, t_fail, t_skip, line_pct, branch_pct = parse_junit_and_jacoco(root)
    files, added, deleted = parse_diff(root, args.base or st.get("base_ref") or "main")
    wall_s = round(max(0.0, time.time() - float(st["start_epoch_s"])), 1) if st.get("start_epoch_s") else None

    payload = {
        "schema_version": 1, "item_id": args.item or st.get("item_id"), "wall_clock_s": wall_s,
        "build_tool": "gradlew", "build_rounds": rounds, "build_passes": passes, "build_failures": fails,
        "build_duration_s": b_dur, "tests_total": tests, "tests_failed": t_fail,
        "jacoco_line_pct": line_pct, "jacoco_branch_pct": branch_pct, "files_changed": files,
        "lines_added": added, "lines_deleted": deleted, "llm_turns": tr["llm_turns"], "tool_calls": tr["tool_calls"],
        "input_tokens": tr["input_tokens"], "cache_read_tokens": tr["cache_read_tokens"],
        "output_tokens": tr["output_tokens"], "total_tokens": tr["total_tokens"],
        "cache_hit_pct": tr["cache_hit_pct"], "token_source": tr["token_source"],
    }
    if args.format == "json":
        print(json.dumps(payload, indent=2))
        return 0

    wall_str = (f"`{fmt_dur(wall_s)}`" if wall_s is not None else "`n/a`") + (f" (Gradle: `{fmt_dur(b_dur)}`)" if b_dur else "")
    if runs:
        by_t = {}
        for r in runs:
            b = by_t.setdefault(r["tasks"], [0, 0])
            b[0 if r["exit_code"] == 0 else 1] += 1
        detail = ", ".join(f"`{k}`: " + (" / ".join(([f"{f} fail"] if f else []) + ([f"{p} pass"] if p else []))) for k, (p, f) in by_t.items())
        build_str = f"`{rounds}` ({detail})"
    else:
        build_str = f"`{rounds}` *(from transcript)*" if rounds else "`0`"
    j_parts = ([f"`{tests - t_fail - t_skip}/{tests}` passed"] if tests is not None else []) + (
        [f"JaCoCo `{line_pct:.1f}%` line" + (f" / `{branch_pct:.1f}%` branch" if branch_pct is not None else "")] if line_pct is not None else []
    )
    act_str = (f"`{tr['llm_turns']}` LLM turns" + (f" · `{tr['tool_calls']}` tool calls" if tr["tool_calls"] is not None else "")) if tr["llm_turns"] is not None else "`n/a`"
    tok_str = (f"input `{tr['input_tokens']:,}` · cache_read `{tr['cache_read_tokens']:,}` (`{tr['cache_hit_pct']:.1f}%` hit) · output `{tr['output_tokens']:,}` · total `{tr['total_tokens']:,}` *(`{tr['token_source']}`)*") if tr["total_tokens"] is not None else "`n/a` *(not exposed by runtime)*"

    print("\n".join([
        "<details>",
        "<summary>📈 AI Development & Verification Metrics (click to expand)</summary>",
        "",
        f"<!-- dev-metrics-v1: {json.dumps(payload, separators=(',', ':'))} -->",
        "",
        "| Metric | Value |",
        "|---|---|",
        f"| Wall-Clock Duration | {wall_str} |",
        f"| `./gradlew` Rounds | {build_str} |",
        f"| JUnit & JaCoCo | {' · '.join(j_parts) or '`n/a`'} |",
        f"| Diff Footprint | `{files}` files (`+{added} / -{deleted}` lines) |",
        f"| Agent Activity | {act_str} |",
        f"| Token Usage | {tok_str} |",
        "",
        "</details>",
    ]))
    return 0


def main():
    p = argparse.ArgumentParser(description=__doc__)
    sub = p.add_subparsers(dest="cmd", required=True)
    for name in ("start", "report"):
        sp = sub.add_parser(name)
        sp.add_argument("--item")
        sp.add_argument("--base", default="main" if name == "start" else None)
        sp.add_argument("--conversation-id")
        sp.add_argument("--transcript")
        if name == "report":
            sp.add_argument("--format", choices=["markdown", "json"], default="markdown")
    sub.add_parser("run").add_argument("command", nargs=argparse.REMAINDER)

    args = p.parse_args()
    root = pathlib.Path(git("rev-parse", "--show-toplevel"))
    sf = state_path(root, git("rev-parse", "--abbrev-ref", "HEAD", cwd=root))
    return {"start": cmd_start, "run": cmd_run, "report": cmd_report}[args.cmd](args, root, sf)


if __name__ == "__main__":
    sys.exit(main())
