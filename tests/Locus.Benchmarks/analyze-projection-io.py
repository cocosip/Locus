#!/usr/bin/env python3
"""Analyze projection IO from a Linux strace trace.

Usage:
  LOCUS_PROJECTION_IO_TRACE=1 strace -f -yy -s 64 -o trace.log \
    -e trace=write,writev,pwrite64,pwritev,pwritev2,ftruncate \
    dotnet run -c Release --project tests/Locus.Benchmarks -- \
      metadata-cold-start-memory --projection-roundtrip > benchmark.log
  python3 analyze-projection-io.py trace.log benchmark.log

Emits JSON: source/fresh totals, component+phase bytes, TEMP high-water,
implicit-checkpoint proxy, and fresh amplification. Fails closed on missing
markers, truncated/failed runs, or bad/missing FreshLogicalEncodedBytes.
Components: db metadata.db; quota quotas.db*; wal other -wal/-shm;
sqlite_temp /.../etilqs* (incl (deleted)); journal queue/journal; cursor; other.
Exact LOCUS_IO markers are accepted on any fd, validated, and their bytes are
skipped immediately; all console writes to marker output path(s) (including
duplicated stdout/stderr fds) are ignored for IO accounting, while console
failures still fail closed. Never counts fd 1/2 or displays payload bytes.
"""
import json, posixpath, re, sys
COMPONENTS = ("db", "quota", "wal", "sqlite_temp", "journal", "cursor", "other")
COMMON = ("begin", "stage-start", "snapshot-loaded", "replay-end", "diff-end", "publish-start",
          "before-commit", "after-commit", "publish-end", "after-quota", "after-cursor", "after-ack", "end")
PRIVATE = ("before-index", "after-index", "after-index-validation")
ORDER = COMMON[:6] + PRIVATE + COMMON[6:]
VALID = set(ORDER)
TARGETS = {"write", "writev", "pwrite64", "pwritev", "pwritev2", "ftruncate"}
SKIP = ("/dev/", "/proc/", "/sys/", "/run/"); NUM = r"(0x[0-9a-fA-F]+|\d+)"
DELETED_RE = re.compile(r"(?:\\? \(deleted\))$")
class Fail(Exception): pass
def clean_path(path): return DELETED_RE.sub("", path)
def phase0(): return {"total_bytes": 0, "components": {c: 0 for c in COMPONENTS}}
def new_state():
    return {"total_bytes": 0, "components": {c: 0 for c in COMPONENTS}, "phases": {},
            "temp": {}, "checkpoint": 0, "active": False, "phase": None, "commit": False, "seen": set(), "last": -1}

def classify(path):
    b = posixpath.basename(clean_path(path))
    if "etilqs" in b: return "sqlite_temp"
    if b.startswith("quotas.db"): return "quota"
    if b.startswith("metadata.db"):
        return "db" if b == "metadata.db" else ("wal" if b.endswith(("-wal", "-shm")) else "other")
    if b.endswith(("-wal", "-shm")): return "wal"
    if b.endswith(".db"): return "db"
    if "cursor" in b.lower(): return "cursor"
    return "journal" if b.startswith("queue.") or ".journal" in b else "other"
def update_temp(st, path, name, args, ret):
    f = st["temp"].setdefault(path, [0, 0])
    if name == "ftruncate":
        m = re.search(r",\s*" + NUM + r"\s*$", args)
        if not m: raise Fail("malformed ftruncate argument")
        f[0] = max(f[0], int(m.group(1), 0)); return
    m = re.search(r",\s*" + NUM + r"\s*$", args) if name in ("pwrite64", "pwritev") else (
        re.search(r",\s*" + NUM + r"\s*,\s*[^,]+\s*$", args) if name == "pwritev2" else None)
    if m: f[0] = max(f[0], int(m.group(1), 0) + ret)
    else: f[1] += ret
def apply_marker(states, label, marker):
    st = states[label]; idx = ORDER.index(marker)
    if idx <= st["last"]: raise Fail("duplicate or out-of-order marker %s %s" % (label, marker))
    st["last"] = idx; st["seen"].add(marker)
    if marker == "begin":
        if any(s["active"] for s in states.values()): raise Fail("overlapping measurement marker")
        st["active"] = True; st["phase"] = marker; st["phases"][marker] = phase0(); return
    if not st["active"]: raise Fail("marker outside measurement")
    if marker == "end": st["active"] = False; st["commit"] = False
    else:
        if marker == "before-commit": st["commit"] = True
        elif marker == "after-commit": st["commit"] = False
        st["phase"] = marker; st["phases"][marker] = phase0()
def add_bytes(st, comp, n):
    st["total_bytes"] += n; st["components"][comp] += n
    p = st["phases"][st["phase"]]; p["total_bytes"] += n; p["components"][comp] += n
    if comp == "db" and st["commit"]: st["checkpoint"] += n
def analyze_trace(path):
    states = {"Source": new_state(), "Fresh": new_state()}; pending = {}; marker_paths = set()
    with open(path, "r", encoding="utf-8", errors="replace") as f:
        for lineno, raw in enumerate(f, 1):
            line = raw.rstrip("\r\n")
            if not line: continue
            m = re.match(r"^(?:\[pid\s+(\d+)\]|(\d+))\s+(.*)$", line)
            tid, body = (int(m.group(1) or m.group(2)), m.group(3)) if m else (0, line)
            if body.startswith("+++ "):
                m = re.match(r"^\+\+\+ exited with (-?\d+) \+\+\+$", body)
                if (m and int(m.group(1)) != 0) or "killed by" in body:
                    raise Fail("benchmark failed at trace line %d" % lineno)
                continue
            if body.startswith("--- "): continue
            if body.startswith("strace:"):
                if re.match(r"^strace: Process \d+ (attached|detached)$", body): continue
                raise Fail("strace diagnostic at line %d" % lineno)
            if "<unfinished ...>" in body:
                prefix = body.split("<unfinished ...>", 1)[0].rstrip()
                if tid in pending or not prefix: raise Fail("bad unfinished syscall at line %d" % lineno)
                pending[tid] = prefix; continue
            if body.startswith("<... "):
                m = re.match(r"^<\.\.\.\s+(\w+)\s+resumed>(.*)$", body)
                if not m or tid not in pending or not pending[tid].startswith(m.group(1) + "("):
                    raise Fail("bad resumed syscall at line %d" % lineno)
                body = pending.pop(tid) + m.group(2)
            mret = re.match(r"^(.*)\)\s*=\s*(-?\d+)(?:\s.*)?$", body)
            if not mret: raise Fail("malformed trace line %d" % lineno)
            ret = int(mret.group(2))
            mcall = re.match(r"^([a-z0-9_]+)\((.*)$", mret.group(1).strip())
            if not mcall or mcall.group(1) not in TARGETS: raise Fail("unexpected syscall at line %d" % lineno)
            name, args = mcall.group(1), mcall.group(2).strip()
            mfd = re.match(r"^(\d+)(?:<([^>]*)>)?", args)
            if not mfd: raise Fail("malformed fd at line %d" % lineno)
            fd, dpath = int(mfd.group(1)), mfd.group(2)
            clean = clean_path(dpath) if dpath and dpath.startswith("/") else None
            if name == "write":
                mp = re.match(r'^\d+(?:<[^>]*>)?,\s*"((?:\\.|[^"\\])*)",\s*(\d+)$', args)
                if mp:
                    payload, req = mp.group(1), int(mp.group(2))
                    if payload.startswith("LOCUS_IO "):
                        mm = re.match(r"^LOCUS_IO (Source|Fresh) ([a-z0-9-]+)\\n$", payload)
                        if ret <= 0 or ret != req or not mm or mm.group(2) not in VALID:
                            raise Fail("invalid marker at line %d" % lineno)
                        label, marker = mm.group(1), mm.group(2)
                        if req != len("LOCUS_IO %s %s\n" % (label, marker)): raise Fail("marker length at line %d" % lineno)
                        apply_marker(states, label, marker)
                        if clean: marker_paths.add(clean)
                        continue
                    elif ret > 0 and (fd in (1, 2) or (clean in marker_paths)) and (payload.startswith("FAILED") or "Unhandled exception" in payload):
                        raise Fail("benchmark failure at line %d" % lineno)
            st = states["Source"] if states["Source"]["active"] else states["Fresh"] if states["Fresh"]["active"] else None
            if st is None or fd in (1, 2) or not clean: continue
            if clean in marker_paths or clean.startswith(SKIP): continue
            if name == "ftruncate":
                if ret == 0 and classify(clean) == "sqlite_temp": update_temp(st, clean, name, args, ret)
                continue
            if ret <= 0: continue
            comp = classify(clean); add_bytes(st, comp, ret)
            if comp == "sqlite_temp": update_temp(st, clean, name, args, ret)
    if pending: raise Fail("truncated trace: unfinished syscall at EOF")
    return states
def validate_states(states):
    for label, st in states.items():
        missing = [m for m in COMMON if m not in st["seen"]]
        private = [m for m in PRIVATE if m in st["seen"]]
        if missing or (private and len(private) != len(PRIVATE)) or st["active"]:
            raise Fail("%s has missing/incomplete markers or measurement" % label)
def export_state(st):
    return {"total_bytes": st["total_bytes"], "components": st["components"], "phases": st["phases"],
            "sqlite_temp_high_water_bytes": sum(f[0] + f[1] for f in st["temp"].values()),
            "sqlite_temp_file_count": len(st["temp"]), "wal_implicit_checkpoint_proxy_bytes": st["checkpoint"]}
def read_log(path):
    denoms = []; pp = bp = False
    with open(path, "r", encoding="utf-8", errors="replace") as f:
        for line in f:
            if "FAILED:" in line or "Unhandled exception" in line: raise Fail("benchmark log reports failure")
            m = re.match(r"FreshLogicalEncodedBytes=(\d+)\b", line)
            if m: denoms.append(int(m.group(1)))
            if line.startswith("PASS:"):
                low = line.lower(); pp = pp or "projection" in low; bp = bp or "cold metadata" in low
    if not (pp and bp): raise Fail("missing projection/cold metadata PASS in log")
    if len(denoms) != 1 or denoms[0] <= 0: raise Fail("bad FreshLogicalEncodedBytes")
    return denoms[0]
def main():
    if len(sys.argv) != 3:
        sys.stderr.write("usage: analyze-projection-io.py <strace-trace> <benchmark-log>\n")
        return 2
    try:
        denominator = read_log(sys.argv[2])
        states = analyze_trace(sys.argv[1])
        validate_states(states)
    except (Fail, OSError, UnicodeError) as exc:
        sys.stderr.write("error: %s\n" % exc)
        return 1
    source = export_state(states["Source"]); fresh = export_state(states["Fresh"])
    amp = {"fresh_total_bytes": fresh["total_bytes"], "fresh_logical_encoded_bytes": denominator,
           "ratio": fresh["total_bytes"] / float(denominator)}
    json.dump({"source": source, "fresh": fresh, "fresh_amplification": amp}, sys.stdout, indent=2)
    sys.stdout.write("\n"); return 0
if __name__ == "__main__":
    sys.exit(main())
