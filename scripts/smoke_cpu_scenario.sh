#!/bin/sh
# K-009 smoke check (2026-12-20): does the CPU-weighted policy (adaptive-cpu, bands [10, 5, 5]) really switch
# on the real pipeline, and does the data stay correct? Full-length runs, check phase, seed 997 (not a pilot
# or main seed). Functional check only: not used in any analysis.
#   docker compose run --rm runner sh scripts/smoke_cpu_scenario.sh
set -e
log() { echo "=== $(date -u '+%H:%M:%S') UTC  $*"; }

for w in low bursty; do
    log "check run: $w / adaptive-cpu / seed 997"
    python scripts/run_experiment.py --phase check --workload "$w" --strategy adaptive-cpu --seed 997 --quiet-kafka
done

python - <<'EOF'
import json
rows = {}
for l in open("results/runs.jsonl"):
    if l.strip():
        r = json.loads(l)
        rows[r["run_id"]] = r
for w in ("low", "bursty"):
    r = rows.get(f"check_{w}_adaptive-cpu_s997")
    if r is None:
        print(f"{w}: no result row"); continue
    s = json.load(open(f"runs/{r['run_id']}/samples.json"))["samples"]
    seq = []
    for x in s:
        if not seq or seq[-1][1] != x["trigger_s"]:
            seq.append((x["t"], x["trigger_s"]))
    share = {t: round(sum(1 for x in s if x["trigger_s"] == t) / len(s), 2) for t in sorted({x["trigger_s"] for x in s})}
    print(f"{w}: valid={r['valid']} missing={r['missing']} duplicates={r['duplicates']} restarts={r['restarts']} "
          f"recovery_s_total={r['recovery_s_total']} p95_ms={r['p95_ms']} cpu_per_m={r['cpu_per_m']:.1f}")
    print(f"   trigger share {share}; switches (t s -> trigger): {seq}")
EOF
log "smoke check finished"
