#!/bin/sh
# Pilot stage B rerun after the overload-guard fix (2026-12-06). Stage A and derive_policy are already done.
#   docker compose run -d --name capstone-pilot-b --service-ports runner sh scripts/pilot_b_chain.sh
set -e
log() { echo "=== $(date -u '+%H:%M:%S') UTC  $*"; }

log "smoke check: guard must switch to 2 s on the real pipeline"
python scripts/run_experiment.py --phase check --workload bursty --strategy adaptive --seed 998 \
    --records 600000 --warmup 30 --quiet-kafka
python - <<'EOF'
import json, sys
r = json.loads(open("results/runs.jsonl").read().splitlines()[-1])
ok = r["run_id"] == "check_bursty_adaptive_s998" and r["valid"]
print(f"smoke check: valid={r['valid']} restarts={r['restarts']} missing={r['missing']} duplicates={r['duplicates']}")
sys.exit(0 if ok else 1)
EOF

log "stage B: adaptive alpha variants"
python scripts/make_run_plan.py --phase pilot --stage adaptive
python scripts/run_plan.py --phase pilot --stage adaptive
log "pilot B finished"