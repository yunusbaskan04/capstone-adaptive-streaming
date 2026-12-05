#!/bin/sh
# Unattended pilot: stage A -> derive policy (pre-defined rule, K-008) -> adaptive smoke check -> stage B.
# Runs inside the runner container, so nothing depends on an interactive session:
#   docker compose run -d --name capstone-pilot --service-ports runner sh scripts/pilot_chain.sh
# Every step is resumable; re-running the script skips finished runs.
set -e
log() { echo "=== $(date -u '+%H:%M:%S') UTC  $*"; }

log "stage A: fixed triggers"
python scripts/run_plan.py --phase pilot --stage fixed

log "derive policy parameters from stage A"
python scripts/derive_policy.py

log "adaptive smoke check (new rate-band policy on the real pipeline)"
python scripts/run_experiment.py --phase check --workload bursty --strategy adaptive --seed 999 \
    --records 600000 --warmup 30 --quiet-kafka
python - <<'EOF'
import json, sys
r = json.loads(open("results/runs.jsonl").read().splitlines()[-1])
ok = r["run_id"] == "check_bursty_adaptive_s999" and r["valid"]
print(f"smoke check: valid={r['valid']} restarts={r['restarts']} missing={r['missing']} duplicates={r['duplicates']}")
sys.exit(0 if ok else 1)
EOF

log "stage B: adaptive alpha variants"
python scripts/make_run_plan.py --phase pilot --stage adaptive
python scripts/run_plan.py --phase pilot --stage adaptive
log "pilot finished"
