#!/bin/bash
# usage: run_matrix.sh <label> [extra run_scenario args]; runs 0,2,4,6,10 workers
label=$1; shift
for n in 0 2 4 6 10; do .venv/Scripts/python.exe scripts/load/run_scenario.py --label $label --workers $n --seconds 40 "$@" 2>&1 | tail -3 | cut -c1-420; done
