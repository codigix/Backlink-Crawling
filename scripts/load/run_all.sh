#!/bin/bash
# waits for regression (/tmp/regress.txt DONE), runs new tests, then the 0/2/4/6/10 matrix on the 5434 cluster
cd /c/Users/User/Desktop/Backlink-Crawling
until grep -q DONE /tmp/regress.txt; do sleep 5; done
.venv/Scripts/python.exe -m pytest tests/test_admin_metrics.py -q -p no:cacheprovider 2>&1 | tail -3 > /tmp/metrics_test.txt
export LOAD_PG_PW=$(cat /c/Users/User/bf_pg5434.pw)
for n in 0 2 4 6 10; do .venv/Scripts/python.exe scripts/load/run_scenario.py --label matrix --workers $n --seconds 40 --api-procs 2 > /tmp/scn_$n.txt 2>&1; done
echo MATRIXDONE > /tmp/matrix_done
