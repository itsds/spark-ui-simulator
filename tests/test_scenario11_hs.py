"""Scenario 11 in the real Spark 3.5.9 History Server: both runs replay (the incident's toPandas results go
through the getter threads, TaskGettingResult included), the pages a learner opens render, and every number
`solution.md` quotes matches the REST API (and the containers' logs: the driver's silence, its large-task warning,
the executors' BlockManager results and Python workers)."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest
import requests

from sparksim.scenario import load_scenario

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import evidence  # noqa: E402
import hs_api  # noqa: E402

SCENARIO = "11-driver-bottleneck"
pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def stack(tmp_path_factory):
    from conftest import run_history_server, run_nm_logs

    sc = load_scenario(SCENARIO)
    base = tmp_path_factory.mktemp("scenario11")
    ev_dir, logs_dir = base / "event-logs", base / "yarn-logs"
    ev_dir.mkdir()
    paths = sc.generate(ev_dir, logs_dir)
    assert [p.name for p in paths] == [f"{sc.app_id(r)}_1" for r in ("last_good", "incident")]
    with run_nm_logs(logs_dir) as nm_url:
        log_url = f"{nm_url}/node/containerlogs/{{{{CONTAINER_ID}}}}/{{{{USER}}}}/{{{{FILE_NAME}}}}?start=-4096"
        opts = f"-Dspark.history.custom.executor.log.url={log_url}"
        with run_history_server(ev_dir, 2, log_name="hs-scenario11-test.log", extra_opts=opts) as url:
            yield url, sc, ev_dir
    log = (ROOT / "build" / "hs-scenario11-test.log").read_text()
    assert "Exception" not in log, "History Server logged an exception while replaying"


def test_scenario11_in_history_server(stack):
    url, sc, ev_dir = stack
    hs = hs_api.HistoryServer(url)
    assert hs_api.validate(hs, ev_dir) == 0

    want = evidence.solution_values(SCENARIO)
    got = evidence.compute(hs, SCENARIO)
    assert set(want) == set(got), "solution.md evidence ids and scripts/evidence.py disagree"
    mismatches = {k: (want[k], got[k]) for k in got if want[k] != got[k]}
    assert not mismatches, f"solution.md is stale (solution, server): {mismatches}"

    for role in sc.roles:
        base = f"{url}/history/{sc.app_id(role)}/1"
        for page in ["jobs/", "jobs/job/?id=2", "stages/", "stages/stage/?id=2&attempt=0", "executors/",
                     "storage/", "environment/", "SQL/", "SQL/execution/?id=0", "SQL/execution/?id=2"]:
            r = requests.get(f"{base}/{page}", timeout=300)
            assert r.status_code == 200, (role, page)
    base = f"{url}/history/{sc.app_id('incident')}/1"
    for page in ["jobs/job/?id=8", "jobs/job/?id=9", "stages/stage/?id=12&attempt=0", "stages/stage/?id=13&attempt=0",
                 "SQL/execution/?id=3", "SQL/execution/?id=4"]:
        r = requests.get(f"{base}/{page}", timeout=300)
        assert r.status_code == 200, page
    # the toPandas job is named after the script's line; the write's plan reads the RDD createDataFrame built
    r = requests.get(f"{base}/jobs/", timeout=300)
    assert "toPandas at " in r.text and "daily_enrichment.py:112" in r.text
    r = requests.get(f"{base}/SQL/execution/?id=4", timeout=300)
    assert "Scan ExistingRDD" in r.text
    # every indirect result's task has a Getting Result Time
    tasks = hs.all_tasks(sc.app_id("incident"), 12)
    fetched = [t for t in tasks if t["taskMetrics"]["resultSize"] > 1 << 20]
    assert fetched and all(t["gettingResultTime"] > 0 for t in fetched)
