"""Scenario 04 (small files) without the History Server: the cause is upstream, the day's events written by a
Structured Streaming file sink (fault `small_files`: 4,320 micro-batches of 200 files, the same rows); the
symptoms (a minute of driver listing before the first job, 3.6x the scan tasks of ~46 files each, 15 % more file
bytes per row, 3.6x the shuffle blocks) follow from it. The file layout matches what real Spark 3.5.9 writes and
reads (`reference/local/small_files.txt`), the fixes (a compacted day, a stream that writes 8 files per batch)
are verified, and the split settings are not fixes. The REST-checked evidence is in `test_scenario04_hs.py`."""

from __future__ import annotations

import collections
import copy
import re
from pathlib import Path

import pytest

from sparksim.apps.daily_enrichment import EVENTS, HOURLY_TRAFFIC
from sparksim.cost import calibration as cal
from sparksim.cost.model import footer_read
from sparksim.engine.runtime import AppRun
from sparksim.model.hdfs import MAX_DIRECTORY_ITEMS, Block, HdfsFile, RowGroup
from sparksim.model.workload import ScanSource
from sparksim.scenario import load_raw, load_scenario, scenario_from_dict

SCENARIO = "04-small-files"
REAL = Path(__file__).resolve().parents[1] / "reference" / "local" / "small_files.txt"
DT, DT_GOOD = "2026-11-24", "2026-11-23"
MiB = 1024 * 1024
STREAM_NAME = re.compile(r"part-(\d{5})-([0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12})"
                         r"\.c000\.snappy\.parquet")
BATCH_NAME = re.compile(r"part-(\d{5})-([0-9a-f-]{36})\.c000\.snappy\.parquet")


@pytest.fixture(scope="module")
def sc():
    return load_scenario(SCENARIO)


@pytest.fixture(scope="module")
def incident(sc):
    return AppRun(sc.spec("incident")).run()


@pytest.fixture(scope="module")
def last_good(sc):
    return AppRun(sc.spec("last_good")).run()


def raw_variant(conf: dict | None = None, fault: dict | None = None, faults=None) -> dict:
    raw = copy.deepcopy(load_raw(SCENARIO))
    raw["job"]["conf"].update(conf or {})
    if fault:
        raw["runs"]["incident"]["faults"][0].update(fault)
    if faults is not None:
        raw["runs"]["incident"]["faults"] = faults
    return raw


def variant(**kw) -> AppRun:
    return AppRun(scenario_from_dict(raw_variant(**kw)).spec("incident")).run()


def minutes(run) -> float:
    return (run.app_end - run.t0) / 60_000


def day_files(run, dt: str):
    return run.hdfs.listdir(f"{EVENTS.root}/dt={dt}")


def scan_stage(run):
    """Stage 2: the events scan (filter, page catalog broadcast join, shuffle write)."""
    st = run.stages[2]
    (src,) = [s for s in st.spec.sources if isinstance(s, ScanSource)]
    assert src.dataset.path.startswith(f"{EVENTS.root}/dt=")
    return st


def stage_secs(run, sid: int) -> float:
    st = run.stages[sid]
    return (st.completed - st.submitted) / 1000


def events_parts(run, dt: str):
    return next(v for (path, _), v in run.scan_parts.items() if path == f"{EVENTS.root}/dt={dt}")


# ------------------------------------------------------------------ the cause


def test_the_cause_is_upstream_data(sc):
    good, bad = sc.spec("last_good"), sc.spec("incident")
    assert good.conf == bad.conf and good.sizing == bad.sizing and good.cluster == bad.cluster
    assert sc.model.runs["incident"].params == {"dt": DT}  # no code change
    assert not bad.executor_kills and not bad.preemptions and bad.native_memory_per_task == 0
    g = {d.path: d for d in good.inputs}[f"{EVENTS.root}/dt={DT_GOOD}"]
    b = {d.path: d for d in bad.inputs}[f"{EVENTS.root}/dt={DT}"]
    assert g.stream is None and (g.files, g.mean_file_bytes) == (4_300, 285 * MiB)
    s = b.stream
    assert (s.batches, s.files_per_batch, s.footer_bytes) == (4_320, 200, 6_170) and b.files == 864_000
    # the same rows as the hourly batch's day; each file encodes them in 14 % more bytes
    assert s.rows == round(g.files * g.mean_file_bytes / g.bytes_per_row)
    assert b.bytes_per_row / g.bytes_per_row == pytest.approx(1.14, abs=0.005)
    assert b.hourly_traffic == HOURLY_TRAFFIC


@pytest.mark.parametrize("fault,match", [
    ({"dataset": "suppliers"}, "no dataset 'suppliers'"),
    ({"dataset": "customers"}, "no table schema or hourly traffic"),
    ({"column_bytes": {"email": 3.0}}, r"no column\(s\) \['email'\]"),
    ({"column_bytes": {"page_id": 0}}, "must be positive"),
    ({"batches": 0}, "greater than 0"),
])
def test_small_files_fault_is_checked(fault, match):
    with pytest.raises(ValueError, match=match):
        scenario_from_dict(raw_variant(fault=fault)).spec("incident")


def test_a_directory_holds_at_most_a_million_files():
    """A 15-second trigger: 5,760 micro-batches of 200 files, more than HDFS lets one directory hold
    (dfs.namenode.fs-limits.max-directory-items): the stream would fail late in the evening."""
    assert MAX_DIRECTORY_ITEMS == 1_048_576
    spec = scenario_from_dict(raw_variant(fault={"batches": 5_760})).spec("incident")
    with pytest.raises(ValueError, match="max-directory-items"):
        AppRun(spec)


def test_the_local_reference_writes_and_reads_like_this():
    """What the file layout follows: real Spark 3.5.9's streaming sink and reads (local mode)."""
    real = REAL.read_text()
    assert "spark.sql.shuffle.partitions = 200" in real
    for b in range(3):
        assert re.search(rf"^  {b}: header 'v1', 200 files, e\.g\. \['dt={DT}', 'part-00000-[0-9a-f-]{{36}}\.c000"
                         r"\.snappy\.parquet'\]", real, re.M)
    assert re.search(rf"dt={DT}: 600 files \(600 write job uuids\)", real)
    assert "dt directory with basePath: 600 input files, Location: InMemoryFileIndex" in real
    assert "table root: 600 input files, Location: MetadataLogFileIndex" in real
    assert "footers 1233687 bytes = 6168 per file" in real  # the fault's footer_bytes
    # small files packed by size + openCostInBytes, not one task per file
    assert "files read per task [0, 44, 44, 45, 45, 22]" in real
    assert "open cost is considered as scanning 4194304 bytes." in real
    # the fix: coalesce after the dedup writes 8 files per batch; the state keeps the checkpoint's 200 partitions
    assert "executed plan (top down): Coalesce 8 <- StreamingDeduplicateWithinWatermark <- Exchange" in real
    assert len(re.findall(r"dedupeWithinWatermark: 200 shuffle partitions", real)) == 4
    assert re.search(rf"dt={DT}: 24 files, .*state store partitions in the checkpoint: 200 \(0 … 199\)", real)


# ------------------------------------------------------------------ the layout on HDFS


def test_the_day_is_written_by_a_streaming_sink(incident, last_good):
    files = day_files(incident, DT)
    assert len(files) == 864_000
    names = [STREAM_NAME.fullmatch(f.name) for f in files]
    assert all(names)
    parts = collections.Counter(int(m.group(1)) for m in names)
    assert set(parts) == set(range(200)) and set(parts.values()) == {4_320}  # 200 partitions per micro-batch
    assert len({m.group(2) for m in names}) == 864_000  # a random uuid per file
    assert all(len(f.blocks) == 1 and len(f.row_groups) == 1 and f.size < 4 * MiB for f in files)
    footers = [f.footer for f in files]
    assert sum(footers) / len(footers) == pytest.approx(6_170, abs=2) and 5_800 < min(footers) < max(footers) < 6_550
    rows = sum(f.rows for f in files)
    # the layout's rows (each file's count rounded, with 2 % noise)
    assert rows == pytest.approx(next(d for d in incident.spec.inputs if d.stream).stream.rows, rel=1e-4)
    mean = sum(f.size for f in files) / len(files)
    assert 1.6 * MiB < mean < 1.65 * MiB
    # the traffic of the hour: the peak hour's files are 4x the size of the night's
    assert max(f.size for f in files) / min(f.size for f in files) > 3.5
    good = day_files(last_good, DT_GOOD)
    assert len(good) == 4_300
    jobs = {BATCH_NAME.fullmatch(f.name).group(2) for f in good}
    assert len(jobs) == 1  # one write job's uuid in every name
    assert abs(sum(f.rows for f in good) / rows - 1) < 0.01


def test_footer_reads_follow_the_file():
    small = HdfsFile("/x/a", 2 * MiB, 5_000, (Block(0, 2 * MiB, ("h",)),), (RowGroup(0, 2 * MiB - 6_170, 5_000),),
                     footer=6_170)
    big = HdfsFile("/x/b", 285 * MiB, 1_000_000, (Block(0, 285 * MiB, ("h",)),), (RowGroup(0, 285 * MiB, 10),))
    assert footer_read(small) == 6_178  # the footer and its 8-byte tail (length + "PAR1")
    assert footer_read(big) == cal.PARQUET_FOOTER_READ


# ------------------------------------------------------------------ the symptoms


def test_the_driver_lists_the_files_before_the_query(incident, last_good):
    """InMemoryFileIndex lists the day's directory at spark.read: the driver spends ~52 s before query 0 starts,
    in no job and no stage."""
    def gap(run) -> float:
        q = run.queries[0]
        return (q.start - q.planned_at) / 1000

    listing = 864_000 * cal.FILE_LISTING_MS_PER_FILE / 1000
    assert listing == pytest.approx(51.84)
    assert gap(incident) - gap(last_good) == pytest.approx(listing - 4_300 * cal.FILE_LISTING_MS_PER_FILE / 1000,
                                                            abs=1.0)
    assert (incident.queries[0].start - incident.t0) / 1000 == pytest.approx(62.9, abs=0.5)


def test_spark_packs_about_46_files_into_a_split(incident, last_good):
    """FilePartition.getFilePartitions: splits of up to maxPartitionBytes (256m), each file counting 4 MB more
    (openCostInBytes): ~46 files of ~1.6 MiB per split, ~75 MiB of data instead of 256 MiB."""
    parts = events_parts(incident, DT)
    assert len(parts) == scan_stage(incident).num_tasks == 18_908
    assert sum(len(p.files) for p in parts) == 864_000
    for p in parts:
        assert sum(f.length for f in p.files) + (len(p.files) - 1) * 4 * MiB <= 256 * MiB
    per = sorted(len(p.files) for p in parts)
    assert per[len(per) // 2] in range(44, 48)
    data = sorted(p.length for p in parts)[len(parts) // 2]
    assert 70 * MiB < data < 80 * MiB
    good = events_parts(last_good, DT_GOOD)
    assert len(good) == scan_stage(last_good).num_tasks == 5_203


def test_the_scan_stage_and_the_runtime(incident, last_good):
    assert 5.4 < minutes(last_good) < 5.7 and 6.9 < minutes(incident) < 7.2
    # the scan stage: 3.6x the tasks, a third of the data each, 13 % longer; the rows are the same
    a, b = scan_stage(incident), scan_stage(last_good)
    assert a.num_tasks / b.num_tasks == pytest.approx(3.63, abs=0.02)
    assert 1.08 < stage_secs(incident, 2) / stage_secs(last_good, 2) < 1.2

    def records(st) -> int:
        return sum(t.result.metrics.input.records_read for t in st.tasks)

    assert records(a) / records(b) == pytest.approx(1.0, abs=0.01)
    # the join stage reads 3.6x the map outputs' blocks and takes about as long
    assert 0.95 < stage_secs(incident, 5) / stage_secs(last_good, 5) < 1.1


def test_small_files_take_more_bytes_per_row(incident, last_good):
    def per_row(run, dt) -> float:
        fs = day_files(run, dt)
        return sum(f.size for f in fs) / sum(f.rows for f in fs)

    assert per_row(incident, DT) / per_row(last_good, DT_GOOD) == pytest.approx(1.147, abs=0.005)

    def input_per_row(run) -> float:
        ms = [t.result.metrics.input for t in scan_stage(run).tasks]
        return sum(m.bytes_read for m in ms) / sum(m.records_read for m in ms)

    # the columns the enrichment reads: +2 % in the encoding, plus a footer per file
    assert input_per_row(incident) / input_per_row(last_good) == pytest.approx(1.027, abs=0.005)


# ------------------------------------------------------------------ the fixes, and the non-fixes


def test_a_compacted_day_is_the_last_good_run_again(last_good):
    """The day rewritten by a batch job (the hourly batch's layout): the incident night's run takes as long as
    the last good one."""
    run = variant(faults=[{"type": "config", "set": {"spark.yarn.queue": "etl"}}])
    assert len(day_files(run, DT)) == 4_300
    assert minutes(run) == pytest.approx(5.6, abs=0.05)
    assert minutes(run) < 1.03 * minutes(last_good)


def test_eight_files_per_micro_batch(last_good):
    """`.coalesce(8)` after the dedup: 34,560 files of ~40 MiB a day (files that size encode like the hourly
    batch's: no per-column inflation)."""
    run = variant(fault={"files_per_batch": 8, "column_bytes": {}})
    files = day_files(run, DT)
    assert len(files) == 34_560
    assert {int(STREAM_NAME.fullmatch(f.name).group(1)) for f in files} == set(range(8))
    assert minutes(run) == pytest.approx(5.6, abs=0.05)
    assert minutes(run) < 1.03 * minutes(last_good)


def test_bigger_splits_are_not_a_fix(incident):
    """maxPartitionBytes=1g: a quarter of the tasks, each opening ~180 files; the files are the same, and the
    longer tasks make a longer last wave."""
    run = variant(conf={"spark.sql.files.maxPartitionBytes": "1g"})
    assert scan_stage(run).num_tasks == 4_743
    assert minutes(run) == pytest.approx(7.2, abs=0.05)
    assert minutes(run) > minutes(incident)


def test_a_smaller_open_cost_is_not_a_fix(incident):
    """openCostInBytes=1m: ~100 files per task instead of ~46, the same work per file."""
    run = variant(conf={"spark.sql.files.openCostInBytes": "1m"})
    assert 90 < 864_000 / scan_stage(run).num_tasks < 110
    assert minutes(run) == pytest.approx(minutes(incident), rel=0.01)
