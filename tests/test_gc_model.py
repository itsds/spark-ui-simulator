"""The G1 occupancy model (`sparksim.model.g1`) and a UDF's static result cache (`sparksim.model.memo`) against
what real Spark 3.5.9 showed on JDK 17 (`reference/local/gc_pressure.txt`)."""

from __future__ import annotations

import math

import pytest

from sparksim.cost import calibration as cal
from sparksim.model import g1
from sparksim.model.memo import StaticCache

MiB = 1024 * 1024
GiB = 1024 * MiB


def test_region_size_and_humongous_pages():
    # the executors' gc,init lines: 2g -> 1 MiB regions; 16g -> 8 MiB; 24g -> 16 MiB
    assert [g1.region_size(h * GiB) // MiB for h in (2, 3, 16, 24, 64)] == [1, 2, 8, 16, 32]
    assert g1.humongous_bytes(64 * MiB, 8 * MiB) == 72 * MiB  # the 16-byte header takes a ninth region
    assert g1.humongous_bytes(3 * MiB, 8 * MiB) == 3 * MiB  # under half a region: an ordinary object
    assert [g1.parallel_gc_threads(n) for n in (4, 8, 32, 64)] == [4, 8, 23, 43]


def test_room_on_the_heap_changes_nothing():
    """Sweep B: GC stays low while the cache grows, as long as G1 keeps its usual eden."""
    p = g1.pressure(16 * GiB, 6 * GiB, 4 * 64 * MiB, 64 * MiB, 32, 4 * 560 * MiB / 1000)
    assert (p.young_factor, p.full_share, p.full_ms) == (1.0, 0.0, 0.0)
    assert p.eden == 16 * GiB * cal.G1_EDEN_USUAL_FRACTION


def test_the_cliff_of_part_c():
    """Part C, 2g executors with two task slots: a static map of 5,000,000 entries leaves G1 a shrunken eden and
    nothing else changes; at 5,500,000 an allocation fails every few seconds and two full GCs of the whole map
    follow (measured: GC 25-36 % of the probe's task time, full GCs of 1.5-1.8 s, every 8-10 s)."""
    def at(entries: int) -> g1.Pressure:
        return g1.pressure(2 * GiB, 0, 2 * 64 * MiB, 64 * MiB, 4, 2 * 820 * MiB / 1000,
                           entries * cal.GEO_CACHE_ENTRY_BYTES, entries * cal.GEO_CACHE_ENTRY_OBJECTS)
    below, over = at(5_000_000), at(5_500_000)
    assert below.full_share == 0.0 and below.young_factor > 1.0
    assert 0.2 < over.full_share < 0.4
    assert 1_000 < over.full_ms < 2_000 and 5_000 < over.interval_ms < 10_000
    # the full GC's cost is the map's objects, not its bytes: the same bytes as byte arrays compact ~25x faster
    as_arrays = g1.pressure(2 * GiB, 5_500_000 * cal.GEO_CACHE_ENTRY_BYTES, 2 * 64 * MiB, 64 * MiB, 4,
                            2 * 820 * MiB / 1000)
    assert as_arrays.full_share > 0 and over.full_ms > 4 * as_arrays.full_ms


def test_static_cache_entries():
    c = StaticCache(1_000_000, 0.0, 300, 10, 2_000.0, 90.0, 300.0)
    assert c.entries(0) == 0.0
    assert c.entries(1_000_000) == pytest.approx(1_000_000 * (1 - math.exp(-1)))
    assert c.entries(50_000_000) == pytest.approx(1_000_000, rel=1e-9)  # every value seen
    skewed = StaticCache(1_000_000, 1.2, 300, 10, 2_000.0, 90.0, 300.0)
    # frequent values come early and rare ones keep arriving: fewer entries for the same rows, still growing
    assert skewed.entries(1_000_000) < c.entries(1_000_000)
    assert skewed.entries(10_000_000) < skewed.entries(20_000_000) < 1_000_000
    assert skewed.heap(2_000_000) == (skewed.entries(2_000_000) * 300, skewed.entries(2_000_000) * 10)


def test_static_cache_work_per_row():
    c = StaticCache(112_000_000, 1.2, 299, 10, 2_000.0, 90.0, 300.0)
    first = c.ns_per_row(0, 1_000_000)
    later = c.ns_per_row(100_000_000, 1_000_000)
    assert 90.0 < later < first < 90.0 + 2_300.0  # more hits as the map fills: the scan gets faster
    bounded = StaticCache(1_000, 0.0, 300, 10, 2_000.0, 90.0, 300.0, max_entries=500)
    assert bounded.entries(10_000) == 500
    with pytest.raises(NotImplementedError, match="bounded cache"):
        bounded.ns_per_row(0, 10_000)
