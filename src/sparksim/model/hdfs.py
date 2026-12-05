"""HDFS as Spark sees it: files, blocks and the DataNodes holding each replica.

Block placement follows `BlockPlacementPolicyDefault` with rack awareness:
the first replica on the writer's node (when the writer is a DataNode, as
Spark executors on a YARN cluster are), the second on a node in another
rack, the third on another node of the second replica's rack. Files a
scenario's job writes therefore have a replica on the executor host that wrote
them, and later scans of them get NODE_LOCAL preferences on those hosts.

A directory holds at most `dfs.namenode.fs-limits.max-directory-items` entries (1,048,576 in Hadoop 3.3.6's
hdfs-default.xml): the NameNode refuses the next create with MaxDirectoryItemsExceededException.
"""

from __future__ import annotations

import math
import random
import uuid
from collections.abc import Sequence
from dataclasses import dataclass, field

from .cluster import Cluster

MiB = 1024 * 1024
MAX_DIRECTORY_ITEMS = 1_048_576  # dfs.namenode.fs-limits.max-directory-items (hdfs-default.xml, 3.3.6)


@dataclass(frozen=True, slots=True)
class Block:
    offset: int
    length: int
    hosts: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class RowGroup:
    """A Parquet row group: Spark's reader assigns it to the split that contains its midpoint."""

    offset: int
    length: int
    rows: int

    @property
    def midpoint(self) -> int:
        return self.offset + self.length // 2


@dataclass(frozen=True, slots=True)
class HdfsFile:
    path: str
    size: int
    rows: int
    blocks: tuple[Block, ...]
    row_groups: tuple[RowGroup, ...] = ()
    # Written by a task that read one hash-partition range of a shuffle on this key: the file holds every row
    # of a `key_fraction` share of the key's values, and no other file does.
    clustered_on: str | None = None
    key_fraction: float = 0.0
    # Parquet footer length, where the writer's files were described with it (0: not described; a scan then
    # reads PARQUET_FOOTER_READ bytes of footer, the estimate for files of hundreds of MB)
    footer: int = 0

    @property
    def name(self) -> str:
        return self.path.rsplit("/", 1)[-1]


@dataclass
class Hdfs:
    cluster: Cluster
    rng: random.Random
    block_size: int = 128 * MiB  # dfs.blocksize
    replication: int = 3  # dfs.replication
    dirs: dict[str, list[HdfsFile]] = field(default_factory=dict)

    def replicas(self, writer: str | None) -> tuple[str, ...]:
        hosts = self.cluster.hosts
        first = writer if writer is not None else self.rng.choice(hosts).name
        rack1 = self.cluster.rack_of(first)
        other_racks = [r for r in self.cluster.racks if r != rack1]
        rack2 = self.rng.choice(other_racks)
        second, third = self.rng.sample(self.cluster.by_rack[rack2], 2)
        return (first, second.name, third.name)[: self.replication]

    def write(self, path: str, size: int, rows: int, writer: str | None, row_group_bytes: int = 0,
              clustered: tuple[str, float] | None = None) -> HdfsFile:
        blocks = []
        off = 0
        while off < size:
            n = min(self.block_size, size - off)
            blocks.append(Block(off, n, self.replicas(writer)))
            off += n
        groups = self.row_groups(size, rows, row_group_bytes) if row_group_bytes else ()
        f = HdfsFile(path, size, rows, tuple(blocks), groups, *(clustered or (None, 0.0)))
        self._add(f)
        return f

    def _add(self, f: HdfsFile) -> None:
        directory = f.path.rsplit("/", 1)[0]
        files = self.dirs.setdefault(directory, [])
        if len(files) >= MAX_DIRECTORY_ITEMS:
            raise ValueError(f"{directory}: the NameNode refuses a create in a directory of {MAX_DIRECTORY_ITEMS:,} "
                             "items (dfs.namenode.fs-limits.max-directory-items, MaxDirectoryItemsExceededException)")
        files.append(f)

    def row_groups(self, size: int, rows: int, target: int) -> tuple[RowGroup, ...]:
        """Row groups of a Parquet file: the writer flushes when its buffer reaches parquet.block.size, so
        compressed groups vary around `target`; the footer (~64 KiB) sits after the last one."""
        footer = min(64 * 1024, size // 50)
        data = size - footer
        lengths = []
        left = data
        while left > 0:
            n = int(target * math.exp(self.rng.gauss(0.0, 0.08)))
            if left - n < target * 0.15:  # the last group takes the tail
                n = left
            lengths.append(n)
            left -= n
        out, off, rows_left = [], 0, rows
        for i, n in enumerate(lengths):
            r = rows_left if i == len(lengths) - 1 else round(rows * n / data)
            r = min(r, rows_left)
            out.append(RowGroup(off, n, r))
            off += n
            rows_left -= r
        return tuple(out)

    def create_streaming_dataset(self, directory: str, rows: int, bytes_per_row: float, batches: int,
                                 files_per_batch: int, hourly_traffic: Sequence[float], footer_bytes: int,
                                 names: random.Random, rng: random.Random | None = None) -> list[HdfsFile]:
        """A day of a table that a Structured Streaming file sink appends to: `batches` micro-batches spread over
        the day, each adding `files_per_batch` files (one per partition of the query's last shuffle, which hash
        partitions the batch's rows evenly). A micro-batch holds what arrived since the one before: its share of
        the day follows the traffic of its hour (`hourly_traffic`, 24 shares) with a little noise. Every file is
        one row group (far below parquet.block.size) and one HDFS block, written by the sink's executors (random
        nodes); its name is the sink's (ManifestFileCommitProtocol): `part-<partition>-<random UUID>.c000`
        (checked on 3.5.9, `reference/local/small_files.txt`)."""
        saved = self.rng
        if rng is not None:
            self.rng = rng
        try:
            r = self.rng
            vol = [hourly_traffic[b * 24 // batches] * math.exp(r.gauss(0.0, 0.08)) for b in range(batches)]
            total = sum(vol)
            out = []
            for v in vol:
                per_file = rows * v / total / files_per_batch
                for split in range(files_per_batch):
                    n = max(1, round(per_file * (1.0 + r.gauss(0.0, 0.02))))
                    data = round(n * bytes_per_row)
                    footer = round(footer_bytes * (1.0 + r.gauss(0.0, 0.01)))
                    size = data + footer
                    assert size <= self.block_size, "a micro-batch file is far smaller than an HDFS block"
                    name = f"part-{split:05d}-{uuid.UUID(int=names.getrandbits(128), version=4)}.c000.snappy.parquet"
                    f = HdfsFile(f"{directory}/{name}", size, n, (Block(0, size, self.replicas(None)),),
                                 (RowGroup(0, data, n),), footer=footer)
                    self._add(f)
                    out.append(f)
        finally:
            self.rng = saved
        return out

    def listdir(self, directory: str) -> list[HdfsFile]:
        return sorted(self.dirs.get(directory, []), key=lambda f: f.path)

    def partition_dirs(self, root: str) -> list[str]:
        """The `column=value` directories directly below `root` (a partitioned table's partitions)."""
        prefix = root.rstrip("/") + "/"
        return sorted(d for d in self.dirs
                      if d.startswith(prefix) and "/" not in d[len(prefix):] and "=" in d[len(prefix):])

    def list_tree(self, root: str) -> list[HdfsFile]:
        """Every file under `root`: its own and its partition directories' (InMemoryFileIndex's leaf files)."""
        return self.listdir(root) + [f for d in self.partition_dirs(root) for f in self.listdir(d)]

    def create_dataset(self, directory: str, files: int, mean_bytes: float, sigma: float, bytes_per_row: float,
                       name_fn, row_group_bytes: int = 96 * MiB, rng: random.Random | None = None) -> list[HdfsFile]:
        """An existing table written earlier by jobs we don't simulate (writers on random cluster nodes).
        `rng`: draw this directory's sizes and placement from its own stream instead of the file system's."""
        saved = self.rng
        if rng is not None:
            self.rng = rng
        try:
            mu = math.log(mean_bytes) - sigma * sigma / 2
            out = []
            for i in range(files):
                size = max(1 * MiB, int(math.exp(self.rng.gauss(mu, sigma))))
                rows = max(1, round(size / bytes_per_row))
                out.append(self.write(f"{directory}/{name_fn(i)}", size, rows, writer=None,
                                      row_group_bytes=row_group_bytes))
        finally:
            self.rng = saved
        return out
