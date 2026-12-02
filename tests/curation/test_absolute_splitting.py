"""Absolute holdouts match across pure and scalable implementations."""

from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from cumar.config import ExecutionConfig, SplitConfig
from cumar.curation.splitting import split_records
from cumar.curation.splitting_duckdb import split_parquet_records
from cumar.io.readers import iter_curated_parquet
from cumar.io.writers import write_parquet_chunks
from tests.curation.test_splitting import _record


class AbsoluteSplitTests(unittest.TestCase):
    def test_exact_counts_determinism_scaffolds_and_parity(self):
        records = [_record(f"m{i}", f"s{i // 3}" if i < 30 else "") for i in range(40)]
        config = SplitConfig(
            counts={"test_scaffold": 4, "valid_random": 5, "test_random": 6}
        )
        pure = list(split_records(records, config, 42))
        self.assertEqual(
            Counter(r.split.value for r in pure),
            dict(train=23, valid_random=5, test_random=6, test_scaffold=6),
        )
        held = {
            r.bemis_murcko_scaffold for r in pure if r.split.value == "test_scaffold"
        }
        self.assertNotIn("", held)
        self.assertFalse(
            held
            & {
                r.bemis_murcko_scaffold
                for r in pure
                if r.split.value != "test_scaffold"
            }
        )
        expected = {r.molecule_id: r.split for r in pure}
        self.assertEqual(
            expected,
            {
                r.molecule_id: r.split
                for r in split_records(reversed(records), config, 42)
            },
        )
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_parquet_chunks(reversed(records), root / "in", chunk_size=7)
            stats = split_parquet_records(
                root / "in", root / "out", config, 42, ExecutionConfig(duckdb_threads=1)
            )
            self.assertEqual(stats["split.test_scaffold_overshoot"], 2)
            self.assertEqual(
                expected,
                {r.molecule_id: r.split for r in iter_curated_parquet(root / "out")},
            )

    def test_insufficient_and_invalid(self):
        records = [_record("a", ""), _record("b", "")]
        for config in (
            SplitConfig(counts={"test_scaffold": 1}),
            SplitConfig(counts={"valid_random": 3}),
            SplitConfig(counts={"test_random": -1}),
            SplitConfig(counts={"invalid": 1}),
            SplitConfig(train=0.5, counts={"valid_random": 1}),
        ):
            with self.assertRaises(ValueError):
                list(split_records(records, config, 42))
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_parquet_chunks(records, root / "in", chunk_size=7)
            for i, counts in enumerate(({"test_scaffold": 1}, {"valid_random": 3})):
                with self.assertRaises(ValueError):
                    split_parquet_records(
                        root / "in",
                        root / f"out{i}",
                        SplitConfig(counts=counts),
                        42,
                        ExecutionConfig(duckdb_threads=1),
                    )
