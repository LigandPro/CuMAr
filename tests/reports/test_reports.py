from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from cumar.reports.counts import (
    count_by_primary_source,
    count_by_reason,
    count_by_source,
    count_by_split,
    count_by_status,
    summarize_rejection_reason_counts,
    summarize_rejections,
)
from cumar.io.writers import write_parquet_chunks
from cumar.reports.distributions import (
    summarize_descriptor_distributions,
    summarize_descriptor_distributions_parquet,
)
from cumar.reports.html import write_html_report
from cumar.reports.markdown import build_time_report, write_markdown_report
from cumar.reports.scaffolds import (
    summarize_scaffold_diversity,
    summarize_scaffold_diversity_parquet,
)
from cumar.schemas import (
    CuratedMoleculeRecord,
    RecordStatus,
    SplitName,
    StandardizedMoleculeRecord,
)


def _standardized(
    source: str,
    status: RecordStatus,
    reason: str | None = None,
) -> StandardizedMoleculeRecord:
    return StandardizedMoleculeRecord(
        source=source,
        source_original_id=f"{source}:1",
        raw_smiles="CCO",
        standardized_smiles="CCO",
        canonical_smiles="CCO",
        inchi="InChI=1S/C2H6O",
        inchikey="LFQSCWFLJHTTHZ-UHFFFAOYSA-N",
        inchikey_first_block="LFQSCWFLJHTTHZ",
        standardization_status=status,
        standardization_reason=reason,
    )


def _curated(
    molecule_id: str,
    scaffold: str,
    split: SplitName | None = None,
    status: RecordStatus = RecordStatus.ACCEPTED,
    reason: str | None = None,
) -> CuratedMoleculeRecord:
    return CuratedMoleculeRecord(
        molecule_id=molecule_id,
        source_membership=("pubchem",),
        primary_source="pubchem",
        canonical_smiles="CCO",
        inchikey=molecule_id,
        bemis_murcko_scaffold=scaffold,
        generic_scaffold=scaffold,
        source="pubchem",
        descriptors={"molecular_weight": 46.0, "has_pains": False},
        filter_status=status,
        filter_reason=reason,
        split=split,
    )


class ReportTests(unittest.TestCase):
    def test_count_helpers(self) -> None:
        standardized = [
            _standardized("pubchem", RecordStatus.ACCEPTED),
            _standardized("moses", RecordStatus.FAILED, "parse_failure"),
        ]
        curated = [_curated("m1", "c1", SplitName.TRAIN)]

        self.assertEqual(count_by_source(standardized), {"moses": 1, "pubchem": 1})
        self.assertEqual(count_by_status(standardized), {"accepted": 1, "failed": 1})
        self.assertEqual(count_by_reason(standardized), {"parse_failure": 1})
        self.assertEqual(count_by_primary_source(curated), {"pubchem": 1})
        self.assertEqual(count_by_split(curated), {"train": 1})

    def test_rejection_summary_breaks_down_categories_and_elements(self) -> None:
        rejected = [
            _curated(
                "m1",
                "c1",
                status=RecordStatus.REJECTED,
                reason="disallowed_elements:Na,Fe",
            ),
            _curated(
                "m2",
                "c1",
                status=RecordStatus.REJECTED,
                reason="disallowed_elements:Na",
            ),
            _curated(
                "m3",
                "c2",
                status=RecordStatus.REJECTED,
                reason="molecular_weight_out_of_range",
            ),
            _curated(
                "m4",
                "c2",
                status=RecordStatus.REJECTED,
                reason="reactive_alert",
            ),
        ]

        summary = summarize_rejections(rejected)

        self.assertEqual(summary["total_rejected"], 4)
        self.assertEqual(summary["by_category"]["allowed_element_filter"], 2)
        self.assertEqual(summary["by_category"]["descriptor_filter"], 1)
        self.assertEqual(summary["by_category"]["structural_alert_filter"], 1)
        self.assertEqual(
            summary["allowed_element_filter"]["disallowed_elements"],
            {"Fe": 1, "Na": 2},
        )
        self.assertEqual(summary["descriptor_filters"], {"molecular_weight": 1})
        self.assertEqual(summary["structural_alert_filters"], {"reactive_alert": 1})

    def test_rejection_summary_accepts_precounted_reasons(self) -> None:
        summary = summarize_rejection_reason_counts({
            "disallowed_elements:Na": 2,
            "reactive_alert": 1,
        })

        self.assertEqual(summary["total_rejected"], 3)
        self.assertEqual(
            summary["allowed_element_filter"]["disallowed_elements"],
            {"Na": 2},
        )
        self.assertEqual(summary["structural_alert_filters"], {"reactive_alert": 1})

    def test_descriptor_and_scaffold_summaries(self) -> None:
        records = [
            _curated("m1", "c1"),
            _curated("m2", "c1"),
            _curated("m3", "c2"),
        ]

        descriptor_summary = summarize_descriptor_distributions(records)
        scaffold_summary = summarize_scaffold_diversity(records)

        self.assertEqual(descriptor_summary["molecular_weight"]["count"], 3)
        self.assertEqual(scaffold_summary["unique_scaffolds"], 2)
        self.assertEqual(scaffold_summary["top_10_scaffolds"][0]["scaffold"], "c1")

    def test_descriptor_summary_uses_bounded_sample_for_large_inputs(self) -> None:
        records = [_curated(f"m{index}", f"c{index}") for index in range(5)]

        descriptor_summary = summarize_descriptor_distributions(records, sample_limit=2)

        molecular_weight = descriptor_summary["molecular_weight"]
        self.assertEqual(molecular_weight["count"], 5)
        self.assertEqual(molecular_weight["sample_size"], 2)
        self.assertEqual(molecular_weight["quantile_method"], "reservoir_sample")

    def test_parquet_descriptor_and_scaffold_summaries(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            path = root / "curated.parquet"
            records = [
                _curated("m1", "c1"),
                _curated("m2", "c1"),
                _curated("m3", "c2"),
            ]
            write_parquet_chunks(records, path, chunk_size=2)

            descriptor_summary = summarize_descriptor_distributions_parquet(
                path,
                sample_limit=2,
            )
            scaffold_summary = summarize_scaffold_diversity_parquet(
                path,
                mode="quick",
            )

        self.assertEqual(descriptor_summary["molecular_weight"]["count"], 3)
        self.assertEqual(scaffold_summary["molecule_count"], 3)
        self.assertEqual(scaffold_summary["top_10_scaffolds"][0]["scaffold"], "c1")

    def test_report_writers(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            markdown = write_markdown_report({"a": {"b": 1}}, root / "report.md")
            html = write_html_report(
                {
                    "a": {"b": 1},
                    "time_report": {
                        "total_wall_time": "00:00:03",
                        "total_wall_time_seconds": 3.0,
                        "stages": [
                            {
                                "stage": "ingest",
                                "wall_time": "00:00:03",
                                "wall_time_seconds": 3.0,
                            }
                        ],
                    },
                },
                root / "report.html",
            )

            markdown_text = markdown.read_text(encoding="utf-8")
            html_text = html.read_text(encoding="utf-8")

        self.assertIn("# CuMAr Pipeline Report", markdown_text)
        self.assertIn("<html", html_text)
        self.assertIn("Wall Time", html_text)
        self.assertIn("00:00:03", html_text)
        self.assertIn("Pipeline Stages", html_text)
        self.assertIn("Rejection Statistics", html_text)

    def test_build_time_report_summarizes_stage_telemetry(self) -> None:
        report = build_time_report(
            {
                "standardize": {
                    "metrics": {
                        "telemetry": {
                            "wall_time_seconds": 62.4,
                            "throughput_records": 1000,
                            "records_per_second": 16.025,
                        }
                    }
                },
                "ingest": {
                    "metrics": {
                        "resumed": True,
                        "telemetry": {
                            "wall_time_seconds": 1.0,
                            "throughput_records": 0,
                        },
                    }
                },
                "unknown": {
                    "metrics": {
                        "telemetry": {
                            "wall_time_seconds": 3600.0,
                        }
                    }
                },
            }
        )

        self.assertEqual(report["total_wall_time"], "01:01:03")
        self.assertEqual(report["total_wall_time_seconds"], 3663.4)
        self.assertEqual(
            [row["stage"] for row in report["stages"]],
            ["ingest", "standardize", "unknown"],
        )
        self.assertEqual(report["stages"][0]["wall_time"], "00:00:01")
        self.assertTrue(report["stages"][0]["resumed"])
        self.assertEqual(report["stages"][1]["throughput_records"], 1000)
        self.assertEqual(report["stages"][1]["records_per_second"], 16.025)


if __name__ == "__main__":
    unittest.main()
