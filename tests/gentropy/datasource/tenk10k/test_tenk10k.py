"""Tests for the TenK10K single-cell eQTL ingestion."""

from __future__ import annotations

from pathlib import Path

import pyspark.sql.functions as f
import pytest

from gentropy.common.session import Session
from gentropy.dataset.credible_set import CredibleSet, CredibleSetVariant
from gentropy.dataset.study_index import StudyIndex
from gentropy.datasource.tenk10k.finemapping import TenK10KFinemapping
from gentropy.datasource.tenk10k.study_index import TenK10KStudyIndex
from gentropy.tenk10k_ingestion import TenK10KIngestionStep

# Credible sets taken from the eQTL Catalogue conversion, in its column types:
# - QTD001287 (CD14_Mono, 1,892 donors):
#   - ENSG00000005700_L1: 3 members, PIPs summing to 0.989;
#   - ENSG00000291075_L1 and _L2: 1 member each;
#   - ENSG00000166825_L8: 2 members, PIPs 1.0 and 0.734, summing to 1.734;
#   - ENSG00000188037_L1: lead p-value 0.0036.
# - QTD001283 (ASDC, 751 donors):
#   - ENSG00000101049_L1: 2 members with the same PIP;
#   - ENSG00000143546_L6: lead p-value 0.18.
# The metadata also lists QTD001284, which has no credible sets.
DATA = "tests/gentropy/data_samples/tenk10k"
CREDIBLE_SETS = f"{DATA}/QTD*.credible_sets.parquet"
METADATA = f"{DATA}/dataset_metadata.tsv"
# Study ids are lowercase, as for the eQTL Catalogue.
CD14_MONO = "qts000064_qtd001287_tenk10k_phase1_ge_cd14_mono"


@pytest.fixture()
def tenk10k(session: Session) -> tuple[CredibleSet, CredibleSetVariant, StudyIndex]:
    """Credible sets, variants and study index with a lead p-value threshold of 1e-3."""
    credible_sets, variants, members = TenK10KFinemapping.from_source(
        session, CREDIBLE_SETS, METADATA, lead_pvalue_threshold=1e-3
    )
    return (
        credible_sets,
        variants,
        TenK10KStudyIndex.from_members(members, credible_sets),
    )


class TestCredibleSets:
    """TenK10K credible sets."""

    def test_lead_filter(
        self, tenk10k: tuple[CredibleSet, CredibleSetVariant, StudyIndex]
    ) -> None:
        """The two credible sets with a weak lead are dropped, with their variants."""
        credible_sets, variants, _ = tenk10k
        assert sorted(
            r.studyId for r in credible_sets.df.select("studyId").collect()
        ) == [
            "qts000064_qtd001283_tenk10k_phase1_ge_asdc_ensg00000101049",
            f"{CD14_MONO}_ensg00000005700",
            f"{CD14_MONO}_ensg00000166825",
            f"{CD14_MONO}_ensg00000291075",
            f"{CD14_MONO}_ensg00000291075",
        ]
        assert variants.df.count() == 9
        assert (
            variants.df.join(
                credible_sets.df.select(f.col("id").alias("credibleSetId")),
                on="credibleSetId",
                how="left_anti",
            ).count()
            == 0
        )

    def test_without_filter(self, session: Session) -> None:
        """Without a threshold, every credible set is kept."""
        credible_sets, variants, _ = TenK10KFinemapping.from_source(
            session, CREDIBLE_SETS, METADATA
        )
        assert credible_sets.df.count() == 7
        assert variants.df.count() == 12

    def test_posterior_probability(
        self, tenk10k: tuple[CredibleSet, CredibleSetVariant, StudyIndex]
    ) -> None:
        """PIPs summing to at most 1 are kept; those summing to more are scaled to sum to 1."""
        credible_sets, variants, _ = tenk10k
        pp = {
            r.variantId: r.posteriorProbability
            for r in variants.df.join(
                credible_sets.df.select(f.col("id").alias("credibleSetId"), "studyId"),
                on="credibleSetId",
            )
            .filter(
                f.col("studyId").isin(
                    f"{CD14_MONO}_ensg00000005700", f"{CD14_MONO}_ensg00000166825"
                )
            )
            .collect()
        }
        assert pp["6_82245018_G_A"] == pytest.approx(0.564584)
        assert pp["6_82345137_G_A"] == pytest.approx(0.069617)
        assert pp["15_89817821_C_T"] == pytest.approx(1.0 / 1.73363, rel=1e-5)
        assert pp["15_89812770_C_T"] == pytest.approx(0.73363 / 1.73363, rel=1e-5)

    def test_credible_set_columns(
        self, tenk10k: tuple[CredibleSet, CredibleSetVariant, StudyIndex]
    ) -> None:
        """Lead, locus, method and the statistics the source lacks."""
        credible_sets, _, _ = tenk10k
        row = credible_sets.df.filter(
            f.col("studyId") == f"{CD14_MONO}_ensg00000166825"
        ).first()
        assert row is not None
        assert row.leadVariantId == "15_89817821_C_T"
        assert (row.chromosome, row.locusStart, row.locusEnd) == (
            "15",
            89684915,
            89915097,
        )
        assert row.studyType == "sceqtl"
        assert row.fineMappingMethod == "SuSiE"
        assert row.logBayesFactor is None
        assert row.purityMinR2 is None
        # Equal PIPs: the lead is the smaller variant id.
        tie = credible_sets.df.filter(
            f.col("studyId").endswith("asdc_ensg00000101049")
        ).first()
        assert tie is not None
        assert tie.leadVariantId == "20_43590365_T_A"

    def test_variant_columns(
        self, tenk10k: tuple[CredibleSet, CredibleSetVariant, StudyIndex]
    ) -> None:
        """Marginal statistics as reported, allele frequency from the allele count, no Bayes factor."""
        _, variants, _ = tenk10k
        row = variants.df.filter(f.col("variantId") == "6_82245018_G_A").first()
        assert row is not None
        # 3.69959e-8, the mantissa rounded to 3 decimals:
        assert (row.pValueMantissa, row.pValueExponent) == (pytest.approx(3.7), -8)
        assert row.reportedBeta is not None
        assert row.reportedStandardError is not None
        assert row.effectAlleleFrequency == pytest.approx(226 / (2 * 1892))
        assert row.logBayesFactor is None
        assert row.conditionalBeta is None


def test_variant_id_from_position(session: Session, tmp_path: Path) -> None:
    """The variant id comes from the position, not the `variant` string, which can be in scientific notation."""
    pd = pytest.importorskip("pandas")
    path = tmp_path / "QTD001300.credible_sets.parquet"
    pd.DataFrame(
        {
            "molecular_trait_id": ["ENSG1"],
            "gene_id": ["ENSG1"],
            "region": ["chr16:30900000-31100000"],
            "chromosome": ["16"],
            "position": [31000000.0],
            "ref": ["C"],
            "alt": ["CT"],
            "variant": ["chr16_3.1e+07_C_CT"],
            "pvalue": [1e-10],
            "beta": [0.1],
            "se": [0.01],
            "ac": [100.0],
            "pip": [1.0],
            "cs_id": ["ENSG1_L1"],
        }
    ).to_parquet(path)
    members = TenK10KFinemapping.members(
        TenK10KFinemapping.read_credible_sets(session, str(path)),
        session.spark.createDataFrame(
            [
                (
                    "QTS000064",
                    "QTD001300",
                    "TenK10K_phase1",
                    "dnT",
                    "CL_0002489",
                    "naive",
                    1737,
                    "ge",
                    "42951973",
                    "single-cell",
                )
            ],
            "study_id string, dataset_id string, study_label string, sample_group string, tissue_id string, "
            "condition_label string, sample_size int, quant_method string, pmid string, study_type string",
        ),
    )
    assert [r.variantId for r in members.collect()] == ["16_31000000_C_CT"]


class TestStudyIndex:
    """TenK10K study index."""

    def test_studies(
        self, tenk10k: tuple[CredibleSet, CredibleSetVariant, StudyIndex]
    ) -> None:
        """One study per cell type and gene with credible sets, with its dataset's metadata."""
        _, _, study_index = tenk10k
        assert study_index.df.count() == 4
        row = study_index.df.filter(
            f.col("studyId") == f"{CD14_MONO}_ensg00000005700"
        ).first()
        assert row is not None
        assert row.projectId == "TenK10K_phase1"
        assert row.studyType == "sceqtl"
        assert row.geneId == "ENSG00000005700"
        assert row.traitFromSource == "ENSG00000005700"
        assert row.biosampleFromSourceId == "CL_0000860"
        assert row.nSamples == 1892
        assert row.pubmedId == "42951973"
        assert row.condition == "naive"
        assert row.hasSumstats is False


def test_step(session: Session, tmp_path: Path) -> None:
    """The step writes the three datasets, which validate against their schemas."""
    TenK10KIngestionStep(
        session,
        credible_set_path=CREDIBLE_SETS,
        dataset_metadata_path=METADATA,
        study_index_output_path=str(tmp_path / "study_index"),
        credible_set_output_path=str(tmp_path / "credible_set"),
        credible_set_variant_output_path=str(tmp_path / "credible_set_variant"),
    )
    assert (
        StudyIndex.from_parquet(session, str(tmp_path / "study_index")).df.count() == 4
    )
    assert (
        CredibleSet.from_parquet(session, str(tmp_path / "credible_set")).df.count()
        == 5
    )
    assert (
        CredibleSetVariant.from_parquet(
            session, str(tmp_path / "credible_set_variant")
        ).df.count()
        == 9
    )
