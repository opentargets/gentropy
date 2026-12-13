"""Test of main SuSiE-inf functions."""

from __future__ import annotations

import numpy as np
import pyspark.sql.functions as f
import pytest

from gentropy.common.session import Session
from gentropy.dataset.credible_set import CredibleSet, CredibleSetVariant
from gentropy.dataset.summary_statistics import SummaryStatistics
from gentropy.method.susie_inf import SUSIE_inf
from gentropy.susie_finemapper import SusieFineMapperStep


class TestSUSIE_inf:
    """Test of SuSiE-inf main functions."""

    def test_SUSIE_inf_lbf_moments(
        self: TestSUSIE_inf, sample_data_for_susie_inf: list[np.ndarray]
    ) -> None:
        """Test of SuSiE-inf LBF method of moments."""
        ld = sample_data_for_susie_inf[0]
        z = sample_data_for_susie_inf[1]
        lbf_moments = sample_data_for_susie_inf[2]
        susie_output = SUSIE_inf.susie_inf(z=z, LD=ld, est_tausq=True, method="moments")
        lbf_calc = susie_output["lbf_variable"][:, 0]
        assert np.allclose(lbf_calc, lbf_moments), (
            "LBFs for method of moments are not equal"
        )

    def test_SUSIE_inf_lbf_mle(
        self: TestSUSIE_inf, sample_data_for_susie_inf: list[np.ndarray]
    ) -> None:
        """Test of SuSiE-inf LBF maximum likelihood estimation."""
        ld = sample_data_for_susie_inf[0]
        z = sample_data_for_susie_inf[1]
        lbf_mle = sample_data_for_susie_inf[3]
        susie_output = SUSIE_inf.susie_inf(z=z, LD=ld, est_tausq=True, method="MLE")
        lbf_calc = susie_output["lbf_variable"][:, 0]
        assert np.allclose(lbf_calc, lbf_mle, atol=1e-1), (
            "LBFs for maximum likelihood estimation are not equal"
        )

    def test_SUSIE_inf_lbf_uses_pi0_prior(self: TestSUSIE_inf) -> None:
        """Test that a variant with zero prior weight does not inflate the logBF."""
        eye_ld = np.eye(4)
        z_single = np.array([6.0, 0.0, 0.0, 0.0])
        pi0 = np.array([0.0, 1 / 3, 1 / 3, 1 / 3])
        out_excluded = SUSIE_inf.susie_inf(
            z=z_single, LD=eye_ld, L=1, pi0=pi0, est_tausq=False
        )
        assert out_excluded["PIP"][0, 0] == 0.0
        assert out_excluded["lbf"][0] <= 0.0

        out_scaled = SUSIE_inf.susie_inf(
            z=z_single, LD=eye_ld, L=1, pi0=pi0 * 10, est_tausq=False
        )
        np.testing.assert_allclose(out_scaled["lbf"], out_excluded["lbf"])

    @pytest.mark.parametrize(
        "pi0",
        [
            np.ones((4, 1)),
            np.ones(3),
            np.zeros(4),
            np.array([-1.0, 1.0, 1.0, 1.0]),
            np.array([np.nan, 1.0, 1.0, 1.0]),
            np.array([np.inf, 1.0, 1.0, 1.0]),
        ],
    )
    def test_SUSIE_inf_rejects_invalid_pi0(
        self: TestSUSIE_inf, pi0: np.ndarray
    ) -> None:
        """Test that invalid prior weights raise before iterating."""
        with pytest.raises(ValueError, match="pi0 must be a length-p vector"):
            SUSIE_inf.susie_inf(z=np.zeros(4), LD=np.eye(4), L=1, pi0=pi0)

    def test_SUSIE_inf_convert_to_credible_sets(
        self: TestSUSIE_inf,
        sample_data_for_susie_inf: list[np.ndarray],
        sample_summary_statistics: SummaryStatistics,
        session: Session,
    ) -> None:
        """Test of the conversion of SuSiE-inf output to credible sets."""
        ld = sample_data_for_susie_inf[0]
        z = sample_data_for_susie_inf[1]
        susie_output = SUSIE_inf.susie_inf(
            z=z,
            LD=ld,
            est_tausq=False,
        )
        gwas_df = sample_summary_statistics._df.withColumn(
            "z", f.col("beta") / f.col("standardError")
        ).filter(f.col("z").isNotNull())
        gwas_df = gwas_df.limit(21)

        result = SusieFineMapperStep.susie_inf_to_credible_sets(
            susie_output=susie_output,
            session=session,
            studyId="sample_id",
            variants=gwas_df.select("variantId", "z").toPandas(),
            cs_lbf_thr=2,
            ld_matrix=ld,
            n=100_000,
            lead_pval_threshold=None,
            purity_mean_r2_threshold=0,
            purity_min_r2_threshold=0,
            ld_min_r2=1,
            locusStart=1,
            locusEnd=2,
        )
        assert result is not None
        credible_sets, credible_set_variants = result
        assert isinstance(credible_sets, CredibleSet)
        assert isinstance(credible_set_variants, CredibleSetVariant)
