"""Tests for LDSC genetic correlation estimation."""

from __future__ import annotations

from typing import Any

import numpy as np
import pytest

from gentropy.method.ldsc import run_ldsc_rg_from_arrays
from gentropy.method.ldsc.regression import GeneticCov


@pytest.fixture
def synthetic_rg_data() -> dict[str, Any]:
    """Generate two correlated traits with known rg ~ 0.5."""
    rng = np.random.default_rng(99)
    n = 3000
    M = 1_000_000.0
    h2_1 = 0.4
    h2_2 = 0.3
    rg_true = 0.5

    ld = rng.uniform(1.0, 20.0, size=n)
    N1 = np.full(n, 50_000.0)
    N2 = np.full(n, 40_000.0)

    # Genetic component
    g1 = rng.normal(scale=np.sqrt(h2_1 * ld / M), size=n)
    g2 = rg_true * g1 + rng.normal(
        scale=np.sqrt(h2_2 * ld / M * (1 - rg_true**2)), size=n
    )

    # Z scores: genetic + noise
    z1 = np.sqrt(N1) * g1 + rng.normal(size=n)
    z2 = np.sqrt(N2) * g2 + rng.normal(size=n)

    w_ld = ld.copy()

    return {
        "z1": z1,
        "N1": N1,
        "z2": z2,
        "N2": N2,
        "ld": ld,
        "w_ld": w_ld,
        "M": M,
        "rg_true": rg_true,
        "h2_1_true": h2_1,
        "h2_2_true": h2_2,
    }


class TestRunLdscRg:
    """Tests for the run_ldsc_rg_from_arrays convenience wrapper."""

    def test_returns_required_keys(self, synthetic_rg_data: dict[str, Any]) -> None:
        """Check that the wrapper returns all expected output keys."""
        d = synthetic_rg_data
        out = run_ldsc_rg_from_arrays(
            z1=d["z1"],
            N1=d["N1"],
            z2=d["z2"],
            N2=d["N2"],
            ld=d["ld"],
            w_ld=d["w_ld"],
            M_ldsc_scalar=d["M"],
            n_blocks=50,
        )
        for key in (
            "rg",
            "rg_se",
            "gcov",
            "gcov_se",
            "h2_1",
            "h2_2",
            "intercept",
            "n_snps",
        ):
            assert key in out

    def test_rg_is_finite(self, synthetic_rg_data: dict[str, Any]) -> None:
        """Check that rg and rg_se are finite and rg is bounded to [-1, 1]."""
        d = synthetic_rg_data
        out = run_ldsc_rg_from_arrays(
            z1=d["z1"],
            N1=d["N1"],
            z2=d["z2"],
            N2=d["N2"],
            ld=d["ld"],
            w_ld=d["w_ld"],
            M_ldsc_scalar=d["M"],
            n_blocks=50,
        )
        assert np.isfinite(out["rg"])
        assert np.isfinite(out["rg_se"])
        assert -1.0 <= out["rg"] <= 1.0

    def test_rg_positive_for_correlated_traits(
        self, synthetic_rg_data: dict[str, Any]
    ) -> None:
        """Check that rg is positive when traits are positively correlated."""
        d = synthetic_rg_data
        out = run_ldsc_rg_from_arrays(
            z1=d["z1"],
            N1=d["N1"],
            z2=d["z2"],
            N2=d["N2"],
            ld=d["ld"],
            w_ld=d["w_ld"],
            M_ldsc_scalar=d["M"],
            n_blocks=50,
        )
        assert out["rg"] > 0

    def test_raises_on_non_1d_input(self, synthetic_rg_data: dict[str, Any]) -> None:
        """Check that the wrapper raises ValueError for non-1D input arrays."""
        d = synthetic_rg_data
        with pytest.raises(ValueError, match="1D"):
            run_ldsc_rg_from_arrays(
                z1=d["z1"].reshape(1, -1),
                N1=d["N1"],
                z2=d["z2"],
                N2=d["N2"],
                ld=d["ld"],
                w_ld=d["w_ld"],
                M_ldsc_scalar=d["M"],
            )


class TestRgUnequalSampleSize:
    """rg must not depend on the ratio of the two sample sizes."""

    @staticmethod
    def _simulate(n1: float, n2: float) -> dict[str, Any]:
        """Simulate z-scores for two traits with true rg 0.4 and no sample overlap.

        Args:
            n1 (float): Sample size of trait 1.
            n2 (float): Sample size of trait 2.

        Returns:
            dict[str, Any]: Inputs for run_ldsc_rg_from_arrays.
        """
        rng = np.random.default_rng(1)
        m = 200_000
        h2 = 0.4
        gcov = 0.4 * h2
        ld = rng.gamma(2.0, 30.0, m) + 1.0
        var1 = n1 * h2 * ld / m + 1.0
        var2 = n2 * h2 * ld / m + 1.0
        cov = np.sqrt(n1 * n2) * gcov * ld / m
        a = rng.standard_normal(m)
        b = rng.standard_normal(m)
        z1 = np.sqrt(var1) * a
        z2 = cov / np.sqrt(var1) * a + np.sqrt(var2 - cov**2 / var1) * b
        return {
            "z1": z1,
            "N1": np.full(m, n1),
            "z2": z2,
            "N2": np.full(m, n2),
            "ld": ld,
            "w_ld": 1.0 / ld,
            "M_ldsc_scalar": float(m),
        }

    def test_rg_recovered_when_sample_sizes_differ(self) -> None:
        """Check rg is close to the truth when N2 is 5.4 times N1, in both orders."""
        d = self._simulate(50_000.0, 270_000.0)
        out = run_ldsc_rg_from_arrays(**d)
        swapped = run_ldsc_rg_from_arrays(
            z1=d["z2"],
            N1=d["N2"],
            z2=d["z1"],
            N2=d["N1"],
            ld=d["ld"],
            w_ld=d["w_ld"],
            M_ldsc_scalar=d["M_ldsc_scalar"],
        )
        assert out["rg"] == pytest.approx(0.4, abs=0.1)
        assert out["rg"] == pytest.approx(swapped["rg"], rel=1e-6)


class TestGeneticCovWeights:
    """Tests for the GeneticCov.weights class method."""

    def test_weights_are_positive_finite(self) -> None:
        """Check that GeneticCov.weights returns positive finite values."""
        rng = np.random.default_rng(7)
        n = 200
        ld = rng.uniform(1.0, 20.0, size=(n, 1))
        w_ld = rng.uniform(1.0, 20.0, size=(n, 1))
        N1 = np.full((n, 1), 50_000.0)
        N2 = np.full((n, 1), 40_000.0)
        w = GeneticCov.weights(ld, w_ld, N1, N2, 1_000_000.0, 0.4, 0.3, 0.0)
        assert w.shape == (n, 1)
        assert np.all(np.isfinite(w))
        assert np.all(w > 0)
