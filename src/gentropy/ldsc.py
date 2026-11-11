"""Step to calculate SNP-heritability using LDSC from summary statistics."""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

import numpy as np
import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from gentropy.common.session import Session
from gentropy.method.ldsc_h2 import run_ldsc_h2_from_arrays


class HeritabilityEstimateStep:
    """Step to calculate SNP-heritability using LDSC from summary statistics."""

    def __init__(
        self,
        session: Session,
        summary_statistics_input_path: str,
        study_index_input_path: str,
        ldscore_base_path: str,
        heritability_output_path: str,
        ldscore_template: str = "gnomad_r2.1.1_{ancestry}_hg38.csv.gz",
        twostep: float = 30.0,
        n_blocks: int = 200,
        intercept: float | None = None,
        max_rows_for_collection: int = 15_000_000,
        min_samples: int = 10_000,
        m_ldsc_override: float | None = None,
    ) -> None:
        """Initialise the LDSC heritability estimation step.

        Args:
            session (Session): Gentropy session object.
            summary_statistics_input_path (str): Path to summary statistics parquet.
            study_index_input_path (str): Path to study index parquet.
            ldscore_base_path (str): Base directory for LD score files.
            heritability_output_path (str): Path to write heritability results.
            ldscore_template (str): LD score file template with "{ancestry}" placeholder.
            twostep (float): LDSC twostep parameter.
            n_blocks (int): Number of jackknife blocks.
            intercept (float | None): Optional fixed intercept.
            max_rows_for_collection (int): Maximum allowed joined SNP row count before collection.
            min_samples (int): Minimum allowed sample size for running LDSC.
            m_ldsc_override (float | None): If set, use this value as M_ldsc instead of counting
                SNPs in the LD score file. Use this when supplying a HapMap3-filtered LD score
                file but want to scale heritability to the full reference panel SNP count.
        """
        self.session = session
        self.summary_statistics_input_path = summary_statistics_input_path
        self.study_index_input_path = study_index_input_path
        self.ldscore_base_path = ldscore_base_path
        self.heritability_output_path = heritability_output_path
        self.ldscore_template = ldscore_template
        self.twostep = twostep
        self.n_blocks = n_blocks
        self.intercept = intercept
        self.max_rows_for_collection = max_rows_for_collection
        self.min_samples = min_samples
        self.m_ldsc_override = m_ldsc_override
        self.results: dict[str, Any] | None = None

        self._run()

    def _run(self) -> None:
        """Execute the LDSC heritability estimation pipeline."""
        sumstats_df = self._read_sumstats()
        study_id = self._extract_single_study_id(sumstats_df)

        study_index_df = self._read_study_index()
        validation = self._validate_study(
            study_index_df=study_index_df,
            study_id=study_id,
            min_samples=self.min_samples,
        )

        if validation["run_status"] == "skipped":
            self._write_result_row(
                study_id=study_id,
                heritability_output_path=self.heritability_output_path,
                run_status="skipped",
                skip_reasons=validation["skip_reasons"],
                analysis_flags=validation["analysis_flags"],
                ld_ancestry=validation["ancestry"],
                result=None,
                m_ldsc=None,
                n_snps_used=None,
            )
            return

        ancestry = validation["ancestry"]
        ldscore_input_path = self._build_ldscore_input_path(ancestry)

        prepared_sumstats = self._prepare_sumstats(
            sumstats_df=sumstats_df,
            study_index_df=study_index_df,
        )
        ld_df = self._read_and_prepare_ld_scores(ldscore_input_path)

        dedup_df, m_ldsc = self._merge_with_ld_scores(
            prepared_sumstats=prepared_sumstats,
            ld_df=ld_df,
        )

        n_rows = dedup_df.count()

        if n_rows == 0:
            self._write_result_row(
                study_id=study_id,
                heritability_output_path=self.heritability_output_path,
                run_status="skipped",
                skip_reasons=[
                    "No overlapping SNPs between summary statistics and LD scores"
                ],
                analysis_flags=validation["analysis_flags"],
                ld_ancestry=ancestry,
                result=None,
                m_ldsc=m_ldsc,
                n_snps_used=0,
            )
            return

        if n_rows > self.max_rows_for_collection:
            self._write_result_row(
                study_id=study_id,
                heritability_output_path=self.heritability_output_path,
                run_status="skipped",
                skip_reasons=[
                    (
                        "Too many joined SNPs for collection: "
                        f"{n_rows} > {self.max_rows_for_collection}"
                    )
                ],
                analysis_flags=validation["analysis_flags"],
                ld_ancestry=ancestry,
                result=None,
                m_ldsc=m_ldsc,
                n_snps_used=n_rows,
            )
            return

        beta, se, n_array, ld = self._collect_ldsc_arrays(
            dedup_df=dedup_df,
            study_id=study_id,
        )
        result = self._run_ldsc(
            beta=beta,
            se=se,
            n_array=n_array,
            ld=ld,
            m_ldsc=m_ldsc,
        )

        self.results = result

        self._write_result_row(
            study_id=study_id,
            heritability_output_path=self.heritability_output_path,
            run_status="success",
            skip_reasons=[],
            analysis_flags=validation["analysis_flags"],
            ld_ancestry=ancestry,
            result=result,
            m_ldsc=m_ldsc,
            n_snps_used=len(beta),
        )

    def _read_sumstats(self) -> DataFrame:
        """Read the input summary statistics parquet.

        Returns:
            DataFrame: Summary statistics dataframe with the columns required for LDSC.
        """
        return self.session.spark.read.parquet(
            self.summary_statistics_input_path
        ).select(
            "studyId",
            "variantId",
            "chromosome",
            "position",
            "beta",
            "standardError",
            "sampleSize",
        )

    def _extract_single_study_id(self, sumstats_df: DataFrame) -> str:
        """Extract and validate that exactly one studyId is present.

        Args:
            sumstats_df (DataFrame): Summary statistics dataframe.

        Returns:
            str: The single study identifier present in the dataframe.

        Raises:
            ValueError: If the dataframe contains zero or multiple study identifiers.
        """
        study_ids = [
            row["studyId"] for row in sumstats_df.select("studyId").distinct().collect()
        ]

        if len(study_ids) != 1:
            raise ValueError(
                f"Expected one study in summary statistics, got {len(study_ids)}: {study_ids}"
            )

        return study_ids[0]

    def _read_study_index(self) -> DataFrame:
        """Read the study index parquet.

        Returns:
            DataFrame: Study index dataframe with metadata required for validation.
        """
        return self.session.spark.read.parquet(self.study_index_input_path).select(
            "studyId",
            "nCases",
            "nControls",
            "nSamples",
            "ldPopulationStructure",
            "analysisFlags",
        )

    def _build_ldscore_input_path(self, ancestry: str) -> str:
        """Build the LD-score file path for a given ancestry.

        Args:
            ancestry (str): Canonical ancestry label used in the LD-score filename.

        Returns:
            str: Fully resolved path to the LD-score file.
        """
        return (
            f"{self.ldscore_base_path.rstrip('/')}/"
            f"{self.ldscore_template.format(ancestry=ancestry)}"
        )

    def _prepare_sumstats(
        self, sumstats_df: DataFrame, study_index_df: DataFrame
    ) -> DataFrame:
        """Prepare summary statistics for LDSC.

        This step fills missing sample sizes from the study index, extracts ref/alt
        alleles from ``variantId``, filters invalid rows, and deduplicates variants.

        Args:
            sumstats_df (DataFrame): Raw summary statistics dataframe.
            study_index_df (DataFrame): Study index dataframe containing fallback sample sizes.

        Returns:
            DataFrame: Filtered and deduplicated summary statistics dataframe ready for joining
                with LD scores.
        """
        beta_col = "beta"
        se_col = "standardError"
        n_col = "sampleSize"
        chrom_col = "chromosome"
        pos_col = "position"
        study_col = "studyId"

        n_df = study_index_df.select("studyId", "nSamples", "nCases", "nControls")

        neff_expr = (
            4.0
            * F.col("nCases").cast("double")
            * F.col("nControls").cast("double")
            / (F.col("nCases").cast("double") + F.col("nControls").cast("double"))
        )

        fallback_n_expr = F.when(
            F.col("nCases").isNotNull()
            & F.col("nControls").isNotNull()
            & (F.col("nCases") > 0)
            & (F.col("nControls") > 0),
            neff_expr,
        ).otherwise(F.col("nSamples").cast("double"))

        return (
            sumstats_df.join(n_df, on=study_col, how="left")
            .withColumn(
                n_col,
                F.when(F.col(n_col).isNull(), fallback_n_expr).otherwise(
                    F.col(n_col).cast("double")
                ),
            )
            .withColumn("variant_parts", F.split(F.col("variantId"), "_"))
            .withColumn("ref", F.get(F.col("variant_parts"), 2))
            .withColumn("alt", F.get(F.col("variant_parts"), 3))
            .drop("variant_parts", "nSamples", "nCases", "nControls")
            .filter(F.col(beta_col).isNotNull())
            .filter(F.col(se_col).isNotNull())
            .filter(F.col(n_col).isNotNull())
            .filter(F.col(se_col) > 0)
            .filter(F.col(chrom_col).isNotNull())
            .filter(F.col(pos_col).isNotNull())
            .filter(F.col("ref").isNotNull())
            .filter(F.col("alt").isNotNull())
            .dropDuplicates([study_col, chrom_col, pos_col, "ref", "alt"])
        )

    def _read_and_prepare_ld_scores(self, ldscore_input_path: str) -> DataFrame:
        """Read and standardise LD-score input data.

        Args:
            ldscore_input_path (str): Path to the LD-score file.

        Returns:
            DataFrame: Standardised LD-score dataframe containing chromosome, position,
                ref, alt, and L2 columns.

        Raises:
            ValueError: If required LD-score columns are missing.
        """
        chrom_col = "chromosome"
        pos_col = "position"

        ld_df = self.session.spark.read.csv(ldscore_input_path, header=True, sep="\t")

        if "BP_hg38" in ld_df.columns:
            ld_df = ld_df.withColumnRenamed("BP_hg38", pos_col)
        else:
            raise ValueError("LD score file must contain 'BP_hg38' column.")

        if "CHR" in ld_df.columns:
            ld_df = ld_df.withColumnRenamed("CHR", chrom_col)
        elif chrom_col not in ld_df.columns:
            raise ValueError("LD score file must contain 'CHR' or 'chromosome' column.")

        required_ld_cols = {chrom_col, pos_col, "ref", "alt", "L2"}
        missing_ld_cols = required_ld_cols - set(ld_df.columns)
        if missing_ld_cols:
            raise ValueError(
                f"LD score file is missing required columns: {sorted(missing_ld_cols)}"
            )

        return (
            ld_df.select(chrom_col, pos_col, "ref", "alt", "L2")
            .withColumn(pos_col, F.col(pos_col).try_cast("int"))
            .withColumn(chrom_col, F.col(chrom_col).cast("string"))
            .withColumn("L2", F.col("L2").try_cast("double"))
            .filter(F.col("L2").isNotNull())
            .dropDuplicates([chrom_col, pos_col, "ref", "alt"])
        )

    def _merge_with_ld_scores(
        self,
        prepared_sumstats: DataFrame,
        ld_df: DataFrame,
    ) -> tuple[DataFrame, float]:
        """Join prepared summary statistics to LD scores.

        Args:
            prepared_sumstats (DataFrame): Prepared summary statistics dataframe.
            ld_df (DataFrame): Prepared LD-score dataframe.

        Returns:
            tuple[DataFrame, float]: A tuple containing:
                - the joined and deduplicated dataframe
                - the total number of SNPs in the LD-score universe
        """
        chrom_col = "chromosome"
        pos_col = "position"

        m_ldsc = (
            self.m_ldsc_override
            if self.m_ldsc_override is not None
            else float(ld_df.count())
        )

        merged_ld = prepared_sumstats.join(
            ld_df,
            on=[chrom_col, pos_col, "ref", "alt"],
            how="inner",
        )

        dedup_df = merged_ld.dropDuplicates([chrom_col, pos_col, "ref", "alt"])

        return dedup_df, m_ldsc

    def _collect_ldsc_arrays(
        self,
        dedup_df: DataFrame,
        study_id: str,
    ) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
        """Collect joined SNP data into numpy arrays for LDSC.

        Args:
            dedup_df (DataFrame): Joined summary statistics and LD-score dataframe.
            study_id (str): Study identifier used for validation and error messages.

        Returns:
            tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]: Arrays for beta,
                standard error, sample size, and LD score.

        Raises:
            ValueError: If multiple study identifiers are found or no valid rows remain.
        """
        beta_col = "beta"
        se_col = "standardError"
        n_col = "sampleSize"
        study_col = "studyId"

        rows = dedup_df.select(beta_col, se_col, n_col, "L2", study_col).collect()

        study_ids_rows = {row[study_col] for row in rows}
        if len(study_ids_rows) != 1:
            raise ValueError(
                f"Expected one study in merged data, got {len(study_ids_rows)}: {study_ids_rows}"
            )

        beta_list: list[float] = []
        se_list: list[float] = []
        n_list: list[float] = []
        ld_list: list[float] = []

        for row in rows:
            beta_list.append(row[beta_col])
            se_list.append(row[se_col])
            n_list.append(row[n_col])
            ld_list.append(row["L2"])

        if not beta_list:
            raise ValueError(f"No valid rows after filtering for studyId {study_id}")

        beta = np.array(beta_list, dtype=float)
        se = np.array(se_list, dtype=float)
        n_array = np.array(n_list, dtype=float)
        ld = np.array(ld_list, dtype=float)

        return beta, se, n_array, ld

    def _run_ldsc(
        self,
        beta: np.ndarray,
        se: np.ndarray,
        n_array: np.ndarray,
        ld: np.ndarray,
        m_ldsc: float,
    ) -> dict[str, Any]:
        """Run LDSC on prepared arrays.

        Args:
            beta (np.ndarray): Effect-size estimates.
            se (np.ndarray): Standard errors corresponding to ``beta``.
            n_array (np.ndarray): Per-variant sample sizes.
            ld (np.ndarray): LD scores for the matched variants.
            m_ldsc (float): Number of SNPs in the LD-score universe.

        Returns:
            dict[str, Any]: LDSC result dictionary returned by
                ``run_ldsc_h2_from_arrays``.
        """
        w_raw = 1.0 / np.maximum(ld, 1.0)
        w_ld = w_raw / np.mean(w_raw)

        return run_ldsc_h2_from_arrays(
            beta=beta,
            se=se,
            N=n_array,
            ld=ld,
            w_ld=w_ld,
            M_ldsc_scalar=m_ldsc,
            intercept=self.intercept,
            twostep=self.twostep,
            n_blocks=self.n_blocks,
        )

    def _write_result_row(
        self,
        study_id: str,
        heritability_output_path: str,
        run_status: str,
        skip_reasons: list[str],
        analysis_flags: list[str],
        ld_ancestry: str | None,
        result: dict[str, Any] | None,
        m_ldsc: float | None,
        n_snps_used: int | None,
    ) -> None:
        """Write a single output row for either success or skipped studies.

        Args:
            study_id (str): Study identifier.
            heritability_output_path (str): Output parquet path.
            run_status (str): Run status, for example "success" or "skipped".
            skip_reasons (list[str]): Reasons for skipping.
            analysis_flags (list[str]): Normalised analysis flags.
            ld_ancestry (str | None): Inferred ancestry.
            result (dict[str, Any] | None): LDSC result dictionary, if available.
            m_ldsc (float | None): Number of SNPs in the LD-score universe.
            n_snps_used (int | None): Number of SNPs used in regression.
        """
        out_dict: dict[str, list[Any]] = {
            "studyId": [study_id],
            "runStatus": [run_status],
            "skipReasons": [skip_reasons],
            "analysisFlags": [analysis_flags],
            "ld_ancestry": [ld_ancestry],
            "M_ldsc": [m_ldsc],
            "n_snps_used": [n_snps_used],
            "h2": [result["h2"] if result else None],
            "intercept": [result["intercept"] if result else None],
            "h2_se": [result["h2_se"] if result else None],
            "intercept_se": [result["intercept_se"] if result else None],
            "mean_chisq": [result["mean_chisq"] if result else None],
            "lambda_gc": [result["lambda_gc"] if result else None],
        }

        schema = StructType(
            [
                StructField("studyId", StringType(), True),
                StructField("runStatus", StringType(), True),
                StructField("skipReasons", ArrayType(StringType()), True),
                StructField("analysisFlags", ArrayType(StringType()), True),
                StructField("ld_ancestry", StringType(), True),
                StructField("M_ldsc", DoubleType(), True),
                StructField("n_snps_used", LongType(), True),
                StructField("h2", DoubleType(), True),
                StructField("intercept", DoubleType(), True),
                StructField("h2_se", DoubleType(), True),
                StructField("intercept_se", DoubleType(), True),
                StructField("mean_chisq", DoubleType(), True),
                StructField("lambda_gc", DoubleType(), True),
            ]
        )

        out_pdf = pd.DataFrame(out_dict)
        out_sdf = self.session.spark.createDataFrame(out_pdf, schema=schema)
        out_sdf.write.mode("overwrite").parquet(heritability_output_path)

    def _validate_study(
        self,
        study_index_df: DataFrame,
        study_id: str,
        min_samples: int,
    ) -> dict[str, Any]:
        """Validate study metadata and decide whether LDSC should run.

        Args:
            study_index_df (DataFrame): Study index dataframe.
            study_id (str): Study identifier.
            min_samples (int): Minimum allowed sample size.

        Returns:
            dict[str, Any]: Validation result with status, reasons, flags, and ancestry.
        """
        row = (
            study_index_df.filter(F.col("studyId") == study_id)
            .select("ldPopulationStructure", "analysisFlags", "nSamples")
            .first()
        )

        if row is None:
            raise ValueError(f"studyId {study_id} not found in study index")

        analysis_flags = self._normalise_analysis_flags(row["analysisFlags"])
        skip_reasons: list[str] = []

        if not self._is_allowed_by_analysis_flags(row["analysisFlags"]):
            skip_reasons.append("Invalid study design")

        n_samples = row["nSamples"]
        if n_samples is None:
            skip_reasons.append("Sample size missing")
        elif float(n_samples) < float(min_samples):
            skip_reasons.append(f"Sample size too small: {n_samples} < {min_samples}")

        ancestry: str | None
        try:
            ancestry = self._infer_ld_ancestry(row["ldPopulationStructure"])
        except Exception:
            ancestry = None
            skip_reasons.append("Could not infer ancestry")

        return {
            "run_status": "skipped" if skip_reasons else "success",
            "skip_reasons": skip_reasons,
            "analysis_flags": analysis_flags,
            "ancestry": ancestry,
        }

    @staticmethod
    def _extract_population_and_weight(entry: Any) -> tuple[str | None, float | None]:
        """Extract population label and weight from a population structure entry.

        Args:
            entry (Any): Population structure entry.

        Returns:
            tuple[str | None, float | None]: Population label and weight.
        """
        pop = None
        weight = None

        if hasattr(entry, "population"):
            pop = entry.population
        elif hasattr(entry, "ldPopulation"):
            pop = entry.ldPopulation

        if hasattr(entry, "proportion"):
            weight = entry.proportion
        elif hasattr(entry, "relativeSampleSize"):
            weight = entry.relativeSampleSize

        if isinstance(entry, dict):
            pop = pop or entry.get("population") or entry.get("ldPopulation")
            weight = (
                weight
                or entry.get("proportion")
                or entry.get("relativeSampleSize")
                or entry.get("weight")
            )

        try:
            weight = float(weight) if weight is not None else None
        except Exception:
            weight = None

        return (str(pop).strip().lower() if pop else None, weight)

    @staticmethod
    def _infer_ld_ancestry(ld_pop_struct: Any) -> str:
        """Infer canonical LD ancestry from ldPopulationStructure.

        In the event of a tie, prefer ``nfe`` if it is one of the tied ancestries.

        Args:
            ld_pop_struct (Any): Iterable population structure.

        Returns:
            str: Canonical ancestry label.
        """
        if ld_pop_struct is None:
            raise ValueError("ldPopulationStructure is None, cannot infer ancestry")

        if not isinstance(ld_pop_struct, Iterable):
            raise TypeError(
                f"ldPopulationStructure has unexpected type {type(ld_pop_struct)}; "
                "expected iterable of population structures."
            )

        # There are no LD scores for csa or mid: csa uses eas, and mid uses nfe, the closer of the two.
        pop_map = {
            "afr": "afr",
            "amr": "amr",
            "csa": "eas",
            "eas": "eas",
            "mid": "nfe",
            "fin": "fin",
            "nfe": "nfe",
        }

        agg: dict[str, float] = {}

        for entry in ld_pop_struct:
            pop, weight = HeritabilityEstimateStep._extract_population_and_weight(entry)
            if pop is None or weight is None:
                continue

            canonical = pop_map.get(pop)
            if canonical is None:
                continue

            agg[canonical] = agg.get(canonical, 0.0) + weight

        if not agg:
            raise ValueError(
                f"Could not map any populations from ldPopulationStructure: {ld_pop_struct}"
            )

        max_weight = max(agg.values())
        tied = [pop for pop, weight in agg.items() if weight == max_weight]

        if "nfe" in tied:
            return "nfe"

        return sorted(tied)[0]

    @staticmethod
    def _normalise_analysis_flags(analysis_flags: Any) -> list[str]:
        """Normalise analysisFlags into a lowercase string list.

        Args:
            analysis_flags (Any): Raw analysis flags.

        Returns:
            list[str]: Normalised analysis flags.
        """
        if analysis_flags is None:
            return []

        normalised: list[str] = []
        for flag in analysis_flags:
            if flag is None:
                continue
            normalised.append(str(flag).strip().lower())

        return normalised

    @staticmethod
    def _is_allowed_by_analysis_flags(analysis_flags: Any) -> bool:
        """Check whether analysisFlags allow LDSC estimation.

        Allowed cases:
            - no flags
            - flags are a subset of the allowed set (exwas, wgsgwas, metabolite)

        Args:
            analysis_flags (Any): Raw analysis flags.

        Returns:
            bool: Whether the study is allowed.
        """
        allowed_flags = {"exwas", "wgsgwas", "metabolite"}
        flags = set(HeritabilityEstimateStep._normalise_analysis_flags(analysis_flags))
        return flags.issubset(allowed_flags)
