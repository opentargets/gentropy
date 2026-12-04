"""SuSiE credible sets of the TenK10K phase 1 single-cell eQTLs."""

from __future__ import annotations

from dataclasses import dataclass

import pyspark.sql.functions as f
from pyspark.sql import Column, DataFrame, Window
from pyspark.sql.types import IntegerType

from gentropy.common.processing import normalize_chromosome
from gentropy.common.session import NativeFileFormat, Session
from gentropy.common.spark import clean_strings_from_symbols
from gentropy.common.stats import split_pvalue_column
from gentropy.dataset.credible_set import CredibleSet, CredibleSetVariant
from gentropy.dataset.study_locus import FinemappingMethod
from gentropy.datasource.eqtl_catalogue.finemapping import EqtlCatalogueFinemapping
from gentropy.datasource.eqtl_catalogue.study_index import EqtlCatalogueStudyIndex


@dataclass
class TenK10KFinemapping:
    """SuSiE credible sets of the TenK10K phase 1 single-cell eQTLs.

    TenK10K published its SuSiE results as the 95% credible sets only, with each member's
    `PIP`, the effect it belongs to (`Credible_Set`), and nothing else
    ([Zenodo 18221260](https://zenodo.org/records/18221260), `susie_summary.zip`). The eQTL
    Catalogue converted them to its credible set format, one
    `QTD*.credible_sets.parquet` file per cell type, adding the marginal statistics of the
    members from TenK10K's gene +/- 100 kb summary statistics:

    - `pip` is TenK10K's `PIP`, unchanged;
    - `cs_id` is `<gene>_L<effect>`;
    - `beta`, `se`, `pvalue`, `ac` and `maf` are the SAIGE-QTL `BETA`, `SE`, `p.value`,
      `AC_Allele2` and minor allele frequency, of the alternative allele;
    - `region` spans the tested variants of the gene.

    The source gives neither the per-effect posterior (alpha) nor any log Bayes factor, so the
    Bayes factors are null.
    """

    @classmethod
    def read_credible_sets(
        cls: type[TenK10KFinemapping],
        session: Session,
        credible_set_path: str | list[str],
    ) -> DataFrame:
        """Read the credible set members from the eQTL Catalogue conversion.

        The files store `position` and `ac` as doubles, and four columns that are always null
        (`ma_samples`, `r2`, `median_tpm`, `cs_min_r2`) as booleans, so they are read with
        their own types and cast here, rather than with the eQTL Catalogue schema.

        The variant is read as its chromosome, position and alleles, not as the `variant`
        string, which gives some round positions in scientific notation (`chr16_3.1e+07_C_CT`
        for position 31,000,000).

        Args:
            session (Session): Session object.
            credible_set_path (str | list[str]): Path(s) or glob of the `QTD*.credible_sets.parquet` files.

        Returns:
            DataFrame: One row per credible set member, with `dataset_id` from the file name and
                `credibleSetIndex` from `cs_id`.
        """
        return session.load_data(
            credible_set_path, fmt=NativeFileFormat.PARQUET.value
        ).select(
            EqtlCatalogueFinemapping._extract_dataset_id_from_file_path(
                f.input_file_name()
            ),
            f.col("molecular_trait_id").cast("string"),
            f.col("gene_id").cast("string"),
            f.col("region").cast("string"),
            f.col("chromosome").cast("string"),
            f.col("position").cast(IntegerType()),
            f.col("ref").cast("string"),
            f.col("alt").cast("string"),
            f.col("pvalue").cast("double"),
            f.col("beta").cast("double"),
            f.col("se").cast("double"),
            f.col("ac").cast(IntegerType()),
            f.col("pip").cast("double"),
            EqtlCatalogueFinemapping._extract_credible_set_index(f.col("cs_id")),
        )

    @classmethod
    def posterior_probability(
        cls: type[TenK10KFinemapping], pip: Column, credible_set_keys: list[str]
    ) -> Column:
        """Posterior probability of a member in its credible set's single effect, from its PIP.

        SuSiE's `PIP` combines all single effects of a gene, while a credible set's posterior is
        that of its own effect, alpha. Where no other effect puts weight on the members, the two
        agree and the PIPs of a 95% credible set sum to between 0.95 and 1, as for 78% of the
        TenK10K credible sets. In the others the PIPs sum to more than 1 (up to 4.75), as other
        effects of the gene also put weight on the members. Most likely these are effects whose
        credible set was not reported, so where the weight lies is unknown. The PIPs are then
        scaled to sum to 1, which spreads the excess over the members in proportion.

        Args:
            pip (Column): The member's PIP.
            credible_set_keys (list[str]): Columns identifying the credible set of a member.

        Returns:
            Column: The PIP, divided by the credible set's sum of PIPs where that is above 1.

        Examples:
            >>> df = spark.createDataFrame(
            ...     [("cs1", 0.6), ("cs1", 0.37), ("cs2", 1.0), ("cs2", 0.5)], "cs string, pip double"
            ... )
            >>> df.select(
            ...     "cs", "pip", f.round(TenK10KFinemapping.posterior_probability(f.col("pip"), ["cs"]), 4).alias("pp")
            ... ).orderBy("cs", f.desc("pip")).show()
            +---+----+------+
            | cs| pip|    pp|
            +---+----+------+
            |cs1| 0.6|   0.6|
            |cs1|0.37|  0.37|
            |cs2| 1.0|0.6667|
            |cs2| 0.5|0.3333|
            +---+----+------+
            <BLANKLINE>
        """
        pip_sum = f.sum(pip).over(Window.partitionBy(*credible_set_keys))
        return pip / f.greatest(f.lit(1.0), pip_sum)

    @classmethod
    def members(
        cls: type[TenK10KFinemapping],
        credible_sets: DataFrame,
        studies_metadata: DataFrame,
    ) -> DataFrame:
        """Join the members with the study metadata, in the columns of the credible sets and studies.

        Members of datasets absent from the metadata are dropped. The study identifier follows
        the eQTL Catalogue's: study, dataset, study label, quantification method, cell type and
        gene, cleaned of symbols.

        Args:
            credible_sets (DataFrame): Members, as read by `read_credible_sets`.
            studies_metadata (DataFrame): eQTL Catalogue dataset metadata, as read by
                `EqtlCatalogueStudyIndex.read_studies_from_source`.

        Returns:
            DataFrame: One row per member, with the columns of `CredibleSet`, `CredibleSetVariant`
                and `StudyIndex`, and the credible set keys `dataset_id`, `molecular_trait_id` and
                `credibleSetIndex`.
        """
        keys = ["dataset_id", "molecular_trait_id", "credibleSetIndex"]
        chromosome = normalize_chromosome(f.col("chromosome"))
        return (
            credible_sets.join(f.broadcast(studies_metadata), on="dataset_id")
            .withColumn("chromosome", chromosome)
            .select(
                *keys,
                f.concat_ws(
                    "_",
                    f.col("chromosome"),
                    f.col("position"),
                    f.col("ref"),
                    f.col("alt"),
                ).alias("variantId"),
                f.col("chromosome"),
                # The region spans the gene's tested variants: chrN:start-end.
                f.greatest(
                    f.lit(1),
                    f.regexp_extract(f.col("region"), r":(-?\d+)-", 1).cast(
                        IntegerType()
                    ),
                ).alias("locusStart"),
                f.regexp_extract(f.col("region"), r"-(\d+)$", 1)
                .cast(IntegerType())
                .alias("locusEnd"),
                cls.posterior_probability(f.col("pip"), keys).alias(
                    "posteriorProbability"
                ),
                *split_pvalue_column(f.col("pvalue")),
                f.col("beta").alias("reportedBeta"),
                f.col("se").alias("reportedStandardError"),
                EqtlCatalogueFinemapping._effect_allele_frequency(
                    f.col("ac"), f.col("sample_size"), f.col("chromosome")
                ).alias("effectAlleleFrequency"),
                f.lit(FinemappingMethod.SUSIE.value).alias("fineMappingMethod"),
                # Study columns:
                clean_strings_from_symbols(
                    f.concat_ws(
                        "_",
                        f.col("study_id"),
                        f.col("dataset_id"),
                        f.col("study_label"),
                        f.col("quant_method"),
                        f.col("sample_group"),
                        f.col("molecular_trait_id"),
                    )
                ).alias("studyId"),
                EqtlCatalogueStudyIndex._identify_study_type().alias("studyType"),
                f.col("study_label").alias("projectId"),
                f.col("molecular_trait_id").alias("traitFromSource"),
                f.col("gene_id").alias("geneId"),
                f.col("tissue_id").alias("biosampleFromSourceId"),
                f.col("pmid").alias("pubmedId"),
                f.col("sample_size").alias("nSamples"),
                f.col("condition_label").alias("condition"),
                f.lit(False).alias("hasSumstats"),
            )
        )

    @classmethod
    def from_source(
        cls: type[TenK10KFinemapping],
        session: Session,
        credible_set_path: str | list[str],
        dataset_metadata_path: str,
        lead_pvalue_threshold: float | None = None,
    ) -> tuple[CredibleSet, CredibleSetVariant, DataFrame]:
        """Build the credible sets and their variants.

        A credible set is one SuSiE effect of one gene in one cell type. Its lead is the member
        with the highest posterior probability, ties broken by variant id. The reported
        statistics are the marginal ones of the summary statistics, per alternative allele. The
        effect allele frequency is the alternative allele count over twice the dataset's sample
        size, on the autosomes only. Bayes factors, purity and conditional effects are null, as
        the source does not give them.

        Args:
            session (Session): Session object.
            credible_set_path (str | list[str]): Path(s) or glob of the `QTD*.credible_sets.parquet` files.
            dataset_metadata_path (str): Path to the eQTL Catalogue dataset metadata TSV.
            lead_pvalue_threshold (float | None): Drop the credible sets whose lead p-value is above it.
                Defaults to None, which keeps every credible set.

        Returns:
            tuple[CredibleSet, CredibleSetVariant, DataFrame]: The credible sets, their variants,
                and the members with their study columns, for the study index.
        """
        studies_metadata = EqtlCatalogueStudyIndex.read_studies_from_source(
            dataset_metadata_path, [], session=session
        )
        members = cls.members(
            cls.read_credible_sets(session, credible_set_path), studies_metadata
        )
        credible_sets, variants = CredibleSet.from_members(
            members,
            ["dataset_id", "molecular_trait_id", "credibleSetIndex"],
            lead_pvalue_threshold=lead_pvalue_threshold,
        )
        return credible_sets, variants, members
