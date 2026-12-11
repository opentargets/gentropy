"""Harmonisation checks for credible sets or lead variants from outside Open Targets.

Copy next to the harmonisation notebook or script and import from it. Each check catches a
different class of defect; run them all. The allele frequency checks are the only ones that
can find a strand error on strand-ambiguous variants.

The harmonised frame is one row per source variant with at least:

- `variantId`: the harmonised `chromosome_position_ref_alt` on GRCh38, or null;
- `matched` (bool): the variant was found in the reference;
- `isAmbiguous` (bool): the alleles are A/T or C/G;
- `effectAlleleFrequency`: the source frequency of the harmonised alternative allele;
- `referenceAlleleFrequency`: the reference frequency of that allele in the matching ancestry.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from typing import Any

import pyspark.sql.functions as f
from pyspark.sql import DataFrame, SparkSession

# gnomAD v4.1 in gentropy's variant index schema, requester pays.
GNOMAD_VARIANT_INDEX = "gs://gnomad_data_2/v4.1/variant_index"
# gnomAD v2.1.1 LD index, partitioned by chromosome, requester pays. Used for QC only: it is not
# the LD index gentropy now builds for clumping and PICS (Pan-UKBB and FinnGen R12, #1356).
GNOMAD_LD_INDEX = "gs://gnomad_data_2/v2.1.1/ld_index"
# Reference frequencies where `p` and `1 - p` are too close to tell a mirror apart.
MIRROR_TEST_EXCLUDED_AF = (0.35, 0.65)


def read_gnomad_variants(
    spark: SparkSession,
    positions: Iterable[tuple[str, int]],
    columns: Sequence[str] = (
        "variantId",
        "chromosome",
        "position",
        "referenceAllele",
        "alternateAllele",
        "rsIds",
        "alleleFrequencies",
    ),
) -> DataFrame:
    """Read the gnomAD variant index at the exact positions of the input.

    Harmonisation joins on exact positions, so a window filter only reads rows that are thrown
    away. One predicate per chromosome keeps each `isin` list short enough for the reader to
    use the parquet page index. Leave `dbXrefs` out of `columns`: it is a large part of each file.

    Args:
        spark (SparkSession): Spark session with requester pays set for `gnomad_data_2`.
        positions (Iterable[tuple[str, int]]): Chromosome and position of each input variant.
        columns (Sequence[str]): Columns to read.

    Returns:
        DataFrame: gnomAD variants at those positions.
    """
    by_chromosome: dict[str, set[int]] = {}
    for chromosome, position in positions:
        by_chromosome.setdefault(str(chromosome), set()).add(int(position))
    condition = None
    for chromosome, chromosome_positions in by_chromosome.items():
        clause = (f.col("chromosome") == chromosome) & f.col("position").isin(
            sorted(chromosome_positions)
        )
        condition = clause if condition is None else condition | clause
    variants = spark.read.parquet(GNOMAD_VARIANT_INDEX).select(*columns)
    # No positions means no variants, not the whole index.
    return variants.limit(0) if condition is None else variants.filter(condition)


def read_gnomad_ld(spark: SparkSession, chromosomes: Iterable[str]) -> DataFrame:
    """Read the gnomAD LD index for some chromosomes.

    The files inside each chromosome partition are not sorted, so pruning by chromosome is the
    only saving. Budget tens of minutes on a cluster for genome-wide leads.

    Args:
        spark (SparkSession): Spark session with requester pays set for `gnomad_data_2`.
        chromosomes (Iterable[str]): Chromosomes to read.

    Returns:
        DataFrame: The LD index rows of those chromosomes.
    """
    return spark.read.parquet(GNOMAD_LD_INDEX).filter(
        f.col("chromosome").isin([str(c) for c in chromosomes])
    )


def join_fanout_check(before: DataFrame, after: DataFrame, key: str = "variantId") -> None:
    """Fail if a join multiplied rows, the most common silent harmonisation defect.

    Args:
        before (DataFrame): The frame before the join.
        after (DataFrame): The frame after the join.
        key (str): Column to report duplicated values of.

    Raises:
        AssertionError: If `after` has more rows than `before`.
    """
    n_before, n_after = before.count(), after.count()
    if n_after > n_before:
        after.groupBy(key).count().filter(f.col("count") > 1).orderBy(
            f.desc("count")
        ).show(10, truncate=False)
        raise AssertionError(f"join fanned out: {n_before} -> {n_after} rows")


def match_rate_report(harmonised: DataFrame) -> None:
    """Show the match rate against the reference, split by strand ambiguity.

    A strand-ambiguous variant matches on position and alleles whichever strand it was read
    from, so its match rate alone proves nothing. Compare the two classes.

    Args:
        harmonised (DataFrame): Harmonised variants, see the module docstring.
    """
    harmonised.groupBy("isAmbiguous").agg(
        f.count("*").alias("n"),
        f.sum(f.col("matched").cast("int")).alias("matched"),
        f.round(100 * f.avg(f.col("matched").cast("int")), 2).alias("matchedPercent"),
    ).orderBy("isAmbiguous").show()


def rsid_concordance_report(
    harmonised: DataFrame, reference: DataFrame, source_rsid: str = "rsIdFromSource"
) -> None:
    """Show whether the reference rsIDs of each matched variant include the source rsID.

    Agreeing rsIDs on variants that matched only after complementing mean the positions are
    right and only the strand is wrong.

    Args:
        harmonised (DataFrame): Harmonised variants with the source rsID.
        reference (DataFrame): Reference variants with `variantId` and `rsIds`.
        source_rsid (str): Column of `harmonised` with the source rsID.
    """
    checked = (
        harmonised.filter("matched")
        .join(reference.select("variantId", "rsIds"), on="variantId", how="left")
        .withColumn("rsIdAgrees", f.array_contains("rsIds", f.col(source_rsid)))
    )
    checked.groupBy("rsIdAgrees").count().orderBy("rsIdAgrees").show()
    checked.filter(~f.coalesce(f.col("rsIdAgrees"), f.lit(False))).select(
        source_rsid, "variantId", "rsIds"
    ).show(20, truncate=False)


def af_concordance_report(harmonised: DataFrame) -> DataFrame:
    """Show the correlation and mean absolute difference of source and reference frequencies.

    Args:
        harmonised (DataFrame): Harmonised variants, see the module docstring.

    Returns:
        DataFrame: Matched variants with both frequencies, for `mirror_test`.
    """
    af = harmonised.filter("matched").filter(f.col("referenceAlleleFrequency").isNotNull())
    difference = f.abs(f.col("effectAlleleFrequency") - f.col("referenceAlleleFrequency"))
    af.groupBy("isAmbiguous").agg(
        f.count("*").alias("n"),
        f.round(f.corr("effectAlleleFrequency", "referenceAlleleFrequency"), 4).alias("r"),
        f.round(f.avg(difference), 4).alias("meanAbsDifference"),
        f.sum((difference > 0.15).cast("int")).alias("nOver0.15"),
    ).orderBy("isAmbiguous").show()
    return af


def mirror_test(af: DataFrame) -> None:
    """Count variants whose frequency is closer to `1 - reference` than to the reference.

    This is the strand check. A mirrored frequency is the only trace a strand error leaves on
    an ambiguous variant, which otherwise enters with a reversed beta. Variants with a
    reference frequency in `MIRROR_TEST_EXCLUDED_AF` are left out: there `p` and `1 - p` are
    close and including them only dilutes the count.

    Both classes near 0%: the strand is right. The ambiguous class clearly higher: a
    reverse-strand block, find the region and repair it. Both high: the effect and other allele
    columns are not what they seem; ask the provider.

    Args:
        af (DataFrame): Output of `af_concordance_report`.
    """
    low, high = MIRROR_TEST_EXCLUDED_AF
    reference = f.col("referenceAlleleFrequency")
    source = f.col("effectAlleleFrequency")
    af.filter((reference < low) | (reference > high)).withColumn(
        "closerToMirror", f.abs(source - (1 - reference)) < f.abs(source - reference)
    ).groupBy("isAmbiguous").agg(
        f.count("*").alias("nInformative"),
        f.sum(f.col("closerToMirror").cast("int")).alias("nMirrored"),
        f.round(100 * f.avg(f.col("closerToMirror").cast("int")), 2).alias("mirroredPercent"),
    ).orderBy("isAmbiguous").show()


def plot_af_concordance(
    harmonised: DataFrame, title: str, out_path: str, repaired: str | None = None
) -> Any:
    """Plot source against reference frequency, one point per variant, with a difference histogram.

    Concordant variants lie on the diagonal and mirrored ones on the anti-diagonal. A local
    flipped block barely moves a genome-wide correlation (40 mirrored variants left r at 0.90 on
    a synthetic test) but is plain on this plot. Keep the figure with the write-up.

    Args:
        harmonised (DataFrame): Harmonised variants, see the module docstring.
        title (str): Figure title.
        out_path (str): Local path to save the figure to.
        repaired (str | None): Boolean column marking variants whose strand was repaired.

    Returns:
        Any: The matplotlib figure.

    Raises:
        AssertionError: If one variant carries two different source frequencies.
    """
    import matplotlib as mpl

    mpl.use("Agg")
    import matplotlib.pyplot as plt

    matched = harmonised.filter("matched").filter(
        f.col("referenceAlleleFrequency").isNotNull()
    )
    distinct = matched.select("variantId", "effectAlleleFrequency").distinct().count()
    df = (
        matched.groupBy("variantId")
        .agg(
            f.first("effectAlleleFrequency").alias("source"),
            f.first("referenceAlleleFrequency").alias("reference"),
            f.max(f.col("isAmbiguous").cast("int")).cast("boolean").alias("ambiguous"),
            (f.max(f.col(repaired).cast("int")).cast("boolean") if repaired else f.lit(False)).alias(
                "repaired"
            ),
        )
        .toPandas()
    )
    if distinct != len(df):
        raise AssertionError("a variantId carries more than one source frequency")

    fig, (ax, ax_hist) = plt.subplots(1, 2, figsize=(12.5, 5.4), gridspec_kw={"width_ratios": [1.25, 1]})
    ax.plot([0, 1], [0, 1], "--", color="#555555", lw=1, label="concordant")
    ax.plot([0, 1], [1, 0], ":", color="#B3282D", lw=1, label="mirrored (wrong strand)")
    plain = df[~df.ambiguous & ~df.repaired]
    ambiguous = df[df.ambiguous & ~df.repaired]
    flipped = df[df.repaired]
    ax.scatter(plain.reference, plain.source, s=14, alpha=0.45, color="#3B6DA8", edgecolor="none",
               label=f"unambiguous (n={len(plain):,})")
    ax.scatter(ambiguous.reference, ambiguous.source, s=22, alpha=0.75, color="#E08214",
               edgecolor="none", label=f"A/T or C/G (n={len(ambiguous):,})")
    if len(flipped):
        ax.scatter(flipped.reference, flipped.source, s=40, facecolor="none", edgecolor="#1B7837",
                   label=f"strand repaired (n={len(flipped):,})")
    ax.set(xlim=(0, 1), ylim=(0, 1), aspect="equal", xlabel="reference allele frequency",
           ylabel="source effect allele frequency")
    ax.legend(loc="upper left", fontsize=8)

    delta = df.source - df.reference
    ax_hist.hist(delta, bins=60, color="#3B6DA8")
    ax_hist.axvline(0, color="#555555", ls="--", lw=1)
    ax_hist.set(xlabel="source - reference", ylabel="variants")
    ax_hist.set_title(
        f"n={len(df):,}  r={df.source.corr(df.reference):.4f}  "
        f"mean|d|={delta.abs().mean():.4f}  |d|>0.15: {(delta.abs() > 0.15).sum():,}",
        fontsize=9,
    )
    fig.suptitle(title)
    fig.tight_layout()
    fig.savefig(out_path, dpi=150, bbox_inches="tight")
    return fig


def per_credible_set_integrity(
    harmonised: DataFrame, credible_set: str = "credibleSetIndex"
) -> None:
    """Show credible sets whose posterior probabilities no longer sum to about 1.

    `unmatchedProbability` is the posterior mass lost in harmonisation, the number to report.

    Args:
        harmonised (DataFrame): Harmonised variants with `posteriorProbability`.
        credible_set (str): Column identifying the source credible set.
    """
    harmonised.groupBy(credible_set).agg(
        f.count("*").alias("nVariants"),
        f.round(f.sum("posteriorProbability"), 4).alias("probabilitySum"),
        f.round(
            f.sum(f.when(~f.col("matched"), f.col("posteriorProbability")).otherwise(0.0)), 4
        ).alias("unmatchedProbability"),
    ).filter(
        (f.col("probabilitySum") < 0.95)
        | (f.col("probabilitySum") > 1.05)
        | (f.col("unmatchedProbability") > 0)
    ).orderBy(f.desc("unmatchedProbability")).show(30, truncate=False)
