"""Step to ingest the TenK10K phase 1 single-cell eQTL credible sets."""

from __future__ import annotations

from gentropy.common.session import Session
from gentropy.datasource.tenk10k.finemapping import TenK10KFinemapping
from gentropy.datasource.tenk10k.study_index import TenK10KStudyIndex


class TenK10KIngestionStep:
    """TenK10K phase 1 single-cell eQTL ingestion step.

    Builds the study index and the SuSiE credible sets of TenK10K phase 1: one study per cell
    type and gene, of 28 peripheral blood immune cell types, from the eQTL Catalogue's
    conversion of the credible sets TenK10K published (study `QTS000064`).

    ## Data flow

    ```mermaid
    flowchart TD
      subgraph INPUTS
        A1["QTD*.credible_sets.parquet"]
        A2[dataset_metadata.tsv]
      end

      subgraph OUTPUTS
        O1[study_index]
        O2[credible_set]
        O3[credible_set_variant]
      end

      A1 --> M["members: marginal statistics of the alternative allele; PIP scaled to sum to at most 1 in each credible set"]
      A2 --> M
      M --> CS["CredibleSet.from_members: lead variant, drop leads with p above lead_pvalue_threshold"]
      CS --> O2
      CS --> O3
      M --> SI["one study per cell type and gene with credible sets"]
      CS --> SI
      SI --> O1
    ```

    ## Rationale

    - TenK10K published each member's SuSiE PIP over all effects of the gene, not the posterior
      of its credible set's own effect, and no Bayes factor. The posterior probability is the
      PIP, scaled down to sum to 1 in the credible sets where it sums to more.
    - Bayes factors are null, so these credible sets suit colocalisation from posterior
      probabilities (`coloc_pip_ecaviar`), not COLOC.
    - The effect allele is the alternative allele of `variantId`.
    """

    def __init__(
        self,
        session: Session,
        credible_set_path: str,
        dataset_metadata_path: str,
        study_index_output_path: str,
        credible_set_output_path: str,
        credible_set_variant_output_path: str,
        lead_pvalue_threshold: float | None = 1e-3,
    ) -> None:
        """Run the TenK10K ingestion step.

        Args:
            session (Session): Session object.
            credible_set_path (str): Path or glob of the `QTD*.credible_sets.parquet` files.
            dataset_metadata_path (str): Path to the eQTL Catalogue dataset metadata TSV.
            study_index_output_path (str): Output path for the study index.
            credible_set_output_path (str): Output path for the credible sets.
            credible_set_variant_output_path (str): Output path for the credible set variants.
            lead_pvalue_threshold (float | None): Credible sets whose lead p-value is above it are dropped.
        """
        credible_sets, credible_set_variants, members = TenK10KFinemapping.from_source(
            session,
            credible_set_path,
            dataset_metadata_path,
            lead_pvalue_threshold=lead_pvalue_threshold,
        )
        credible_sets.df.coalesce(session.output_partitions).write.mode(
            session.write_mode
        ).parquet(credible_set_output_path)
        credible_set_variants.df.coalesce(session.output_partitions).write.mode(
            session.write_mode
        ).parquet(credible_set_variant_output_path)
        (
            TenK10KStudyIndex.from_members(members, credible_sets)
            .df.coalesce(1)
            .write.mode(session.write_mode)
            .parquet(study_index_output_path)
        )
