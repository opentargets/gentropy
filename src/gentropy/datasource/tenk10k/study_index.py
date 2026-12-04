"""Study index of the TenK10K phase 1 single-cell eQTLs."""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame

from gentropy.dataset.credible_set import CredibleSet
from gentropy.dataset.study_index import StudyIndex


@dataclass
class TenK10KStudyIndex:
    """Study index of the TenK10K phase 1 single-cell eQTLs.

    One study per cell type and gene with at least one credible set, of the study type
    `sceqtl`, with the eQTL Catalogue's metadata of its dataset: the Cell Ontology term of the
    cell type, the number of donors, the condition and the publication.
    """

    @classmethod
    def from_members(
        cls: type[TenK10KStudyIndex],
        members: DataFrame,
        credible_sets: CredibleSet,
    ) -> StudyIndex:
        """Build the study index of the studies with credible sets.

        Args:
            members (DataFrame): Members with their study columns, from `TenK10KFinemapping.from_source`.
            credible_sets (CredibleSet): The credible sets kept.

        Returns:
            StudyIndex: One study per cell type and gene with credible sets.
        """
        schema = StudyIndex.get_schema()
        columns = [
            field.name for field in schema.fields if field.name in members.columns
        ]
        return StudyIndex(
            _df=members.select(*columns)
            .distinct()
            .join(credible_sets.df.select("studyId").distinct(), on="studyId"),
            _schema=schema,
        )
