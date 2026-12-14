---
name: new-datasource-ingestion
description: Add a gentropy step that ingests a new GWAS or molecular QTL source (fine-mapping results, study metadata) into the StudyIndex, CredibleSet and CredibleSetVariant schemas, test it on real data, and hand it to a staging DAG.
---

# Ingesting a new datasource

Recent examples to copy: `sle_map_ingestion` (#1354, SuSiE single-cell eQTLs from three TSVs),
`eqtlgen_ingestion` (#1342), `finngen_multiome_ingestion` (#1307). Each is one step, a
`datasource/<source>/` package with `finemapping.py` and `study_index.py`, docs pages, and
tests on a few hundred rows of real input.

gentropy builds the datasets; it does not validate them. pts validates studies and credible
sets in the release (missing study, MHC, chromosome, duplicates, coverage). Keep only filters
that belong to the source itself (purity, a lead p-value floor), with defaults in the config.

## 1. Read the source before writing code

- Read the source's documentation and paper, and record for the PR: genome build, fine-mapping
  method and version, credible set coverage, whether an in-sample LD matrix was used, which
  allele `beta` refers to, the scale of every effect column, what each Bayes factor is, and how
  missing values are written.
- Count everything: files, rows, credible sets, studies, genes. These are the numbers the
  output is checked against later.
- Run heavy reads on a VM (`dataproc-dev-run`), not the laptop.
- Never write to the source bucket.

**Ask the user** where the documentation is silent on any of these, and before choosing a study
id format, a project id, a filter threshold, or how to map ancestries and biosamples. Each one
changes the output.

**Done when** the PR draft lists the provenance above and the source counts.

## 2. Map to the schemas

Read the module docstring of `src/gentropy/dataset/credible_set.py` first. It defines every
column; the rules that ingestions get wrong:

- **Build with `CredibleSet.from_members(members, credible_set_keys, lead_pvalue_threshold)`.**
  It picks the lead (highest posterior probability, ties by `variantId`, so the lead is
  deterministic), hashes `id` from `CredibleSet.ID_COLUMNS`, and projects both datasets.
- **`CredibleSet.logBayesFactor` has one definition**: the single effect's Bayes factor over its
  whole fine-mapped region, `gentropy.common.stats.region_log_bayes_factors`, natural log.
  A source's own credible-set Bayes factor with another definition (FinnGen's `cs_log10bf`) is
  not stored. Check a source value against the helper before reusing it: SLE-map's
  `component_region_logbf` agreed to within 2e-4.
- **Three kinds of effect, kept apart.** `reportedBeta`/`reportedStandardError`: the marginal
  effect as reported, per allele. `conditionalBeta`/`conditionalStandardError`: the method's own
  posterior, on its own scale; add the source and its scale to the list in the docstring.
  `rescaled*`: leave null.
- **Effect allele.** `variantId` is `chromosome_position_ref_alt` on GRCh38 and the effect is
  for `alt`. Flip `beta` and the allele frequency where the source reports the other allele.
  Use `normalize_chromosome` on chromosome labels (`chrX`, `23`).
- **Allele frequency.** Use the effect allele frequency, not a minor allele frequency (FinnGen's
  `maf` is not one). A frequency taken from the source gets
  `CredibleSetVariantQualityCheck.EAF_FROM_SOURCE` in the variant's `qualityControls`.
- **Study index.** One study per trait, or per cell type and gene for a QTL. `studyType` from
  `StudyType` (`.value`). Fill `nSamples`, `initialSampleSize`, `discoverySamples` and
  `ldPopulationStructure` from the cohort's ancestry counts. Publication fields from the paper
  or Crossref. Leave `biosampleId` null unless the source's biosamples are mapped in the
  curation.
- `hasSumstats=false` with top-hit credible sets: add `SUMSTATS_NOT_AVAILABLE` to the study's
  `qualityControls`, or pts drops every top-hit set as `TOP_HIT_AND_SUMMARY_STATS`.
- Block-gzipped inputs: `Session(use_enhanced_bgzip_codec=True)`. Hadoop's own gzip reader
  stops after the first BGZF block without an error.

**Done when** each output column is mapped, or deliberately null with the reason in the step
docstring.

## 3. Write the step

Follow AGENTS.md "Adding a step". In the step class docstring, give a mermaid data-flow from
inputs to outputs and a "Rationale" list: one line per choice from steps 1 and 2. Step outputs:
`study_index_output_path`, `credible_set_output_path`, `credible_set_variant_output_path`.

Tests, with sample files cut from the real input so they exercise its quirks:

- the kept and dropped credible sets for each filter, with the reason in a comment over the data;
- lead choice, `logBayesFactor`, effect columns and sign on known rows;
- the study index fields from the sample;
- the step end to end into `tmp_path`.

Run them with `uv run pytest tests/gentropy/datasource/<source> -n0 -rxs`, then `make check`.

**Done when** tests and `make check` pass and the docs pages build.

## 4. Test on the full input

Run the step on the full input into a timestamped folder under the agreed prefix
(`dataproc-dev-run`). Then check, on a VM:

- source counts against output counts, with every drop explained by a filter;
- unique `CredibleSet.id`, unique `(credibleSetId, variantId)`, unique `studyId`;
- every credible set has a study and members; SuSiE member posteriors sum to between 0.95
  and 1;
- alleles against the gnomAD v4.1 variant index: match rate, matches only after a swap, and
  effect allele frequency against the ancestry-weighted gnomAD frequency (correlation, and the
  rows more than 0.2 off, by region: MHC is expected);
- if an earlier version of this source exists, compare credible sets by member set and lead,
  and explain each class of difference.

Put the numbers in the PR under "Testing". An image (an EAF-vs-gnomAD scatter) has to be
dragged into the PR by the user: `gh` cannot upload images.

**Done when** every check has a number and every difference has an explanation.

## 5. Hand over to the pipeline

The step runs in production from a staging DAG in pipeline
(`orchestration/src/orchestration/dags/<dag_id>/config.yaml`), pinned with `gentropy_ref`, and
pts reads its output once the source is added to the `study` and `credible_set` steps of
`pts/config.yaml`. Both are pipeline PRs: list them in the gentropy PR and leave them to the
user. While the gentropy PR is open the DAG can pin its head commit; switch to the release tag
before merge. Test-running the DAG is pipeline's `staging-dag-run` skill.

**Done when** the PR names the pipeline changes it needs.
