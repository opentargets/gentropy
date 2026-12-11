---
name: external-gwas-ingestion
description: Take fine-mapped credible sets or lead variants of a GWAS that is not in Open Targets, harmonise and check them in gentropy, colocalise them and prioritise genes with the release's pts steps, and write a report and tables for the data provider.
---

# External GWAS: credible sets to colocalisation, L2G and a report

First done for the FinnGen + Regeneron glucose meta-analysis (August 2026, 291 credible sets).
Since then validation, the variant index (VEP), colocalisation and L2G moved from gentropy to
pts. The gentropy half below has been run; the pts half has not yet been run this way: record
what you find in this skill.

Read `references/pitfalls.md` before writing code. Roughly half the first run went on defects
listed there.

## The rule: nothing large on the laptop

gnomAD (a 32 GiB variant index, a 51 GiB LD index), the release and VEP are read in the cloud,
in region, on a VM or cluster (`dataproc-dev-run`). The laptop writes code, submits runs, and
builds the report and tables from small summary files copied back.

## Inputs

Collect these before starting, and ask the user for anything missing:

| Input                              | Notes                                                                                                        |
| ---------------------------------- | ------------------------------------------------------------------------------------------------------------ |
| Credible sets and/or lead variants | Ask for the genome build, the strand, and which tool made the GRCh38 positions if they were lifted over      |
| Fine-mapping method                | Method, coverage, and whether it used an in-sample or reference LD. This decides what the analysis can claim |
| Study metadata                     | Trait, EFO term, sample sizes, cases and controls, ancestries, cohorts, whether summary statistics exist     |
| Open Targets release               | One release for everything: target index, variant inputs, colocalisation partners, L2G model                 |
| Output prefix                      | e.g. `gs://genetics-portal-dev-analysis/<user>/<project>/`. Nothing is written elsewhere                     |
| GCP project                        | `open-targets-genetics-dev`, for requester-pays buckets                                                      |

Read the study metadata out of the provider's documents if the user does not give it, and show
it to the user before it goes into the study index. Propose the EFO term and confirm it.

**Done when** every row has a value the user confirmed.

## 1. Harmonise to GRCh38 and gnomAD alleles

- Build `variantId` (`chromosome_position_ref_alt`, GRCh38) from the source columns. Strip
  whitespace (non-breaking spaces have turned up in position columns) and assert on parse
  failures rather than dropping rows.
- Join to gnomAD v4.1 at the exact input positions (`read_gnomad_variants` in
  `scripts/harmonisation_qc.py`). Resolve orientation: direct match, swapped alleles (flip
  `beta` and the frequency), complemented (strand), both.
- Run every check in `scripts/harmonisation_qc.py`: `join_fanout_check` after each join,
  `match_rate_report`, `rsid_concordance_report`, `af_concordance_report`, `mirror_test`,
  `plot_af_concordance`, `per_credible_set_integrity`. Keep the plot: a local flipped block shows
  on it and barely moves the correlation.
- Recover p-values reported as exactly 0 from z (or beta/SE), and check whether the credible-set
  level values are capped too.

**Stop and tell the user** if the mirror test shows ambiguous variants mirrored more often than
unambiguous ones, or if the frequencies disagree with what the provider documented.

**Done when** match rate, swaps, complements, mirror rate, frequency correlation and lost
posterior mass are recorded, and the plot is saved.

## 2. Build the datasets

- **Credible sets**: `CredibleSet.from_members` (see `new-datasource-ingestion`, step 2, for
  the column rules: Bayes factor definition, effect columns, effect allele). `fineMappingMethod`
  from `FinemappingMethod` by `.value`.
- **Lead variants only**: a study locus per lead, LD annotation and clumping
  (`ld_based_clumping.py`, which takes the LD population from the study index), then PICS
  (`pics.py`, which skips leads above the GWAS significance threshold). Read both for the
  current inputs: their API changed since the first run.
- **SuSiE sets**: fill `locusStart` and `locusEnd` from the provider's fine-mapping regions.
  pts needs them to flag PICS sets that restate a SuSiE signal (`EXPLAINED_BY_SUSIE`).
- **Study index**: one row. Take `ldPopulationStructure` and `discoverySamples` from the
  ancestry breakdown. With no summary statistics, set `hasSumstats=false` and put
  `SUMSTATS_NOT_AVAILABLE` in `qualityControls` (`StudyQualityCheck`): otherwise pts drops every
  `TOP_HIT` credible set as `TOP_HIT_AND_SUMMARY_STATS`.
- Credible sets from SuSiE and PICS on the same study are one study at two stages: one study
  index row, two credible set datasets.
- `CredibleSet.id` hashes the locus bounds and the method, so it changes between stages. Join
  across stages on `studyId` and `leadVariantId`.

**Done when** the three datasets are written under the prefix, keys are unique, and every credible
set has a study and members.

## 3. Validate, annotate, colocalise and score in pts

pts owns all of this, so run its steps, not old gentropy steps, to match the release. Follow
pipeline's `unified-pipeline-run` skill, `references/steps-outside-airflow.md`: build the step
configs with orchestration, pointed at a test folder under the prefix, and copy the release
inputs each step needs into it.

- Add the study to the `study` step sources and a `gwas/<name>` entry to the `credible_set`
  step's `foreach` and validation sources in the test config.
- Keep each step's input small. The release steps run on everything; you need only the new
  study and what it touches:
  - `variant` (runs VEP): only the new credible set variants. New variants are in no release
    variant index, and every L2G distance and consequence feature needs them.
  - `colocalisation`: the new credible sets plus the release credible sets that share a tag
    variant with them. Coloc of a pair uses only the two sets, so this is exact. Keep only pairs
    with the new study; check no release-vs-release pair is left.
  - L2G feature matrix: pts once pipeline #475 merges. Until then gentropy's
    `locus_to_gene_feature_matrix`, which #1367 removed from `dev`: run it from a commit before
    #1367 (`7262ee45`). Give it the release credible sets plus the new ones, not the new ones
    alone: the colocalisation features find each QTL partner's gene in that input, so without
    the release sets every colocalisation feature is null. Keep only the new study's rows of
    the matrix.
  - `l2g_predict` with the release's trained model. Not checked: where a release run keeps the
    model. Look under `gs://open-targets-pipeline-runs/<run>/`.
- Use the features list from `pts/config.yaml` (`features_list`) of the pts version that made
  the release, and record it.

**Done when** each step's output counts are recorded: credible sets kept and excluded with reasons,
colocalisations by partner type, genes scored per credible set.

## 4. Report and tables

See `references/report.md`. The report is plain English for the provider; every number in it
is recomputed from the final outputs.

**Done when** the PDF and tables are built and the cluster or VM is gone.
