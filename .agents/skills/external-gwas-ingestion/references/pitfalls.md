# Pitfalls of an external GWAS run

Each of these happened on a real run. **SILENT** marks those that give plausible wrong numbers
instead of an error. Environment pitfalls (Dataproc, requester pays, HDFS paths, notebooks) are
in `dataproc-dev-run`.

## Harmonisation

### SILENT: a strand-flipped liftover block

On the first dataset, 288 variants above chr11:54.5 Mb matched gnomAD only after complementing,
and every one of their rsIDs agreed: the positions were right and the strand was wrong. 57 of
them were strand-ambiguous, matched either way, and would have gone in with a mirrored `beta`
and allele frequency. Nothing downstream would have caught them.

The mirror test found them: among informative variants (reference frequency outside 0.35 to
0.65), the share whose frequency is closer to `1 - reference`. It went from 5.93% to 0.00%, and
the frequency correlation from 0.882 to 0.996, after repair. Repair by letting unambiguous
variants vote per region and ambiguous ones take the strand of the nearest informative one.

Always ask which tool made the GRCh38 positions.

### p-values of exactly zero

They are underflow. Recover them from z squared. On the first dataset the credible-set level P
and Z were both capped for 301 rows and could not be recovered, while the lead table was fine:
check both.

### Non-breaking spaces in number columns

`'2:157657998\xa0'` raises on `astype("int64")`. Strip, and assert instead of `dropna`: all four
affected rows were genome-wide significant leads.

## Datasets

### SILENT: top hits without `SUMSTATS_NOT_AVAILABLE`

A study with `hasSumstats=false` needs `SUMSTATS_NOT_AVAILABLE` in its `qualityControls`, set by
hand. pts flags a `TOP_HIT` credible set of a study without it as `TOP_HIT_AND_SUMMARY_STATS`,
an excluding flag. On the first run this lost every PICS credible set.

### SILENT: keys change between stages

Clumping, PICS and `CredibleSet.from_members` each hash their own key, and the credible set key
includes the method and locus bounds. A join across stages on the key returns nulls without an
error. Join on `studyId` and `leadVariantId`.

### Counts of credible sets are not counts of signals

When a provider gives both SuSiE sets and lead variants, the PICS sets from the leads can
restate SuSiE signals. pts flags a non-SuSiE set as `EXPLAINED_BY_SUSIE` when one of its members
lies in the locus of a SuSiE set of the same study, so it needs `locusStart` and `locusEnd` on
the SuSiE sets: fill them from the provider's fine-mapping regions. The first dataset had no
regions, and about 108 of its 291 sets were redundant. Say so wherever a count appears.

## Colocalisation

- Use `coloc_pip_ecaviar` (pts `colocalisation`), which gives H4 and CLPP in one pass and works
  without Bayes factors. Classical coloc needs log Bayes factors and drops every PICS set.
- Filter the release credible sets to those sharing a tag variant with the new study before
  colocalising: it is exact, and turns hours into minutes.

## VEP and the variant index

These held for gentropy's VEP parser on the first run. pts now runs VEP in its `variant` step;
check that its flags still matter the same way before relying on this.

- Transcript consequences were filtered to `canonical == 1` first, then rows with a null
  `consequenceScore` or `distanceFromFootprint` were dropped. Without `--canonical` every
  consequence goes, and all VEP and distance features are null, with no error.
- Without `--distance 500000`, VEP's 5 kb default drops nearly every transcript.
- **SILENT**: without the `TSSDistance` plugin (`both_direction=1`), transcripts survive with a
  null TSS distance, and only the four TSS features go null.

Check `max(distanceFromFootprint) == 500000` and the null rate of `distanceFromTss` on the new
variants.

## Reporting

- **Recompute before you write.** On the first run two limitations stated as serious were
  negligible once measured (credible set confidence ranked last of 31 features by SHAP; every
  colocalisation feature contributed under 0.012), and one table carried counts from another
  filter than its header said.
- **Pin the model and the features.** The model and its feature list change between releases.
  State the release, the pts version and the features list once, prominently.
