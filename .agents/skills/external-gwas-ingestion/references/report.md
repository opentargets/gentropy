# Report and tables for the data provider

Build them on the laptop from small summary tables copied from the prefix, not on the cluster.
Keep prioritisation rules and thresholds in the report builder, so changing them is a local
rerun.

## Gene prioritisation rule

Unless the user gives another: report every gene with an L2G score of at least 0.5; if none
reaches 0.5, the single best gene if it scores at least 0.1; otherwise no gene for that
credible set. State the rule in the report.

## Tables

One xlsx per topic (harmonised credible sets, colocalisation, prioritised genes, and anything
else the user asks for). The first sheet of each is a legend: every column, what it means, its
units, and the shared limitations.

## Report

A short PDF for a reader who is not a gentropy user:

- Versions once, at the top: Open Targets release, pts version, L2G features list, VEP release,
  gnomAD version.
- What was done, in plain English, and what was found, with numbers recomputed from the outputs.
- Harmonisation evidence: match rates, strand repairs, the frequency plot.
- Limitations that follow from the inputs: fine-mapping method and LD reference, redundant
  credible sets, variants lost in harmonisation, studies without summary statistics.
- "Credible set" for a dataset row, "signal" for the biological signal; do not mix them.

Leave out local file paths, gentropy and pts internals, function names, and the history of the
run (what failed, which model was not used).

Show the user the draft before anything is sent.
