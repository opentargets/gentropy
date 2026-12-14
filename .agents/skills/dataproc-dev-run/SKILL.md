---
name: dataproc-dev-run
description: Run gentropy steps or notebooks on real data from a laptop, on a dev Dataproc cluster or a self-deleting VM, to test a PR or produce a one-off dataset, and check the output.
---

# Running gentropy on Google Cloud for development

For a staging DAG (ingestion, fine-mapping) or the unified pipeline, use pipeline's
`staging-dag-run` and `unified-pipeline-run` skills instead. This skill is for running gentropy
yourself: a step on a PR branch, a chain of steps, or an analysis notebook.

Pass `--project open-targets-genetics-dev --region europe-west1` (or `--zone`) to every
`gcloud dataproc` and `gcloud compute` command: the gcloud default project may be another one,
and then a leaked cluster lists as nothing.

## Pick the machine

| Input                                           | Use                                     |
| ----------------------------------------------- | --------------------------------------- |
| Test samples, a few MB                          | local Spark, `uv run gentropy step=...` |
| Up to a few hundred GB, one step or a QC script | a self-deleting VM, Spark `local[*]`    |
| Larger, hail steps, or matching production      | a Dataproc cluster                      |

A VM is cheaper and has fewer failure modes than a cluster: an `n2-highmem-16` or `-32` with a
500 GB `pd-standard` disk ran the SLE-map and FinnGen multiome PR checks in 8 and 14 minutes. Copy inputs
to the VM's disk with `gcloud storage cp` rather than reading `gs://` from local Spark.

## Before a run

- **Agree the output prefix with the user.** Write and delete only under it, e.g.
  `gs://genetics-portal-dev-analysis/<user>/<project>/<timestamp>/`. Never write to a source
  bucket or a release. Check the folder is empty: `gcloud storage ls "<folder>/**"`.
- **Log in twice.** `gcloud auth login` covers `gcloud storage` and `gcloud compute`;
  `gcloud auth application-default login` covers `gcsfs` and the Python clients. A run that dies
  with `Reauthentication failed. cannot prompt during non-interactive execution` needs the user
  to log in again.
- **Push the code first.** The cluster init action installs gentropy from GitHub at
  `GENTROPY_REF`; a VM installs it from a `git archive` you upload. Uncommitted changes reach
  neither. Check `git rev-parse <ref>` equals `git rev-parse origin/<ref>`.
- **Check quota.** `pd-ssd` and `pd-balanced` bill against `SSD_TOTAL_GB`, which team clusters
  often exhaust (`Insufficient 'SSD_TOTAL_GB' quota. Requested 200.0, available 12.0.`).
  `pd-standard` bills against `DISKS_TOTAL_GB`. Use `pd-standard` of at least 500 GB: its IOPS
  scale with size.

  ```sh
  gcloud compute regions describe europe-west1 --project open-targets-genetics-dev --format='value(quotas)'
  ```

**Done when** both logins work, the ref is pushed, the output folder is empty and the quota
covers the machine.

## A self-deleting VM

`scripts/vm_launch.sh` and `scripts/vm_startup.sh` are a working template: Debian 12, Java 17,
uv, gentropy from an uploaded `git archive`, one run, logs and a `DONE` or `FAILED` marker
uploaded, then the VM deletes itself. `--max-run-duration` with
`--instance-termination-action=DELETE` is the backstop if the script hangs.

```sh
# from the gentropy checkout; the commit need not be pushed, its archive is uploaded
.agents/skills/dataproc-dev-run/scripts/vm_launch.sh <user>-<task> <prefix> <commit> run.sh
```

`run.sh` is yours: it copies inputs to `$W`, runs `$W/venv/bin/gentropy step=...` or a QC
script, and copies results to `$PREFIX`. Exit non-zero on any failure.

- Set `SPARK_LOCAL_IP=127.0.0.1`, and `PYSPARK_PYTHON` and `PYSPARK_DRIVER_PYTHON` to the venv
  python.
- Run any script that reads downloaded data with `python -I`.
- Read requester-pays buckets (`gs://open-targets-data-releases`, `gs://gnomad_data_2`) with
  `gcloud storage cp --billing-project=open-targets-genetics-dev`.

**Done when** the marker exists and `gcloud compute instances list --project
open-targets-genetics-dev --filter="name~<user>"` lists nothing.

## A Dataproc cluster

Script it as create, run, delete in an `EXIT` trap, so the cluster goes on success, failure and
Ctrl-C. Run only the steps asked for, and delete the cluster as soon as the outputs exist:
summaries and plots are made afterwards from copied outputs, not on the cluster.

`make create-dev-cluster` sets most of what is needed, but its `utils/clean_status.sh` gate exits
on any untracked file, and it has no `--max-age`. Calling `gcloud dataproc clusters create`
directly works; keep these flags from the Makefile and add the last three:

```sh
gcloud dataproc clusters create <name> --project open-targets-genetics-dev --region europe-west1 \
  --image-version 2.2 \
  --metadata="GENTROPY_REF=<pushed branch, tag or sha>" \
  --initialization-actions=<gs:// copy of utils/install_dependencies_on_cluster.sh at that ref> \
  --public-ip-address \
  --master-boot-disk-type pd-standard --worker-boot-disk-type pd-standard --worker-boot-disk-size 500 \
  --labels team=open-targets,subteam=gentropy,created_by=<user> \
  --max-age 2h
```

- **`--public-ip-address` is required.** Without it the init action dies on `pip install uv`
  with `Network is unreachable`.
- **`--max-idle` does not protect you.** Dataproc measures idleness by YARN applications: a
  `local[*]` session in a notebook registers none, so a busy cluster can be deleted mid-run,
  and a parked kernel can keep one alive. Always set `--max-age`.
- **The init action in `gs://genetics_etl_python_playground/initialisation/` is whatever was
  last synced**, not your branch's copy. Upload the one at your ref.
- `--single-node` suits small inputs; it cannot take an autoscaling policy or secondary workers.
- Steps that read block-gzipped TSVs (`use_enhanced_bgzip_codec=True`) need the cluster property
  `spark:spark.jars.packages=org.seqdoop:hadoop-bam:7.10.0`; the session adds it too late for
  `spark-submit`. Keep the codec on: Hadoop's own gzip reader stops after the first BGZF block,
  silently.

### Running on the cluster

`gcloud compute ssh` to the master can fail with `Permission denied (publickey)` even when the key
matches project metadata. Submit shell through the Dataproc API instead; it runs as root:

```sh
gcloud storage cp run_steps.sh <prefix>/code/run_steps.sh
gcloud dataproc jobs submit pig --cluster <name> --project open-targets-genetics-dev --region europe-west1 \
  -e "sh gcloud storage cp <prefix>/code/run_steps.sh /tmp/run_steps.sh; sh bash /tmp/run_steps.sh"
```

One `sh bash <script>` lets the script's `set -euo pipefail` govern and its exit code fail the job.
In the script:

- gentropy is at `/opt/conda/default/bin/gentropy` (the init action installs into the system
  python, not Jupyter's). Align pyspark with the cluster's Spark first:

  ```sh
  SPARK_VER=$(/usr/lib/spark/bin/spark-submit --version 2>&1 | grep -oE "version [0-9]+\.[0-9]+\.[0-9]+" | head -1 | awk '{print $2}')
  /opt/conda/default/bin/python -m pip install --quiet "pyspark==$SPARK_VER"
  ```

- Run each step with `step.session.write_mode=overwrite`, `step.session.log_level=INFO` and
  `hydra.run.dir=/tmp/logs/<step>`, tee its output, and upload `/tmp/logs` from an `EXIT` trap.
- Quote list and path overrides for Hydra: `"step.paths=[\"gs://a\",\"gs://b\"]"`.

### Spark on Dataproc

- **The default filesystem is HDFS.** A bare path given to a Spark reader resolves to
  `hdfs://<cluster>-m/...` (`[PATH_NOT_FOUND]`). Use `gs://` or `file:///`.
- **Requester-pays buckets** need, through `extended_spark_conf`:

  ```python
  "spark.hadoop.fs.gs.requester.pays.mode": "CUSTOM",
  "spark.hadoop.fs.gs.requester.pays.buckets": "open-targets-data-releases,gnomad_data_2",
  "spark.hadoop.fs.gs.requester.pays.project.id": "open-targets-genetics-dev",
  ```

  Not `Session(add_gcs_connector=True)`: Dataproc ships its own connector. Probe one small read
  early rather than ten cells in (`Bucket is a requester pays bucket but no user project provided`).

- Set `spark.driver.memory` in a notebook session; the 1 GB default runs out of memory on
  credible set arrays.

### Notebooks on the cluster

- `jupyter nbconvert --execute` saves no outputs when a cell raises, so a trap uploads the
  unexecuted notebook. Use `--allow-errors`, then fail the run yourself if any output has
  `output_type == "error"`.
- A JVM `OutOfMemoryError` surfaces as `ConnectionRefusedError: [Errno 61]`; grep the log for
  the real cause. A failed run can leave the previous run's outputs in place: check timestamps.
- `DataFrame.persist()` failed in a notebook kernel on a dev cluster, and aligning pyspark did
  not fix it; `gentropy` CLI steps on staging clusters persist fine. The error:

  ```
  py4j.Py4JException: Constructor org.apache.spark.storage.StorageLevel([Boolean, Boolean, Boolean, Boolean, Integer]) does not exist
  ```

  If it happens, patch `DataFrame.persist` to call `cache()` for the session. Do not unset `SPARK_HOME` to use pyspark's own jars: they lack the
  GCS connector.

**Done when** every job ended, and both of these list nothing of yours:

```sh
gcloud dataproc clusters list --project open-targets-genetics-dev --region europe-west1
gcloud compute instances list --project open-targets-genetics-dev --filter="name~<user>"
```

## Checking the output

A green step is not evidence. Check the data:

- Count rows in, rows out, and what each filter dropped. Compare with the previous run or the
  numbers in the PR.
- Keys are unique: `CredibleSet.id`, `(credibleSetId, variantId)`, `StudyIndex.studyId`.
- Every credible set has a study and at least one variant; every variant has a credible set.
- For SuSiE sets, member posterior probabilities sum to between 0.95 and 1. PICS, top-hit and
  purity-trimmed sets can fall outside.
- Alleles against gnomAD v4.1 (`gs://gnomad_data_2/v4.1/variant_index`, requester pays): match
  rate, swaps, and effect allele frequency against the matching ancestry.
- Before believing a zero ("0 rows flagged"), run a control that should return something.
- Read outputs with `duckdb` or polars on a copied sample, not at full scale on the laptop.

**Done when** each number above is recorded with the run, and the machine is gone.
