# AGENTS.md

**gentropy** is the Open Targets PySpark library for post-GWAS analysis. It turns external
GWAS and molecular QTL results into Open Targets datasets: study indexes, summary statistics,
credible sets. Each step is a class run by the `gentropy` CLI (Hydra), mostly on Dataproc.

## What lives where

The release is built in [opentargets/pipeline](https://github.com/opentargets/pipeline)
(pis, pts, orchestration). pts has no dependency on gentropy: it reads gentropy outputs as
parquet and owns everything downstream of them.

- **gentropy owns** datasource ingestion, summary statistics harmonisation and QC, clumping,
  fine-mapping (SuSiE, PICS), the gnomAD variant index, the LD index (Pan-UKBB and FinnGen R12),
  and the dataset classes and schemas (`src/gentropy/assets/schemas/`). Staging DAGs in
  `pipeline/orchestration/src/orchestration/dags/<dag_id>/` run these steps, each pinned to a
  gentropy ref (`gentropy_ref` in the DAG's `config.yaml`).
- **pts owns** study and credible set validation and QC flags, the variant index (it runs VEP),
  credible set annotation, colocalisation, the biosample index, L2G training, prediction,
  split, SHAP, evidence and associations.
- **L2G has moved out.** #1367 removed the L2G steps and layer from gentropy. pts builds the
  effector gene list and training set; until pipeline #475 merges, the feature matrix still
  runs from a gentropy ref before #1367. Do not build new L2G work on gentropy; it belongs in
  pts.

A step pts already owns is not run from gentropy any more, even if its class is still here:
check `pts/config.yaml` before relying on one. A change to a schema that pts reads
(`study_index`, `credible_set`, `credible_set_variant`) needs a matching change in pipeline's
`pts/src/pts/schemas/` and `datamodels/`: list it in the PR, don't make it from a gentropy
task.

## Commands

```sh
make setup-dev                       # uv sync --all-groups --frozen, pre-commit hooks
uv run gentropy step=<step_name> step.<arg>=<value> ...
make check                           # ruff + pydoclint
make test                            # full suite, doctests included
uv run pytest tests/gentropy/datasource/sle_map -n0 -rxs
```

- Tests start local Spark. On macOS set `SPARK_LOCAL_IP=127.0.0.1` (`Too large frame`
  otherwise). In a git worktree, also `unset VIRTUAL_ENV` and set
  `PYSPARK_PYTHON=$PWD/.venv/bin/python`: workers otherwise start another python and fail with
  `PYTHON_VERSION_MISMATCH`.
- `pytest` collects doctests from `src/gentropy` (`--doctest-modules`): a docstring example
  is a test.
- `test_cli` needs `HYDRA_FULL_ERROR=1` locally.
- Relock with the uv version pinned in `.pre-commit-config.yaml` (`uv-pre-commit` rev). Other
  uv versions rewrite the lockfile format.

## Adding a step

1. A `StepConfig` dataclass in `src/gentropy/config.py`, whose `_target_` names the step
   class, registered with `cs.store(group="step", name="<step_name>", node=...)`.
2. The step class in `src/gentropy/<step_name>.py`. Its docstring is the step's documentation: a
   mermaid data-flow diagram and the reasoning behind each choice.
3. Logic in `src/gentropy/datasource/<source>/` (parsing a source) or `src/gentropy/method/`.
4. Docs pages under `docs/python_api/` (`steps/`, `datasources/<source>/` with a `.pages` file,
   plus a line in `_datasources.md`).
5. Tests with small sample files in `tests/gentropy/data_samples/<source>/`.

`docs/development/contributing.md` has the longer checklist. A new datasource is the
`new-datasource-ingestion` skill.

## Conventions

- Use gentropy's own API over raw Spark: `Dataset.from_parquet`, enum `.value` over string
  literals (`FinemappingMethod.SUSIE.value`), existing helpers in `gentropy.common`.
- Docstrings are Google style with every argument typed and a `Returns:` section; `pydoclint`
  and `interrogate` (95%) run in pre-commit.
- Code comments say what the code does. Rationale, measurements and rejected options go in the
  commit message and PR description.
- Branch from `dev`, PR to `dev`. Pre-commit refuses commits on `dev` and `main`.
- Conventional commits with a scope (`fix(eqtl_catalogue): ...`, `feat(sle_map): ...`);
  commitlint checks them. `!` marks a breaking change.

## Skills

Task guides live in `.agents/skills/<name>/SKILL.md` (`.claude/skills` links to the same
folder):

- `dataproc-dev-run`: running gentropy steps or notebooks on a dev Dataproc cluster or a
  self-deleting VM, and checking the output.
- `new-datasource-ingestion`: adding a step that ingests a new GWAS or QTL source into the study
  index and credible set schemas.
- `external-gwas-ingestion`: taking credible sets or lead variants from outside Open Targets
  through harmonisation and QC, then colocalisation and L2G in pts, to a report.

Running a staging DAG or the unified pipeline is covered by pipeline's own skills
(`staging-dag-run`, `unified-pipeline-run`).

These guides are living documents, written from real runs. Anyone can change them: when a
run hits a new pitfall, or a step moves between gentropy and pts, update the skill in a PR.
