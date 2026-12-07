# Prism run status

`/show_me_prism_run_status <workflow> [YYYY-MM-DD]` in Claude Code shows one day's runs of a chain
of Prism models and Custom Jobs V2: a card per model or job (status, scheduled, start, end, run time,
steps), and a timeline of every step, in IST.

```
/show_me_prism_run_status lig_sc 2026-12-01
```

## How it works

1. `workflows.yaml` defines each workflow as stages of models and custom jobs. Prism doesn't store
   model → model lineage, and job-level lineage isn't in any table, so the chain lives here.
2. `prism_status.py sql` writes the Trino SQL. Claude runs it through the Superset connector
   (no Prism login or VPN needed) and saves the results as JSON.
3. `prism_status.py render` turns the results into one self-contained HTML page.

## Data sources (Trino, `delta.silver`)

| What | Tables |
|---|---|
| Model runs | `dpcon_metastore__model_jobs` + `dpcon_metastore__model_job_status_log` |
| Custom job runs | `di_metastore__prism_custom_job_runs` + `di_metastore__prism_custom_job_status_log` |
| Step names | `dpcon_metastore__model_step`, `di_metastore__prism_custom_job_steps` |
| Names, schedules | `dpcon_metastore__models`, `di_metastore__prism_custom_jobs` (cached for a day in `.cache/`) |

Rules, checked against the Prism UI for model 83402 (3–7 Dec 2026, start exact, end within 2 s):

- Run start = the epoch ms after `_` in the instance id (`83402_1796585406795`).
- Step start/end = `ts_ms` (UTC epoch ms) of the `STARTED` and `SUCCESS` / `FAILURE` events.
  `INTERMEDIATE_FAILURE` followed by `STARTED` is a retry.
- Don't use `created_datetime` in the model tables: it is shifted by 11 hours.
- `year` / `month` / `day` partitions are UTC dates, and Trino requires a filter on them.
- Prism cron schedules are in IST.
- The silver copy lags Prism by a few hours, so runs in progress may not show yet.

## Run it by hand

```bash
python3 prism_status.py list
python3 prism_status.py sql lig_sc --date 2026-12-01 --outdir out/
# run out/runs.sql (and out/meta.sql, if written) in Trino; save each result as
# {"columns": [...], "rows": [...]}
python3 prism_status.py meta lig_sc --result out/meta.json --year 2026 --outdir out/
python3 prism_status.py render lig_sc --date 2026-12-01 --runs out/runs.json
```

Needs Python 3.9+ and PyYAML.
