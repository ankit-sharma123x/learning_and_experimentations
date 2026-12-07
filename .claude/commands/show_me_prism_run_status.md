---
description: Show a Prism workflow's model and custom-job runs for a day as a timeline page
argument-hint: <workflow> [YYYY-MM-DD]
---

Show the Prism run status for: `$ARGUMENTS`

The first word is a workflow name from `prism_run_status/workflows.yaml`, the optional second is
a date (`YYYY-MM-DD`, IST; default today in IST). The data comes from Trino through the Superset
connector (`execute_sql`), so no Prism login or VPN is needed.

Steps:

1. If no workflow was given, or it is not in `workflows.yaml`, run
   `python3 prism_run_status/prism_status.py list`, show the list and stop.

2. Pick an output folder: your scratchpad if you have one, else `prism_run_status_out/` in the repo
   (it is git-ignored). Run:
   `python3 prism_run_status/prism_status.py sql <workflow> --date <date> --outdir <dir>/<workflow>_<date>`
   It prints JSON with `runs_sql`, `meta_sql` (null when names and schedules are cached) and `meta_year`.

3. Run the text of `runs_sql` with the Superset `execute_sql` tool: `database_id` 2 (Presto Prod),
   `limit` 5000. Write the tool's `result` object, unchanged (`{"columns": [...], "rows": [...]}`),
   to `runs.json` in the same folder. If the call times out, retry once.

4. If `meta_sql` is not null: run it the same way, write the result to `meta.json`, then run
   `python3 prism_run_status/prism_status.py meta <workflow> --result <dir>/meta.json --year <meta_year> --outdir <same dir>`.
   If that prints a new `meta_sql` (models created in an earlier year), repeat this step with it and
   its `meta_year`, until `meta_sql` is null.

5. Run `python3 prism_run_status/prism_status.py render <workflow> --date <date> --runs <dir>/runs.json`.
   It prints one line per model or job and the path of the HTML page.

6. Send the HTML page to the user with `SendUserFile` (`display: "render"`). In the reply, give the
   per-item lines as a short list (status, start → end, run time, any failed or running step), and
   the `data_as_of` time. If the date is today or yesterday, say that the silver copy of the Prism
   metastore lags Prism by a few hours, so runs after `data_as_of` are not shown yet, and the live
   state is in the Prism UI. Keep it brief.

Notes:
- Do not hand-edit SQL partition filters: Trino rejects these tables without a year/month/day filter,
  and the script already covers the UTC partitions a run on the IST date can touch.
- The page holds internal data; do not publish it anywhere public.
- To add or change a workflow, edit `prism_run_status/workflows.yaml`.
