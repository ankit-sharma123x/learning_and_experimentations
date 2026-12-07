#!/usr/bin/env python3
"""Prism run status: build the Trino SQL for a workflow, then render the
results as one self-contained HTML page.

    python3 prism_status.py list
    python3 prism_status.py sql    <workflow> [--date YYYY-MM-DD] [--outdir DIR]
    python3 prism_status.py meta   <workflow> --result meta.json --year YYYY [--outdir DIR]
    python3 prism_status.py render <workflow> [--date YYYY-MM-DD] --runs runs.json [--out page.html]

The SQL reads the Prism metastore copies in Trino (`delta.silver`):
  models : dpcon_metastore__model_jobs + dpcon_metastore__model_job_status_log
  jobs   : di_metastore__prism_custom_job_runs + di_metastore__prism_custom_job_status_log
Rules checked against the Prism UI (model 83402, 3-7 Dec 2026):
  * run start  = epoch ms after the "_" in the instance id (exact match to UI)
  * step times = ts_ms of the STARTED / SUCCESS / FAILURE rows (UTC epoch ms)
  * never use the models' created_datetime: it is shifted by 11 hours
  * the year/month/day partitions are UTC dates, and Trino needs a filter on them
  * schedules (cron) are in IST
"""
from __future__ import annotations

import argparse
import datetime as dt
import html
import json
import os
import sys
from collections import defaultdict

import yaml

HERE = os.path.dirname(os.path.abspath(__file__))
IST = dt.timezone(dt.timedelta(hours=5, minutes=30))
UTC = dt.timezone.utc
PRISM = "https://front-p.prism.meeshogcp.in/app"
SCHEMA = "delta.silver"


# ----------------------------------------------------------------- config ---

def load_workflows(path=None):
    with open(path or os.path.join(HERE, "workflows.yaml")) as f:
        return yaml.safe_load(f)["workflows"]


def get_workflow(name, path=None):
    wfs = load_workflows(path)
    if name not in wfs:
        sys.exit(f"Unknown workflow '{name}'. Known: {', '.join(sorted(wfs))}")
    wf = wfs[name]
    stages = []
    for stage in wf["stages"]:
        items = []
        for it in stage:
            if "model" in it:
                items.append(("model", str(it["model"])))
            elif "job" in it:
                items.append(("job", str(it["job"])))
            else:
                sys.exit(f"Bad item {it!r} in workflow {name}: use model: or job:")
        stages.append(items)
    return wf.get("title", name), stages


def ids_of(stages, kind):
    seen = []
    for stage in stages:
        for k, i in stage:
            if k == kind and i not in seen:
                seen.append(i)
    return seen


# -------------------------------------------------------------------- SQL ---

def ist_day_bounds_ms(day: dt.date):
    lo = dt.datetime.combine(day, dt.time(0, 0), IST)
    hi = lo + dt.timedelta(days=1)
    return int(lo.timestamp() * 1000), int(hi.timestamp() * 1000) - 1


def partition_filter(day: dt.date, alias: str = "") -> str:
    """UTC-date partitions that can hold events for runs started on IST `day`
    (the day before, the day, and the day after, for runs that cross midnight)."""
    p = f"{alias}." if alias else ""
    groups = defaultdict(list)
    for off in (-1, 0, 1):
        d = day + dt.timedelta(days=off)
        groups[(f"{d.year:04d}", f"{d.month:02d}")].append(f"'{d.day:02d}'")
    parts = [f"({p}year = '{y}' AND {p}month = '{m}' AND {p}day IN ({', '.join(ds)}))"
             for (y, m), ds in groups.items()]
    return "(" + " OR ".join(parts) + ")"


def sql_list(ids, quote=True):
    return ", ".join(f"'{i}'" if quote else str(int(i)) for i in ids)


def build_runs_sql(stages, day: dt.date) -> str:
    lo, hi = ist_day_bounds_ms(day)
    models, jobs = ids_of(stages, "model"), ids_of(stages, "job")
    blocks = []
    if models:
        blocks.append(f"""SELECT 'model' AS kind, mj.model_id AS parent_id, mj.model_instance_id AS instance_id,
       mj.step_id AS step_id, ms.step_name, ms.step_order, ms.destination_table,
       mj.job_id AS run_key, l.status, l.ts_ms,
       substr(coalesce(nullif(l.presto_error_txt, ''), nullif(l.status_text, ''), l.status_txt), 1, 400) AS msg,
       l.spark_ui_link AS link
FROM (SELECT DISTINCT model_id, model_instance_id, step_id, job_id
      FROM {SCHEMA}.dpcon_metastore__model_jobs
      WHERE {partition_filter(day)}
        AND model_id IN ({sql_list(models)})
        AND try_cast(split_part(model_instance_id, '_', 2) AS bigint) BETWEEN {lo} AND {hi}) mj
JOIN {SCHEMA}.dpcon_metastore__model_job_status_log l
  ON l.model_job_id = mj.job_id AND {partition_filter(day, 'l')}
LEFT JOIN (SELECT step_id, step_name, step_order, destination_table,
                  row_number() OVER (PARTITION BY step_id ORDER BY ts_ms DESC) AS rn
           FROM {SCHEMA}.dpcon_metastore__model_step
           WHERE year >= '2020' AND model_id IN ({sql_list(models)})) ms
  ON ms.step_id = mj.step_id AND ms.rn = 1""")
    if jobs:
        blocks.append(f"""SELECT 'job', CAST(r.prism_custom_job_id AS varchar), r.prism_custom_job_instance_id,
       CAST(r.prism_custom_job_step_id AS varchar), js.step_name, CAST(js.step_order AS varchar), js.destination_table,
       CAST(r.id AS varchar), l.status, l.ts_ms, substr(l.status_text, 1, 400), CAST(NULL AS varchar)
FROM (SELECT DISTINCT id, prism_custom_job_id, prism_custom_job_instance_id, prism_custom_job_step_id
      FROM {SCHEMA}.di_metastore__prism_custom_job_runs
      WHERE {partition_filter(day)}
        AND prism_custom_job_id IN ({sql_list(jobs, quote=False)})
        AND try_cast(split_part(prism_custom_job_instance_id, '_', 2) AS bigint) BETWEEN {lo} AND {hi}) r
JOIN {SCHEMA}.di_metastore__prism_custom_job_status_log l
  ON l.prism_custom_job_run_id = r.id AND {partition_filter(day, 'l')}
LEFT JOIN (SELECT id, step_name, step_order, destination_table,
                  row_number() OVER (PARTITION BY id ORDER BY ts_ms DESC) AS rn
           FROM {SCHEMA}.di_metastore__prism_custom_job_steps
           WHERE year >= '2020' AND prism_custom_job_id IN ({sql_list(jobs, quote=False)})) js
  ON js.id = r.prism_custom_job_step_id AND js.rn = 1""")
    # How fresh the silver copy is: the newest event in each status log.
    nulls = ", ".join(["CAST(NULL AS varchar)"] * 7)
    blocks.append(f"""SELECT 'freshness', 'model', {nulls}, max(ts_ms), CAST(NULL AS varchar), CAST(NULL AS varchar)
FROM {SCHEMA}.dpcon_metastore__model_job_status_log WHERE {partition_filter(dt.date.today())}""")
    blocks.append(f"""SELECT 'freshness', 'job', {nulls}, max(ts_ms), CAST(NULL AS varchar), CAST(NULL AS varchar)
FROM {SCHEMA}.di_metastore__prism_custom_job_status_log WHERE {partition_filter(dt.date.today())}""")
    return "\nUNION ALL\n".join(blocks)


def build_meta_sql(models, jobs, year: int) -> str:
    """Names, schedules and active flags. dpcon_metastore__models keeps every
    change of a model in the partition of the day the model was created, and a
    scan across all years times out, so models are looked up one year at a time
    (a model missing from `year` is looked up in the year before, next call)."""
    blocks = []
    if models:
        blocks.append(f"""SELECT 'model' AS kind, model_id AS id, max_by(model_name, ts_ms) AS name,
       max_by(schedule, ts_ms) AS schedule, max_by(is_active, ts_ms) AS is_active
FROM {SCHEMA}.dpcon_metastore__models
WHERE year = '{year}' AND model_id IN ({sql_list(models)})
GROUP BY model_id""")
    if jobs:
        blocks.append(f"""SELECT 'job', CAST(id AS varchar), max_by(job_name, ts_ms), max_by(schedule_interval, ts_ms),
       CAST(max_by(is_active, ts_ms) AS varchar)
FROM {SCHEMA}.di_metastore__prism_custom_jobs
WHERE year >= '2020' AND id IN ({sql_list(jobs, quote=False)})
GROUP BY id""")
    return "\nUNION ALL\n".join(blocks)


# ------------------------------------------------------------------ cache ---

CACHE_PATH = os.path.join(HERE, ".cache", "meta.json")
CACHE_TTL = dt.timedelta(hours=24)


def load_cache():
    try:
        with open(CACHE_PATH) as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        return {}


def save_cache(cache):
    os.makedirs(os.path.dirname(CACHE_PATH), exist_ok=True)
    with open(CACHE_PATH, "w") as f:
        json.dump(cache, f, indent=1, sort_keys=True)


def stale_ids(stages, cache):
    """(models, jobs) whose names/schedules are missing or older than a day."""
    now = dt.datetime.now(UTC)
    out = {"model": [], "job": []}
    for kind in out:
        for i in ids_of(stages, kind):
            c = cache.get(f"{kind}:{i}")
            if not c or now - dt.datetime.fromisoformat(c["fetched_at"]) > CACHE_TTL:
                out[kind].append(i)
    return out["model"], out["job"]


# ------------------------------------------------------------------- cron ---

def _cron_field(expr, lo, hi):
    vals = set()
    for part in expr.split(","):
        step = 1
        if "/" in part:
            part, s = part.split("/", 1)
            step = int(s)
        if part in ("*", "?"):
            a, b = lo, hi
        elif "-" in part:
            a, b = (int(x) for x in part.split("-", 1))
        else:
            a = int(part)
            b = hi if step > 1 else a
        vals.update(range(a, b + 1, step))
    return vals


def cron_times_on(cron: str | None, day: dt.date):
    """IST times (HH:MM) at which a 5-field cron fires on `day`. [] if it does not
    fire that day. None if the cron can't be read."""
    if not cron:
        return None
    f = cron.split()
    if len(f) != 5:
        return None
    try:
        mins = _cron_field(f[0], 0, 59)
        hours = _cron_field(f[1], 0, 23)
        doms = _cron_field(f[2], 1, 31)
        months = _cron_field(f[3], 1, 12)
        dows = {d % 7 for d in _cron_field(f[4], 0, 7)}
    except ValueError:
        return None
    if day.month not in months:
        return []
    cron_dow = (day.weekday() + 1) % 7  # cron: 0 = Sunday
    dom_any, dow_any = f[2] in ("*", "?"), f[4] in ("*", "?")
    if dom_any and dow_any:
        fires = True
    elif dom_any:
        fires = cron_dow in dows
    elif dow_any:
        fires = day.day in doms
    else:
        fires = day.day in doms or cron_dow in dows
    if not fires:
        return []
    return [f"{h:02d}:{m:02d}" for h in sorted(hours) for m in sorted(mins)]


# ---------------------------------------------------------------- results ---

def load_result(path):
    with open(path) as f:
        data = json.load(f)
    if "result" in data:
        data = data["result"]
    cols = data["columns"]
    return [dict(zip(cols, row)) for row in data["rows"]]


def to_ist(ms):
    return dt.datetime.fromtimestamp(ms / 1000, IST) if ms is not None else None


TERMINAL = {"SUCCESS", "FAILURE"}


def summarise(runs_rows, cache, stages, day):
    meta = {tuple(k.split(":", 1)): v for k, v in cache.items()}
    fresh = {}
    events = defaultdict(list)  # (kind, parent, instance) -> rows
    for r in runs_rows:
        if r["kind"] == "freshness":
            fresh[r["parent_id"]] = r["ts_ms"]
            continue
        events[(r["kind"], str(r["parent_id"]), r["instance_id"])].append(r)

    def build_run(kind, pid, inst, rows):
        steps = defaultdict(list)
        names = {}
        seen = set()
        for r in rows:
            key = (r["run_key"], r["status"], r["ts_ms"])
            if key in seen:
                continue
            seen.add(key)
            steps[str(r["step_id"])].append(r)
            names[str(r["step_id"])] = (r.get("step_name") or f"step {r['step_id']}",
                                        r.get("step_order"), r.get("destination_table"))
        out_steps = []
        for sid, evs in steps.items():
            evs.sort(key=lambda e: e["ts_ms"])
            starts = [e for e in evs if e["status"] == "STARTED"]
            last = evs[-1]
            if last["status"] == "SUCCESS":
                status = "success"
            elif last["status"] == "FAILURE":
                status = "failed"
            elif last["status"] == "INTERMEDIATE_FAILURE":
                status = "retrying"
            else:
                status = "running"
            ends = [e for e in evs if e["status"] in TERMINAL]
            msgs = [e["msg"] for e in evs if e["status"] in ("FAILURE", "INTERMEDIATE_FAILURE") and e.get("msg")]
            name, order, dest = names[sid]
            out_steps.append({
                "id": sid, "name": name, "order": order, "dest": dest,
                "status": status, "attempts": max(1, len(starts)),
                "start": to_ist(starts[0]["ts_ms"] if starts else evs[0]["ts_ms"]),
                "end": to_ist(ends[-1]["ts_ms"]) if ends and status in ("success", "failed") else None,
                "error": msgs[-1] if msgs else None,
                "link": next((e["link"] for e in reversed(evs) if e.get("link")), None),
            })
        out_steps.sort(key=lambda s: (s["start"], s["name"]))
        try:
            run_start = to_ist(int(inst.split("_", 1)[1]))
        except (IndexError, ValueError):
            run_start = min(s["start"] for s in out_steps)
        st = {s["status"] for s in out_steps}
        if "failed" in st:
            status = "failed"
        elif st & {"running", "retrying"}:
            status = "running"
        else:
            status = "success"
        ends = [s["end"] for s in out_steps if s["end"]]
        return {
            "instance": inst, "status": status, "start": run_start,
            "end": max(ends) if ends and status != "running" else None,
            "first_step": min(s["start"] for s in out_steps), "steps": out_steps,
        }

    data_as_of = to_ist(min(v for v in fresh.values() if v)) if any(fresh.values()) else None
    now = dt.datetime.now(IST)
    out_stages = []
    for stage in stages:
        items = []
        for kind, pid in stage:
            m = meta.get((kind, pid), {})
            runs = [build_run(kind, p, inst, rows) for (k, p, inst), rows in events.items()
                    if k == kind and p == pid]
            runs.sort(key=lambda r: r["start"])
            sched = cron_times_on(m.get("schedule"), day)
            if runs:
                status = runs[-1]["status"]
            elif sched == []:
                status = "not_scheduled"
            else:
                first = None
                if sched:
                    h, mi = map(int, sched[0].split(":"))
                    first = dt.datetime.combine(day, dt.time(h, mi), IST)
                if first and first > now:
                    status = "upcoming"
                elif first and data_as_of and first > data_as_of:
                    status = "not_in_data_yet"
                else:
                    status = "no_run"
            items.append({
                "kind": kind, "id": pid, "name": m.get("name") or f"{kind} {pid}",
                "schedule": m.get("schedule"), "sched_today": sched,
                "active": str(m.get("is_active")).lower() == "true" if m else None,
                "status": status, "runs": runs,
            })
        out_stages.append(items)
    return out_stages, data_as_of


# ----------------------------------------------------------------- render ---

STATUS_LABEL = {
    "success": "Success", "failed": "Failed", "running": "Running", "retrying": "Retrying",
    "upcoming": "Upcoming", "not_scheduled": "Not scheduled", "no_run": "No run found",
    "not_in_data_yet": "Not in data yet",
}


def fmt_t(t, with_sec=True):
    if not t:
        return "–"
    return t.strftime("%H:%M:%S" if with_sec else "%H:%M")


def fmt_dur(a, b):
    if not a or not b:
        return "–"
    s = int((b - a).total_seconds())
    if s < 60:
        return f"{s}s"
    h, rem = divmod(s, 3600)
    m = rem // 60
    return f"{h}h {m:02d}m" if h else f"{m}m {s % 60:02d}s"


def esc(x):
    return html.escape("" if x is None else str(x))


def overall_status(stages):
    st = [it["status"] for s in stages for it in s]
    if "failed" in st:
        return "failed"
    if "running" in st or "retrying" in st:
        return "running"
    if all(x in ("success", "not_scheduled") for x in st) and "success" in st:
        return "success"
    if all(x == "not_scheduled" for x in st):
        return "not_scheduled"
    if any(x in ("upcoming", "not_in_data_yet") for x in st):
        return "running" if "success" in st else "upcoming"
    return "no_run"


def render(name, title, day, stages, data_as_of):
    now = dt.datetime.now(IST)
    # ---- timeline range
    times = []
    for s in stages:
        for it in s:
            for r in it["runs"]:
                times += [r["start"], r["end"] or (now if day == now.date() else r["first_step"])]
                times += [x["start"] for x in r["steps"]] + [x["end"] for x in r["steps"] if x["end"]]
            for hm in it["sched_today"] or []:
                h, m = map(int, hm.split(":"))
                times.append(dt.datetime.combine(day, dt.time(h, m), IST))
    times = [t for t in times if t]
    if times:
        t0 = min(times).replace(minute=0, second=0, microsecond=0)
        t1 = max(times).replace(minute=0, second=0, microsecond=0) + dt.timedelta(hours=1)
    else:
        t0 = dt.datetime.combine(day, dt.time(0), IST)
        t1 = t0 + dt.timedelta(hours=24)
    span = (t1 - t0).total_seconds()

    def pct(t):
        return max(0.0, min(100.0, (t - t0).total_seconds() / span * 100))

    hours = int(span // 3600)
    tick_every = 1 if hours <= 12 else 2 if hours <= 24 else 6
    ticks = []
    t = t0
    while t <= t1:
        ticks.append(f'<div class="tick" style="left:{pct(t):.3f}%"><span>{t.strftime("%H:%M") if t.date() == day else t.strftime("%d %b %H:%M")}</span></div>')
        t += dt.timedelta(hours=tick_every)

    # ---- lineage cards
    cards = []
    for si, s in enumerate(stages):
        col = []
        for it in s:
            url = f"{PRISM}/models/{it['id']}/overview" if it["kind"] == "model" else f"{PRISM}/jobs-v2/{it['id']}"
            r = it["runs"][-1] if it["runs"] else None
            nsteps = len(r["steps"]) if r else 0
            nok = sum(1 for x in r["steps"] if x["status"] == "success") if r else 0
            sched = ", ".join(it["sched_today"]) if it["sched_today"] else ("not today" if it["sched_today"] == [] else "–")
            extra = f'<div class="more">+{len(it["runs"]) - 1} earlier run(s) today</div>' if len(it["runs"]) > 1 else ""
            inactive = '<span class="tag warn">inactive</span>' if it["active"] is False else ""
            col.append(f"""
        <a class="card s-{it['status']}" href="{esc(url)}" target="_blank" rel="noopener">
          <div class="card-top"><span class="tag {it['kind']}">{'Model' if it['kind']=='model' else 'Custom job'} · {esc(it['id'])}</span>{inactive}
            <span class="pill p-{it['status']}">{STATUS_LABEL[it['status']]}</span></div>
          <div class="card-name" title="{esc(it['name'])}">{esc(it['name'])}</div>
          <dl>
            <dt>Scheduled</dt><dd>{esc(sched)} <span class="muted">({esc(it['schedule'] or '?')})</span></dd>
            <dt>Started</dt><dd>{fmt_t(r['start']) if r else '–'}</dd>
            <dt>Ended</dt><dd>{fmt_t(r['end']) if r else '–'}</dd>
            <dt>Run time</dt><dd><b>{fmt_dur(r['start'], r['end']) if r else '–'}</b></dd>
            <dt>Steps</dt><dd>{f'{nok}/{nsteps} done' if r else '–'}</dd>
          </dl>{extra}
        </a>""")
        cards.append(f'<div class="stage"><div class="stage-label">Stage {si + 1}</div>{"".join(col)}</div>')
    lineage = '<div class="arrow">→</div>'.join(cards)

    # ---- gantt
    rows = []
    for s in stages:
        for it in s:
            label = f'<span class="tag {it["kind"]}">{esc(it["id"])}</span> {esc(it["name"])}'
            sched_marks = ""
            for hm in it["sched_today"] or []:
                h, m = map(int, hm.split(":"))
                st = dt.datetime.combine(day, dt.time(h, m), IST)
                if t0 <= st <= t1:
                    sched_marks += f'<div class="sched" style="left:{pct(st):.3f}%" title="Scheduled {hm} IST"></div>'
            if not it["runs"]:
                rows.append(f'<div class="row item"><div class="lbl">{label}</div><div class="track">{sched_marks}'
                            f'<div class="empty">{STATUS_LABEL[it["status"]]}</div></div><div class="when"></div></div>')
                continue
            for ri, r in enumerate(it["runs"]):
                end = r["end"] or (now if r["status"] == "running" and day == now.date() else max(
                    [x["end"] or x["start"] for x in r["steps"]]))
                wait = ""
                if (r["first_step"] - r["start"]).total_seconds() > 60:
                    wait = (f'<div class="bar wait" style="left:{pct(r["start"]):.3f}%;width:{max(pct(r["first_step"]) - pct(r["start"]), .3):.3f}%" '
                            f'title="Waiting {fmt_dur(r["start"], r["first_step"])} before the first step (upstream sensor / cluster start)"></div>')
                runlbl = label + (f' <span class="muted">run {ri + 1}</span>' if len(it["runs"]) > 1 else "")
                rows.append(f"""<div class="row item"><div class="lbl">{runlbl}</div><div class="track">{sched_marks}{wait}
          <div class="bar b-{r['status']}" style="left:{pct(r['first_step']):.3f}%;width:{max(pct(end) - pct(r['first_step']), .3):.3f}%"
               title="{esc(it['name'])}&#10;{STATUS_LABEL[r['status']]} · {fmt_t(r['start'])} → {fmt_t(r['end'])} ({fmt_dur(r['start'], r['end'])})&#10;{esc(r['instance'])}">
            <span>{fmt_dur(r['start'], r['end'])}</span></div></div>
          <div class="when">{fmt_t(r['start'], False)}–{fmt_t(r['end'], False)} · {fmt_dur(r['start'], r['end'])}</div></div>""")
                for x in r["steps"]:
                    xend = x["end"] or (now if x["status"] in ("running", "retrying") and day == now.date() else x["start"])
                    tip = (f"{esc(x['name'])} (step {esc(x['id'])})&#10;{STATUS_LABEL[x['status']]} · {fmt_t(x['start'])} → {fmt_t(x['end'])} "
                           f"({fmt_dur(x['start'], x['end'])})" + (f"&#10;attempts: {x['attempts']}" if x["attempts"] > 1 else "")
                           + (f"&#10;→ {esc(x['dest'])}" if x["dest"] and x["dest"] != "---" else ""))
                    retry = f' <span class="tag warn">×{x["attempts"]}</span>' if x["attempts"] > 1 else ""
                    rows.append(f"""<div class="row step"><div class="lbl">{esc(x['name'])}{retry}</div><div class="track">
          <div class="bar b-{x['status']} thin" style="left:{pct(x['start']):.3f}%;width:{max(pct(xend) - pct(x['start']), .3):.3f}%" title="{tip}"></div>
          </div><div class="when">{fmt_t(x['start'], False)}–{fmt_t(x['end'], False)} · {fmt_dur(x['start'], x['end'])}</div></div>""")
    now_line = (f'<div class="now" style="left:{pct(now):.3f}%" title="Now {now:%H:%M} IST"></div>'
                if day == now.date() and t0 <= now <= t1 else "")

    # ---- errors
    errs = []
    for s in stages:
        for it in s:
            for r in it["runs"]:
                for x in r["steps"]:
                    if x["error"] and x["status"] in ("failed", "retrying", "success") and (x["status"] != "success" or x["attempts"] > 1):
                        link = f' · <a href="{esc(x["link"])}" target="_blank" rel="noopener">Spark UI</a>' if x["link"] else ""
                        errs.append(f'<div class="err"><b>{esc(it["name"])} → {esc(x["name"])}</b> '
                                    f'<span class="pill p-{x["status"]}">{STATUS_LABEL[x["status"]]}</span>{link}'
                                    f'<pre>{esc(x["error"])}</pre></div>')
    err_html = f'<h2>Failures and retries</h2>{"".join(errs)}' if errs else ""

    ov = overall_status(stages)
    as_of = (f"Data as of {data_as_of:%d %b %H:%M} IST" if data_as_of else "Data freshness unknown")
    lag_note = ""
    if data_as_of and day >= (data_as_of.date() - dt.timedelta(days=1)):
        lag_note = (' <span class="muted">· the silver copy lags Prism by a few hours, so runs after this time '
                    'are not shown yet</span>')

    return f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{esc(title)} · {day:%d %b %Y}</title>
<style>
:root {{ --bg:#f6f7f9; --panel:#fff; --ink:#1b1f24; --muted:#6b7380; --line:#e3e6ea;
  --ok:#1f9d55; --okbg:#e5f6ec; --bad:#d64545; --badbg:#fde8e8; --run:#2f6fde; --runbg:#e6efff;
  --warn:#c77700; --warnbg:#fff3dc; --idle:#8a94a3; --idlebg:#eef0f3; --model:#6a4bd6; --job:#0f8a8a; }}
@media (prefers-color-scheme: dark) {{ :root {{ --bg:#0f1216; --panel:#171b21; --ink:#e7eaee; --muted:#9aa3ae; --line:#2a3039;
  --okbg:#12301f; --badbg:#3a1717; --runbg:#16264a; --warnbg:#3a2a0c; --idlebg:#232830; }} }}
* {{ box-sizing:border-box }}
body {{ margin:0; font:14px/1.45 -apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,sans-serif; background:var(--bg); color:var(--ink) }}
main {{ max-width:1400px; margin:0 auto; padding:28px 24px 60px }}
header {{ display:flex; align-items:center; gap:14px; flex-wrap:wrap }}
h1 {{ font-size:22px; margin:0 }}
h2 {{ font-size:15px; margin:30px 0 12px; color:var(--muted); text-transform:uppercase; letter-spacing:.06em }}
.sub {{ color:var(--muted); margin-top:4px }}
.muted {{ color:var(--muted); font-weight:normal }}
a {{ color:inherit }}
.pill {{ display:inline-block; padding:2px 9px; border-radius:99px; font-size:12px; font-weight:600; white-space:nowrap }}
.pill.big {{ font-size:13px; padding:4px 12px }}
.p-success {{ background:var(--okbg); color:var(--ok) }} .p-failed {{ background:var(--badbg); color:var(--bad) }}
.p-running,.p-retrying {{ background:var(--runbg); color:var(--run) }} .p-upcoming,.p-not_in_data_yet {{ background:var(--warnbg); color:var(--warn) }}
.p-not_scheduled,.p-no_run {{ background:var(--idlebg); color:var(--idle) }}
.tag {{ font-size:11px; font-weight:600; padding:1px 6px; border-radius:4px; color:#fff; white-space:nowrap }}
.tag.model {{ background:var(--model) }} .tag.job {{ background:var(--job) }} .tag.warn {{ background:var(--warn) }}
.lineage {{ display:flex; align-items:stretch; gap:6px; overflow-x:auto; padding-bottom:6px }}
.stage {{ display:flex; flex-direction:column; gap:10px; min-width:270px; flex:1 }}
.stage-label {{ font-size:11px; color:var(--muted); text-transform:uppercase; letter-spacing:.08em }}
.arrow {{ align-self:center; font-size:26px; color:var(--muted); padding:0 4px }}
.card {{ display:block; text-decoration:none; background:var(--panel); border:1px solid var(--line); border-left:5px solid var(--idle);
  border-radius:10px; padding:12px 14px; transition:transform .1s, box-shadow .1s }}
.card:hover {{ transform:translateY(-2px); box-shadow:0 6px 18px rgba(0,0,0,.08) }}
.card.s-success {{ border-left-color:var(--ok) }} .card.s-failed {{ border-left-color:var(--bad) }}
.card.s-running,.card.s-retrying {{ border-left-color:var(--run) }} .card.s-upcoming,.card.s-not_in_data_yet {{ border-left-color:var(--warn) }}
.card-top {{ display:flex; gap:6px; align-items:center }} .card-top .pill {{ margin-left:auto }}
.card-name {{ font-weight:650; font-size:15px; margin:8px 0; white-space:nowrap; overflow:hidden; text-overflow:ellipsis }}
dl {{ display:grid; grid-template-columns:auto 1fr; gap:3px 12px; margin:0; font-size:13px }}
dt {{ color:var(--muted) }} dd {{ margin:0; font-variant-numeric:tabular-nums }}
.more {{ margin-top:6px; font-size:12px; color:var(--muted) }}
.gantt {{ background:var(--panel); border:1px solid var(--line); border-radius:10px; padding:10px 14px 14px }}
.axis,.row {{ display:grid; grid-template-columns:300px 1fr 170px; align-items:center }}
.axis .track {{ height:26px }}
.track {{ position:relative; height:100% }}
.tick {{ position:absolute; top:0; bottom:0; border-left:1px dashed var(--line) }}
.tick span {{ position:absolute; top:4px; left:4px; font-size:11px; color:var(--muted); white-space:nowrap }}
.grid-wrap {{ position:relative }}
.grid-wrap .ticks {{ position:absolute; left:300px; right:170px; top:0; bottom:0; pointer-events:none }}
.row {{ min-height:30px; border-top:1px solid var(--line) }}
.row.item {{ min-height:38px }} .row.item .lbl {{ font-weight:600 }}
.row.step {{ border-top-style:dotted; min-height:26px }} .row.step .lbl {{ padding-left:18px; color:var(--muted); font-size:13px }}
.lbl {{ white-space:nowrap; overflow:hidden; text-overflow:ellipsis; padding-right:10px }}
.row .track {{ height:100%; min-height:inherit }}
.bar {{ position:absolute; top:7px; bottom:7px; border-radius:6px; min-width:3px; display:flex; align-items:center; overflow:hidden }}
.bar span {{ font-size:11px; color:#fff; padding-left:6px; white-space:nowrap; font-weight:600 }}
.bar.thin {{ top:8px; bottom:8px; border-radius:4px }}
.b-success {{ background:var(--ok) }} .b-failed {{ background:var(--bad) }} .b-running,.b-retrying {{ background:var(--run);
  background-image:linear-gradient(90deg,rgba(255,255,255,.0),rgba(255,255,255,.35),rgba(255,255,255,0)); background-size:200% 100%; animation:sh 1.5s linear infinite }}
@keyframes sh {{ from {{ background-position:200% 0 }} to {{ background-position:-200% 0 }} }}
.wait {{ background:repeating-linear-gradient(45deg,var(--idlebg),var(--idlebg) 4px,var(--line) 4px,var(--line) 8px); border:1px dashed var(--idle) }}
.sched {{ position:absolute; top:3px; bottom:3px; width:0; border-left:2px dotted var(--warn) }}
.sched::before {{ content:"⏰"; position:absolute; top:-2px; left:-7px; font-size:10px }}
.now {{ position:absolute; top:0; bottom:0; border-left:2px solid var(--bad); z-index:2 }}
.now::before {{ content:"now"; position:absolute; top:-2px; left:3px; font-size:10px; color:var(--bad); font-weight:700 }}
.when {{ font-size:11px; color:var(--muted); padding-left:12px; font-variant-numeric:tabular-nums; white-space:nowrap }}
.row.item .when {{ font-weight:600; color:var(--ink) }}
.empty {{ position:absolute; left:8px; top:50%; transform:translateY(-50%); color:var(--muted); font-size:12px; font-style:italic }}
.legend {{ display:flex; gap:16px; flex-wrap:wrap; font-size:12px; color:var(--muted); margin-top:10px }}
.legend i {{ display:inline-block; width:14px; height:10px; border-radius:3px; vertical-align:middle; margin-right:5px }}
.err {{ background:var(--panel); border:1px solid var(--line); border-left:4px solid var(--bad); border-radius:8px; padding:10px 12px; margin-bottom:10px }}
.err pre {{ white-space:pre-wrap; margin:8px 0 0; font-size:12px; color:var(--muted) }}
footer {{ margin-top:30px; font-size:12px; color:var(--muted) }}
</style></head><body><main>
<header>
  <h1>{esc(title)}</h1><span class="pill big p-{ov}">{STATUS_LABEL[ov]}</span>
</header>
<div class="sub">Workflow <b>{esc(name)}</b> · runs started on <b>{day:%a %d %b %Y}</b> (IST) · {as_of}{lag_note}</div>

<h2>Lineage</h2>
<div class="lineage">{lineage}</div>

<h2>Timeline (IST)</h2>
<div class="gantt"><div class="grid-wrap">
  <div class="ticks">{''.join(ticks)}{now_line}</div>
  <div class="axis"><div></div><div class="track"></div><div></div></div>
  {''.join(rows)}
</div>
<div class="legend"><span><i class="b-success"></i>Success</span><span><i class="b-failed"></i>Failed</span>
<span><i class="b-running"></i>Running / retrying</span><span><i class="wait"></i>Waiting before first step</span>
<span>⏰ Scheduled time</span></div></div>
{err_html}
<footer>Source: Trino <code>delta.silver</code> copies of the Prism metastore (dpcon_metastore__model_jobs / _model_job_status_log,
di_metastore__prism_custom_job_runs / _status_log). Run start comes from the run's instance id; step times from status-log events.
Generated {now:%d %b %Y %H:%M} IST.</footer>
</main></body></html>"""


# -------------------------------------------------------------------- CLI ---

def parse_day(s):
    return dt.date.fromisoformat(s) if s else dt.datetime.now(IST).date()


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--config", help="workflows.yaml path (default: next to this script)")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("list")
    p = sub.add_parser("sql", help="write runs.sql (+ meta.sql when names/schedules need a refresh)")
    p.add_argument("workflow")
    p.add_argument("--date")
    p.add_argument("--outdir")
    p = sub.add_parser("meta", help="save a meta.sql result in the cache; writes the next meta.sql if models are still missing")
    p.add_argument("workflow")
    p.add_argument("--result", required=True, help="JSON result of meta.sql")
    p.add_argument("--year", required=True, type=int, help="the year meta.sql was built for")
    p.add_argument("--outdir")
    p = sub.add_parser("render")
    p.add_argument("workflow")
    p.add_argument("--date")
    p.add_argument("--runs", required=True, help="JSON result of runs.sql")
    p.add_argument("--out")
    a = ap.parse_args(argv)

    if a.cmd == "list":
        for k, wf in load_workflows(a.config).items():
            chain = " → ".join(" + ".join(f"{list(i)[0]} {list(i.values())[0]}" for i in st) for st in wf["stages"])
            print(f"{k:14s} {wf.get('title', k):14s} {chain}")
        return

    title, stages = get_workflow(a.workflow, a.config)
    day = parse_day(getattr(a, "date", None))
    outdir = getattr(a, "outdir", None) or os.path.join(os.getcwd(), "prism_run_status_out", f"{a.workflow}_{day}")

    def write_meta(models, jobs, year):
        if not models and not jobs:
            return None
        path = os.path.join(outdir, "meta.sql")
        with open(path, "w") as f:
            f.write(build_meta_sql(models, jobs, year) + "\n")
        return path

    if a.cmd == "sql":
        os.makedirs(outdir, exist_ok=True)
        with open(os.path.join(outdir, "runs.sql"), "w") as f:
            f.write(build_runs_sql(stages, day) + "\n")
        year = dt.datetime.now(IST).year
        models, jobs = stale_ids(stages, load_cache())
        print(json.dumps({"workflow": a.workflow, "date": str(day), "outdir": outdir,
                          "runs_sql": os.path.join(outdir, "runs.sql"),
                          "meta_sql": write_meta(models, jobs, year),
                          "meta_year": year}, indent=2))
        return

    if a.cmd == "meta":
        cache = load_cache()
        now = dt.datetime.now(UTC).isoformat()
        found = set()
        for r in load_result(a.result):
            key = f"{r['kind']}:{r['id']}"
            found.add(key)
            cache[key] = {"name": (r.get("name") or "").strip() or None, "schedule": r.get("schedule"),
                          "is_active": r.get("is_active"), "fetched_at": now}
        models, _ = stale_ids(stages, cache)
        models = [m for m in models if f"model:{m}" not in found]
        nxt = None
        if models and a.year > 2020:
            nxt = write_meta(models, [], a.year - 1)
        elif models:
            for m in models:  # not found in any year: remember, so we don't search again today
                cache[f"model:{m}"] = {"name": None, "schedule": None, "is_active": None, "fetched_at": now}
        save_cache(cache)
        print(json.dumps({"saved": sorted(found), "still_missing": models,
                          "meta_sql": nxt, "meta_year": a.year - 1 if nxt else None}, indent=2))
        return

    stages_out, as_of = summarise(load_result(a.runs), load_cache(), stages, day)
    out = a.out or os.path.join(os.path.dirname(os.path.abspath(a.runs)), f"{a.workflow}_{day}.html")
    with open(out, "w") as f:
        f.write(render(a.workflow, title, day, stages_out, as_of))
    # One-line text summary for the chat reply.
    for s in stages_out:
        for it in s:
            r = it["runs"][-1] if it["runs"] else None
            bits = [f"{it['kind']} {it['id']} {it['name']}: {STATUS_LABEL[it['status']]}"]
            if r:
                bits.append(f"{fmt_t(r['start'])} → {fmt_t(r['end'])} ({fmt_dur(r['start'], r['end'])})")
                bad = [x for x in r["steps"] if x["status"] in ("failed", "running", "retrying")]
                if bad:
                    bits.append("; ".join(f"step {x['name']} {STATUS_LABEL[x['status']].lower()}" for x in bad))
            print(" · ".join(bits))
    print(f"data_as_of: {as_of:%Y-%m-%d %H:%M} IST" if as_of else "data_as_of: unknown")
    print(f"html: {out}")


if __name__ == "__main__":
    main()
