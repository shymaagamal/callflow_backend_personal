# callflow/core/views/sites_export.py
"""
Raw data export for a list of sites over any time range (old dates included).

POST /callflow/api/sites/export                       -> 202 {job_id, status: "PENDING"}
    {
      "sitelist": ["CAI0123", "ALX0456"],            # list or "CAI0123,ALX0456"
      "start": "2026-09-15 10:00",                   # also accepts start_date / end_date
      "end":   "2026-09-15 14:00",
      "systems": ["npp", "viavi", "remedy", "splunk", "eniq"],   # optional, default all five
      "npp_resolution": "15min"                      # optional, default "15min" ("hourly" also works)
    }
GET  /callflow/api/sites/export/{job_id}               -> job status; DONE -> result with the file list
GET  /callflow/api/sites/export/{job_id}/file/{name}   -> download one file (all_files.zip = everything)

What each system gets (existing retrieval functions only, no analysis, no thresholds):
    NPP     nppIntegration(sites, entity_type="site", resolution=15min)   -> npp_kpi_15min.csv
    Viavi   viaviQueries(sites)                                           -> viavi_kpi.csv
    Remedy  remedyTicketsData(sites)                                      -> remedy_tickets.csv
            (existing behaviour: tickets from start - 7 days up to end)
    Splunk  splunkIntegration per core node (SGSN, MME, GGSN, DSC, DNS)   -> splunk_<NODE>_kpi.csv
            Splunk KPIs are node level, not site level.
    ENIQ    Voice KPI queries + formulas (node level, not site level)     -> eniq_<query>_KPI.csv
            (same calculation as GET /voice-kpi-eniq; raw counters kept in eniq_raw/)

The exact requested window is used for every system (no "-2h" shift and no
previous-day baseline), so any past date can be exported as-is.

Files live in OUTPUT_DIR/sites_export/{job_id}/. Every system runs in parallel
and is isolated: one system failing does not stop the others. A file is written
by the job thread only after its retrieval returned within its time limit.
"""

import json
import logging
import re
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeout
from pathlib import Path

import pandas as pd
from django.conf import settings
from django.http import FileResponse
from rest_framework import status as http_status
from rest_framework.response import Response

from ..constants.general_constants import (
    SQL_DRIVER, DJANGO_SERVER, Mobile_squad_DB,
    DJANGO_SERVER_USERNAME, DJANGO_SERVER_PASSWORD,
)
from ..jobs import job_manager
from ..rca_runner import site_mode
from ..services.npp_service import nppIntegration
from ..services.remedy_service import remedyTicketsData
from ..services.splunk_service import splunkIntegration
from ..services.viavi_service import viaviQueries
from ..utils.classes import Connection
from ..utils.connections import viaviConnection
from .base import BaseCallFlowAPIView, parse_time_window
from .job_base import JobBackedAPIView

logger = logging.getLogger(__name__)

ALL_SYSTEMS = ("npp", "viavi", "remedy", "splunk", "eniq")
SPLUNK_NODES = ["SGSN", "MME", "GGSN", "DSC", "DNS"]
NPP_RESOLUTIONS = ("15min", "hourly")
SPLUNK_TIME_FMT = "%m/%d/%Y:%H:%M:%S"
ZIP_NAME = "all_files.zip"
_JOB_ID_RE = re.compile(r"^[A-Za-z0-9_\-]{1,64}$")


def _base_dir():
    return Path(settings.OUTPUT_DIR) / "sites_export"


def _timeout(name, default):
    return float(getattr(settings, name, default))


def _rows(df):
    return 0 if df is None or getattr(df, "empty", True) else len(df)


# --------------------------------------------------------------- retrievals --
# Each returns raw data; files are written by the job thread (see run_job).

def fetch_npp(sites, ctx):
    return nppIntegration(
        sites, ctx["start_dt"], ctx["end_dt"], ctx["log_path"], ctx["ts"],
        ctx["npp_resolution"], entity_type="site",
    )


def fetch_viavi(sites, ctx):
    conn = viaviConnection(ctx["log_path"])
    if not conn:
        raise RuntimeError("Viavi database connection failed")
    try:
        return viaviQueries(conn, ctx["window"]["formatted_startDate"],
                            ctx["window"]["formatted_endDate"], sites,
                            ctx["log_path"], ctx["ts"])
    finally:
        try:
            conn.close()
        except Exception:
            pass


def fetch_remedy(sites, ctx):
    conn = Connection(SQL_DRIVER, DJANGO_SERVER, Mobile_squad_DB,
                      DJANGO_SERVER_USERNAME, DJANGO_SERVER_PASSWORD)
    conn.connect()
    try:
        remedy_output, _total = remedyTicketsData(
            conn, ctx["start_dt"], ctx["end_dt"], sites, ctx["log_path"], ctx["ts"])
    finally:
        try:
            conn.close()
        except Exception:
            pass
    tickets = []
    for site, info in (remedy_output or {}).items():
        for t in (info or {}).get("tickets") or []:
            tickets.append({"site": site, **t})
    return pd.DataFrame(tickets)


def fetch_splunk(sites, ctx):
    """Node level: the site list is not used. One frame per core node."""
    start = ctx["start_dt"].strftime(SPLUNK_TIME_FMT)
    end = ctx["end_dt"].strftime(SPLUNK_TIME_FMT)
    rlog = ctx["request_logger"]
    out, errors = {}, {}

    def one(node):
        return node, splunkIntegration(settings.SPLUNK_USER, settings.SPLUNK_PASSWORD,
                                       start, end, ctx["log_path"], node, rlog)

    with ThreadPoolExecutor(max_workers=len(SPLUNK_NODES)) as ex:
        futs = {ex.submit(one, n): n for n in SPLUNK_NODES}
        for fut, node in futs.items():
            try:
                _, df = fut.result()
                out[node] = df
            except Exception as e:      # per-node isolation
                errors[node] = str(e)
                rlog.error(f"[SITES-EXPORT] splunk node={node} failed: {e}")
    if errors and not out:
        raise RuntimeError(f"Splunk failed for every node: {errors}")
    return {"frames": out, "errors": errors}


def fetch_eniq(sites, ctx):
    """Node level: the site list is not used.

    Same steps as the ENIQ endpoint (SybaseQueryView.get): run the Voice KPI
    queries, apply the formulas (calculate_voice_kpis), build one table per query
    (build_query_outputs). The raw counter CSVs that run_eniq_queries writes go to
    eniq_raw/; the calculated KPI tables are written by write_files."""
    from ..views.Voice_KPI_Eniq import run_eniq_queries
    from ..constants.voice_kpis_Eniq_Formulas import VOICE_KPI_SPECS
    from ..constants.voice_kpis_Eniq_Queries import render_query
    from ..services.eniq_voice_kpi_service import (
        required_queries, calculate_voice_kpis, build_query_outputs)

    raw_dir = ctx["request_dir"] / "eniq_raw"
    raw_dir.mkdir(parents=True, exist_ok=True)
    start, end = ctx["start_dt"], ctx["end_dt"]
    names = required_queries(VOICE_KPI_SPECS)
    sql = {n: render_query(n, start, end) for n in names}   # as SybaseQueryView does
    workers = int(getattr(settings, "ENIQ_VOICE_WORKERS", 4))
    ordered, frames, errors, meta = run_eniq_queries(sql, workers, str(raw_dir))
    for q in ordered:
        q.pop("_df", None)
    if not frames:
        raise RuntimeError(f"Every ENIQ query failed: {next(iter(errors.values()), 'no result')}")

    kpi_blocks = calculate_voice_kpis(frames, specs=VOICE_KPI_SPECS, level="node",
                                      query_errors=errors)
    outputs, kpi_frames = build_query_outputs(kpi_blocks, level="node")
    kpi_errors = {b["kpi"]: b.get("error") for b in kpi_blocks if b.get("status") != "SUCCESS"}
    all_errors = {**{f"query:{k}": v for k, v in errors.items()},
                  **{f"kpi:{k}": v for k, v in kpi_errors.items()}}
    if not kpi_frames:
        raise RuntimeError(f"ENIQ queries ran but no KPI could be calculated: {all_errors}")
    return {"kpi_frames": kpi_frames, "errors": all_errors, "queries": ordered, "meta": meta}


FETCHERS = {
    "npp": fetch_npp,
    "viavi": fetch_viavi,
    "remedy": fetch_remedy,
    "splunk": fetch_splunk,
    "eniq": fetch_eniq,
}


# ------------------------------------------------------------------ writers --
def _write_csv(rdir, name, df):
    path = rdir / name
    tmp = path.with_name(path.name + ".tmp")
    df.to_csv(tmp, index=False)
    tmp.replace(path)
    return name


def write_files(system, data, rdir, ctx):
    """Returns (rows, [file names]) for one system's data."""
    if system == "npp":
        if not _rows(data):
            return 0, []
        return len(data), [_write_csv(rdir, f"npp_kpi_{ctx['npp_resolution']}.csv", data)]
    if system in ("viavi", "remedy"):
        if not _rows(data):
            return 0, []
        fname = "viavi_kpi.csv" if system == "viavi" else "remedy_tickets.csv"
        return len(data), [_write_csv(rdir, fname, data)]
    if system == "splunk":
        rows, files = 0, []
        for node, df in (data.get("frames") or {}).items():
            if _rows(df):
                rows += len(df)
                files.append(_write_csv(rdir, f"splunk_{node}_kpi.csv", df))
        return rows, files
    if system == "eniq":
        # KPI tables after the formulas (same content as the ENIQ endpoint's <query>_KPI.csv)
        rows, files = 0, []
        for query, df in (data.get("kpi_frames") or {}).items():
            if _rows(df):
                rows += len(df)
                files.append(_write_csv(rdir, f"eniq_{query}_KPI.csv", df))
        return rows, files
    return 0, []


def _zip_all(rdir):
    zpath = rdir / ZIP_NAME
    tmp = zpath.with_name(zpath.name + ".tmp")
    with zipfile.ZipFile(tmp, "w", zipfile.ZIP_DEFLATED) as zf:
        for p in sorted(rdir.glob("*")):          # top level only: eniq_raw/ stays out
            if p.is_file() and p.suffix in (".csv", ".json"):
                zf.write(p, p.relative_to(rdir).as_posix())
    tmp.replace(zpath)
    return ZIP_NAME


# --------------------------------------------------------------------- view --
class SitesExportAPIView(JobBackedAPIView):
    """POST /callflow/api/sites/export -- sites + time range -> raw files per system."""
    job_type = "sites_export"

    def get_log_file(self, prefix, start_date, end_date):
        logs_dir = _base_dir() / "logs"
        logs_dir.mkdir(parents=True, exist_ok=True)
        return logs_dir / f"{prefix}.txt", f"{start_date}_{end_date}"

    def build_log_context(self, request):
        data = request.data
        req = site_mode.parse_site_request(data)       # validates sitelist + start/end
        window = parse_time_window(req["start"], req["end"])

        systems = data.get("systems") or list(ALL_SYSTEMS)
        if isinstance(systems, str):
            systems = [s for s in systems.split(",")]
        systems = [str(s).strip().lower() for s in systems if str(s).strip()]
        bad = [s for s in systems if s not in ALL_SYSTEMS]
        if bad:
            raise ValueError(f"unknown system(s) {bad}; allowed: {list(ALL_SYSTEMS)}")

        npp_resolution = str(data.get("npp_resolution") or "15min").strip().lower()
        if npp_resolution not in NPP_RESOLUTIONS:
            raise ValueError(f"'npp_resolution' must be one of {list(NPP_RESOLUTIONS)}")

        log_path, ts = self.get_log_file("sites_export", window["start_dt"], window["end_dt"])
        return {"log_path": log_path, "ts": ts, "window": window, "sitelist": req["sitelist"],
                "systems": list(dict.fromkeys(systems)), "npp_resolution": npp_resolution}

    def run_job(self, job_id, request_logger, log_path, ts, window, sitelist, systems,
                npp_resolution, **_):
        rdir = _base_dir() / job_id
        rdir.mkdir(parents=True, exist_ok=True)
        ctx = {
            "job_id": job_id, "start_dt": window["start_dt"], "end_dt": window["end_dt"],
            "window": window, "log_path": str(log_path), "ts": ts,
            "npp_resolution": npp_resolution, "request_logger": request_logger,
            "request_dir": rdir,
        }
        request_info = {
            "sitelist": sitelist, "systems": systems, "npp_resolution": npp_resolution,
            "start": window["start_dt"].strftime("%Y-%m-%d %H:%M:%S"),
            "end": window["end_dt"].strftime("%Y-%m-%d %H:%M:%S"),
        }
        request_logger.info(f"[SITES-EXPORT] job={job_id} {request_info}")

        timeouts = {
            "npp": _timeout("SITES_EXPORT_NPP_TIMEOUT_S", 900),
            "viavi": _timeout("SITES_EXPORT_VIAVI_TIMEOUT_S", 600),
            "remedy": _timeout("SITES_EXPORT_REMEDY_TIMEOUT_S", 600),
            "splunk": _timeout("SITES_EXPORT_SPLUNK_TIMEOUT_S", 600),
            "eniq": _timeout("SITES_EXPORT_ENIQ_TIMEOUT_S", 900),
        }
        result = {s: {"status": "RUNNING"} for s in systems}

        def push():
            done = sum(1 for v in result.values() if v["status"] != "RUNNING")
            job_manager.update_job(job_id, status="RUNNING", step="collecting",
                                   progress_percent=int(95 * done / max(len(result), 1)),
                                   systems={k: v["status"] for k, v in result.items()})

        push()
        pool = ThreadPoolExecutor(max_workers=len(systems), thread_name_prefix=f"sx-{job_id[:8]}")
        try:
            started = time.monotonic()
            futs = {s: pool.submit(FETCHERS[s], sitelist, ctx) for s in systems}
            for s in systems:
                t0 = time.monotonic()
                left = max(0.0, started + timeouts[s] - time.monotonic())
                try:
                    data = futs[s].result(timeout=left)
                    rows, files = write_files(s, data, rdir, ctx)
                    info = {"status": "COMPLETED" if rows else "NO_DATA", "rows": rows, "files": files,
                            "duration_s": round(time.monotonic() - started, 1)}
                    if isinstance(data, dict) and data.get("errors"):
                        info["partial_errors"] = data["errors"]
                    result[s] = info
                except FutureTimeout:
                    result[s] = {"status": "TIMEOUT", "error": f"no response within {timeouts[s]:.0f}s"}
                except Exception as e:
                    request_logger.exception(f"[SITES-EXPORT] job={job_id} {s} failed")
                    result[s] = {"status": "FAILED", "error": str(e) or type(e).__name__}
                request_logger.info(f"[SITES-EXPORT] job={job_id} {s} -> {result[s]} "
                                    f"(waited {time.monotonic() - t0:.1f}s)")
                push()
        finally:
            pool.shutdown(wait=False)   # timed-out fetches keep running but write nothing

        summary = {"job_id": job_id, "request": request_info, "systems": result,
                   "output_dir": str(rdir)}
        (rdir / "summary.json").write_text(json.dumps(summary, indent=1, default=str), encoding="utf-8")
        all_files = [f for v in result.values() for f in v.get("files") or []]
        if not all_files:
            raise RuntimeError(f"no system returned data: { {k: v.get('error') or v['status'] for k, v in result.items()} }")
        summary["zip"] = _zip_all(rdir)
        summary["files"] = all_files + ["summary.json"]
        summary["download_base"] = f"/callflow/api/sites/export/{job_id}/file/"
        return summary


class SitesExportFileAPIView(BaseCallFlowAPIView):
    """GET /callflow/api/sites/export/{job_id}/file/{filename}."""

    def get(self, request, job_id, filename):
        if not _JOB_ID_RE.match(job_id or ""):
            return Response({"error": "invalid job_id"}, status=http_status.HTTP_400_BAD_REQUEST)
        rdir = (_base_dir() / job_id).resolve()
        path = (rdir / filename).resolve()
        if rdir not in path.parents or not path.is_file():
            return Response({"error": "file not found"}, status=http_status.HTTP_404_NOT_FOUND)
        return FileResponse(open(path, "rb"), as_attachment=True, filename=path.name)
