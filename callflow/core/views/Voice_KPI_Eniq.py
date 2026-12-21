"""
Voice KPI calculation from ENIQ (Sybase IQ).

GET /callflow/api/voice-kpi-eniq?start_date=2026-11-29 08:00&end_date=2026-11-29 11:00
GET /callflow/api/voice-kpi-eniq?hours=1
    Runs the ENIQ queries the requested KPIs need (constants/
    voice_kpis_Eniq_Queries.py) concurrently, calculates every Voice KPI from
    the returned counters (constants/voice_kpis_Eniq_Formulas.py,
    services/eniq_voice_kpi_service.py) and returns the KPI values per node
    and period. Raw counters are not returned unless include_data=true.
    Files written to OUTPUT_DIR/VOICE/eniq_<YYYYmmdd_HHMMSS>/:
        <QUERY_NAME>.csv      raw counters, one per query (as before)
        <QUERY_NAME>_KPI.csv  the calculated output of that query: the green
                              columns of its sample workbook (time, node,
                              green counters, KPI values)

How the concurrency works
    `workers` threads are started. Each thread opens ONE ENIQ connection and
    keeps it, pulling queries from a shared queue until the queue is empty.
    So at most `workers` connections are open at a time, no matter how many
    queries there are.

    Opening connections is serialized with a lock (jaydebeapi/JPype are not
    safe for simultaneous connects) and retried with back-off. If ENIQ refuses
    extra connections (per-user connection limit), the threads that could not
    connect simply stop and the threads that did connect finish all the
    queries. A query is only marked FAILED if no connection could be opened at
    all, or the query itself raised an error.

Optional query params:
    start_date    start of the range (inclusive), 'YYYY-MM-DD HH:MM[:SS]' or
                  ISO 'YYYY-MM-DDTHH:MM', ENIQ local time (Africa/Cairo)
    end_date      end of the range (exclusive), same format. Give both or
                  neither; the range is at most 168 hours.
    hours         used only when start_date/end_date are not given: the last
                  `hours` hours up to now (server clock), int 1..168 (default 7)
    kpis          comma-separated KPI names (e.g. "SBG CFR,MGW_CPU") and/or
                  query names. Default: all KPIs. A KPI selects its query, and
                  the query's whole output table is returned (all its green
                  columns, e.g. SBG CFR -> DATETIMEID, NEID,
                  sbgSipIngressInitRegThrottlingRej,
                  sbgSipInitRegThrottlingRejectedCnt, SBG CFR, SBG CDR).
                  A query name with no KPI (e.g. MGW_LU_IL) still runs and
                  writes its CSV.
    level         "node" (default): one value per node and period, counters
                  summed over the node's sub-objects before the formula;
                  "object": one value per ENIQ row (per plug-in unit, peer ...).
    workers       parallel connections, 1..20 (default 4)
    include_data  "true" to also return the raw query rows (default false)
    thresholds    "false" to skip the Voice threshold check (default true). When
                  on, the same queries also run for the baseline window (the
                  same range one day earlier) and the Voice thresholds of the
                  thresholds file are applied per node (see `voice` below).

Response
    outputs  one table per query with the green columns of its sample, e.g.
             CSSR_CDR_THROTTLING_IL -> [{DATETIMEID, NEID,
             sbgSipIngressInitRegThrottlingRej, sbgSipInitRegThrottlingRejectedCnt,
             SBG CFR, SBG CDR}], plus the path of its _KPI.csv
    kpis     one entry per KPI: status, unit, formula, counter mapping, notes
    queries  one status entry per ENIQ query that was run
    voice    the Voice category result: thresholds from the "Voice" sheet of
             data/thresholds.xlsx applied to the node-level KPI values
             (current window vs baseline window), `results` for every
             node/KPI evaluated and `abnormal` for those that breach

HTTP 200 if at least one KPI was calculated (or, when only KPI-less queries
were requested, at least one query succeeded), 500 otherwise.
"""
import datetime
import logging
import os
import queue
import threading
import time

import numpy as np
import pandas as pd
from django.conf import settings
from rest_framework import status
from rest_framework.response import Response
from rest_framework.views import APIView

from ..constants.voice_kpis_Eniq_Queries import VOICE_KPI_ENIQ_QUERIES, parse_eniq_time, render_query
from ..services.eniq_voice_kpi_service import (
    LEVELS, build_query_outputs, calculate_voice_kpis, required_queries, select_specs,
    evaluate_voice_thresholds,
)
from ..utils.connections import EniqConnection
from ..utils.data_utils import convert_java_types

logger = logging.getLogger('callflow_logger')

DEFAULT_HOURS = 7
MAX_HOURS = 168
DEFAULT_WORKERS = 4
MAX_WORKERS = 20
CONNECT_ATTEMPTS = 3
CONNECT_BACKOFF_S = (1, 2, 4)

# One connect at a time per process: jaydebeapi initialises module-level state
# and the JVM thread context on connect, which is not safe to do concurrently.
_CONNECT_LOCK = threading.Lock()


def _int_param(raw, default, low, high, name):
    if raw in (None, ""):
        return default
    try:
        value = int(raw)
    except (TypeError, ValueError):
        raise ValueError(f"'{name}' must be an integer")
    if not low <= value <= high:
        raise ValueError(f"'{name}' must be between {low} and {high}")
    return value


def _time_range(params):
    """
    (start, end) datetimes of the request: start_date/end_date when given,
    otherwise the last `hours` hours up to now. Raises ValueError (-> 400).
    """
    start_raw = (params.get("start_date") or "").strip()
    end_raw = (params.get("end_date") or "").strip()
    if start_raw or end_raw:
        if not (start_raw and end_raw):
            raise ValueError("'start_date' and 'end_date' must be given together")
        start, end = parse_eniq_time(start_raw), parse_eniq_time(end_raw)
        if end <= start:
            raise ValueError("'end_date' must be after 'start_date'")
        if end - start > datetime.timedelta(hours=MAX_HOURS):
            raise ValueError(f"the range can be at most {MAX_HOURS} hours")
        return start, end
    hours = _int_param(params.get("hours"), DEFAULT_HOURS, 1, MAX_HOURS, "hours")
    end = datetime.datetime.now().replace(second=0, microsecond=0)
    return end - datetime.timedelta(hours=hours), end


def _close(*resources):
    for res in resources:
        if res is not None:
            try:
                res.close()
            except Exception:
                pass


def _connect_with_retry(worker_id):
    """Open one ENIQ connection, retrying with back-off. Raises the last error."""
    last_err = None
    for attempt in range(CONNECT_ATTEMPTS):
        try:
            with _CONNECT_LOCK:
                return EniqConnection()
        except Exception as e:
            last_err = e
            logger.warning("[ENIQ] worker %s connect attempt %s/%s failed: %s",
                           worker_id, attempt + 1, CONNECT_ATTEMPTS, e)
            if attempt + 1 < CONNECT_ATTEMPTS:
                time.sleep(CONNECT_BACKOFF_S[min(attempt, len(CONNECT_BACKOFF_S) - 1)])
    raise last_err


def _run_query(conn, kpi_name, sql, out_dir):
    started = time.monotonic()
    cursor = conn.cursor()
    try:
        cursor.execute(sql)
        columns = [str(desc[0]) for desc in cursor.description]
        rows = cursor.fetchall()
    finally:
        _close(cursor)

    df = pd.DataFrame(rows, columns=columns)
    df = convert_java_types(df)
    df = df.replace({pd.NA: None, pd.NaT: None, np.nan: None})

    csv_path = os.path.join(out_dir, f"{kpi_name}.csv")
    df.to_csv(csv_path, index=False)
    return {
        "kpi": kpi_name,
        "status": "SUCCESS",
        "count": len(df),
        "csv_path": csv_path,
        "duration_s": round(time.monotonic() - started, 2),
        "_df": df,
    }


def _worker(worker_id, jobs, results, out_dir, connect_errors, connected):
    """Hold one connection and run queries from `jobs` until it is empty."""
    try:
        conn = _connect_with_retry(worker_id)
        connected.append(worker_id)
    except Exception as e:
        connect_errors.append(str(e))
        logger.error("[ENIQ] worker %s could not connect, leaving queries to "
                     "other workers: %s", worker_id, e)
        return

    try:
        while True:
            try:
                kpi_name, sql = jobs.get_nowait()
            except queue.Empty:
                return
            started = time.monotonic()
            try:
                logger.info("[ENIQ] worker %s: running %s", worker_id, kpi_name)
                results[kpi_name] = _run_query(conn, kpi_name, sql, out_dir)
                logger.info("[ENIQ] worker %s: %s OK (%s rows)", worker_id,
                            kpi_name, results[kpi_name]["count"])
            except Exception as e:
                logger.error("[ENIQ] worker %s: %s failed: %s", worker_id,
                             kpi_name, e, exc_info=True)
                results[kpi_name] = {
                    "kpi": kpi_name,
                    "status": "FAILED",
                    "error": str(e),
                    "duration_s": round(time.monotonic() - started, 2),
                }
                # The connection may be broken after an error: replace it.
                _close(conn)
                try:
                    conn = _connect_with_retry(worker_id)
                except Exception as ce:
                    connect_errors.append(str(ce))
                    conn = None
                    return
    finally:
        _close(conn)


def _select(requested):
    """KPI specs and query names for the `kpis` param (KPI names and/or query names)."""
    tokens = [n.strip() for n in requested.split(",") if n.strip()] if requested else []
    specs, unknown = select_specs(tokens)
    names = required_queries(specs)
    # Every query returns its full output table (all green columns of its
    # sample), so asking for one KPI also calculates the other KPIs of the
    # same query, e.g. SBG CFR -> SBG CDR, ThrottlingRej, ThrottlingRejCNT.
    specs = [s for s in select_specs()[0] if s.query in names]
    # A query name that feeds no KPI (e.g. MGW_LU_IL) is still a valid request.
    by_upper = {q.upper(): q for q in VOICE_KPI_ENIQ_QUERIES}
    still_unknown = []
    for token in unknown:
        q = by_upper.get(token.upper())
        if q is None:
            still_unknown.append(token)
        elif q not in names:
            names.append(q)
    if still_unknown:
        kpi_names = [s.name for s in select_specs()[0]]
        raise ValueError(
            f"Unknown KPI(s) or query(s): {still_unknown}. "
            f"KPIs: {kpi_names}. Queries: {sorted(VOICE_KPI_ENIQ_QUERIES)}"
        )
    missing = [q for q in names if q not in VOICE_KPI_ENIQ_QUERIES]
    if missing:  # a KPI spec points at a query that is not defined
        raise ValueError(f"No ENIQ query defined for: {missing}")
    return specs, names


class _NotifyingResults(dict):
    """results dict that reports each finished query to on_result(name, result)."""

    def __init__(self, on_result):
        super().__init__()
        self._on_result = on_result

    def __setitem__(self, key, value):
        super().__setitem__(key, value)
        try:
            self._on_result(key, value)
        except Exception as e:  # a progress hook must never stop the query run
            logger.warning("[ENIQ] progress callback failed for %s: %s", key, e)


def run_eniq_queries(sql_by_name, workers, out_dir, on_result=None):
    """
    Run {query_name: sql} on ENIQ with up to `workers` connections (see the
    module docstring). Returns (ordered, frames, query_errors, meta):
        ordered       one status dict per query, in input order
        frames        {query_name: DataFrame} for the queries that succeeded
        query_errors  {query_name: error text} for the others
        meta          workers_requested / workers_connected / connect_errors
    on_result(name, result), when given, is called (in the worker thread) as soon
    as each query finishes; result["_df"] is its DataFrame (None when it failed).
    """
    names = list(sql_by_name)
    jobs = queue.Queue()
    for name in names:
        jobs.put((name, sql_by_name[name]))

    results = _NotifyingResults(on_result) if on_result else {}
    connect_errors = []
    connected = []
    threads = [
        threading.Thread(target=_worker, name=f"eniq-{i}",
                         args=(i, jobs, results, out_dir, connect_errors, connected),
                         daemon=True)
        for i in range(min(workers, len(names)))
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    # Queries no worker could pick up (every connection attempt failed).
    conn_error = connect_errors[-1] if connect_errors else "not executed"
    ordered = []
    frames, query_errors = {}, {}
    for name in names:
        res = results.get(name) or {
            "kpi": name, "status": "FAILED",
            "error": f"No ENIQ connection: {conn_error}", "duration_s": 0,
        }
        res = {"query": res.pop("kpi", name), **res}
        df = res.pop("_df", None)
        if df is not None:
            frames[name] = df
        else:
            query_errors[name] = res.get("error", "failed")
        res["_df"] = df
        ordered.append(res)
    meta = {
        "workers_requested": len(threads),
        "workers_connected": len(connected),
        "connect_errors": sorted(set(connect_errors)),
    }
    return ordered, frames, query_errors, meta


class SybaseQueryView(APIView):
    """Run the Voice KPI ENIQ queries concurrently and return the calculated KPIs."""

    def get(self, request):
        try:
            start, end = _time_range(request.query_params)
            workers = _int_param(request.query_params.get("workers"),
                                 DEFAULT_WORKERS, 1, MAX_WORKERS, "workers")
            include_data = str(request.query_params.get("include_data", "")).lower() in ("1", "true", "yes")
            apply_thresholds = str(request.query_params.get("thresholds", "true")).lower() not in ("0", "false", "no")
            level = str(request.query_params.get("level") or "node").lower()
            if level not in LEVELS:
                raise ValueError(f"'level' must be one of {list(LEVELS)}")
            specs, names = _select(request.query_params.get("kpis"))
        except ValueError as e:
            return Response({"error": str(e)}, status=status.HTTP_400_BAD_REQUEST)

        timestamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
        out_dir = os.path.join(settings.OUTPUT_DIR, "VOICE", f"eniq_{timestamp}")
        os.makedirs(out_dir, exist_ok=True)

        started = time.monotonic()
        ordered, frames, query_errors, meta = run_eniq_queries(
            {name: render_query(name, start, end) for name in names},
            workers, out_dir)
        for res in ordered:
            df = res.pop("_df", None)
            if include_data and df is not None:
                res["results"] = df.to_dict(orient="records")

        kpi_blocks = calculate_voice_kpis(frames, specs=specs, level=level,
                                          query_errors=query_errors)
        outputs, output_frames = build_query_outputs(kpi_blocks, level=level)
        for table in outputs:
            df = output_frames.get(table["query"])
            table["csv"] = None
            if df is None:
                continue
            path = os.path.join(out_dir, f"{table['query']}_KPI.csv")
            try:
                df.to_csv(path, index=False)
                table["csv"] = path
            except Exception as e:
                logger.error("[ENIQ] writing %s failed: %s", path, e, exc_info=True)
        for b in kpi_blocks:  # values are in `outputs`
            b.pop("results", None)

        voice = None
        if apply_thresholds:
            voice = self._voice_thresholds(frames, specs, names, start, end, workers, out_dir,
                                           output_frames if level == "node" else None)

        succeeded = sum(1 for r in ordered if r["status"] == "SUCCESS")
        kpis_ok = sum(1 for b in kpi_blocks if b["status"] == "SUCCESS")
        body = {
            "start_date": start.strftime("%Y-%m-%d %H:%M:%S"),
            "end_date": end.strftime("%Y-%m-%d %H:%M:%S"),
            "hours": round((end - start).total_seconds() / 3600, 2),
            "level": level,
            "output_dir": out_dir,
            "total_kpis": len(kpi_blocks),
            "kpis_succeeded": kpis_ok,
            "kpis_failed": len(kpi_blocks) - kpis_ok,
            "total": len(ordered),
            "succeeded": succeeded,
            "failed": len(ordered) - succeeded,
            "workers_requested": meta["workers_requested"],
            "workers_connected": meta["workers_connected"],
            "connect_errors": meta["connect_errors"],
            "duration_s": round(time.monotonic() - started, 2),
            "outputs": outputs,
            "kpis": kpi_blocks,
            "queries": ordered,
            "voice": voice,
        }
        ok = kpis_ok if kpi_blocks else succeeded
        http_status = status.HTTP_200_OK if ok else status.HTTP_500_INTERNAL_SERVER_ERROR
        return Response(body, status=http_status)

    @staticmethod
    def _voice_thresholds(frames, specs, names, start, end, workers, out_dir, node_frames=None):
        """Voice category: baseline window (same range, one day earlier) + Voice thresholds."""
        day = datetime.timedelta(days=1)
        base_dir = os.path.join(out_dir, "baseline")
        os.makedirs(base_dir, exist_ok=True)
        base_ordered, base_frames, base_errors, base_meta = run_eniq_queries(
            {name: render_query(name, start - day, end - day) for name in names},
            workers, base_dir)
        for res in base_ordered:
            res.pop("_df", None)
        # Thresholds are per node: evaluate on node-level values whatever `level` was.
        cur_frames = node_frames
        if cur_frames is None:
            current = calculate_voice_kpis(frames, specs=specs, level="node")
            _tables, cur_frames = build_query_outputs(current, level="node")
        baseline = calculate_voice_kpis(base_frames, specs=specs, level="node", query_errors=base_errors)
        _tables, base_out = build_query_outputs(baseline, level="node")
        voice = evaluate_voice_thresholds(cur_frames, base_out)
        voice["baseline_window"] = {"start_date": (start - day).strftime("%Y-%m-%d %H:%M:%S"),
                                    "end_date": (end - day).strftime("%Y-%m-%d %H:%M:%S")}
        voice["baseline_queries"] = base_ordered
        try:
            if voice["results"]:
                path = os.path.join(out_dir, "VOICE_THRESHOLDS.csv")
                pd.DataFrame(voice["results"]).to_csv(path, index=False)
                voice["csv"] = path
        except Exception as e:
            logger.error("[ENIQ] writing voice threshold csv failed: %s", e, exc_info=True)
        return voice
