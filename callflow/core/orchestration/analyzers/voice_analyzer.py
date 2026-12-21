"""
Voice analyzer (category "Voice"): ENIQ counters -> Voice KPIs -> Voice thresholds.

  * KPI calculation   services/eniq_voice_kpi_service (formulas from the
                      Voice ENIQ Formules sheet, constants/voice_kpis_Eniq_Formulas.py)
  * thresholds        "Voice" sheet of data/thresholds.xlsx, applied per node,
                      complaint window vs the same window one day earlier
  * output            the common analyzer contract (base.build_result); the
                      abnormal rows use the Viavi/NPP chart-row shape with the
                      node in place of the site.

Input is what pipeline.retrieve_voice returns:
    {"applicable": bool, "frames": {query: raw ENIQ DataFrame}, "errors": {...},
     "queries": [...], "windows": {"current": (start, end), "baseline": (start, end)},
     "out_dir": str}
"""

from __future__ import annotations

import logging
import os
from typing import Any, Dict

from .base import build_result, compute_state, STATE_NOT_RUN

logger = logging.getLogger(__name__)

STATE_NOT_APPLICABLE = "NOT_APPLICABLE"


def _split_by_window(frames, start, end):
    import pandas as pd
    from ...constants.voice_kpis_Eniq_Formulas import DATETIME_COLUMNS
    out = {}
    for query, df in (frames or {}).items():
        if df is None:
            continue
        cols = {str(c).upper(): c for c in df.columns}
        tcol = next((cols[c] for c in DATETIME_COLUMNS if c in cols), None)
        if tcol is None:
            out[query] = df
            continue
        t = pd.to_datetime(df[tcol], errors="coerce")
        out[query] = df[(t >= pd.Timestamp(start)) & (t <= pd.Timestamp(end))]
    return out


def _series(frames_by_window, query, column, node):
    """[{datetime, value}] for one node/KPI across both windows (chart rows)."""
    import pandas as pd
    from ...services.eniq_voice_kpi_service import _layout_header, _time_header
    node_col, time_col = _layout_header(query, "node"), _time_header(query)
    points = []
    for frames in frames_by_window:
        df = (frames or {}).get(query)
        if df is None or df.empty or column not in df.columns or node_col not in df.columns:
            continue
        sub = df[df[node_col] == node]
        for t, v in zip(sub[time_col] if time_col in sub.columns else [], sub[column]):
            if v is None or pd.isna(v):
                continue
            ts = pd.to_datetime(t, errors="coerce")
            if pd.isna(ts):
                continue
            points.append({"datetime": ts.isoformat() + "Z", "value": round(float(v), 3)})
    return sorted(points, key=lambda p: p["datetime"])


def shape_voice_abnormal(abnormal_rows, frames_by_window):
    """[{site_name: node, node, system:'Voice', impacted_customers: None, degraded_kpis: [...]}]."""
    by_node: Dict[Any, Dict[str, Any]] = {}
    for row in abnormal_rows:
        entry = by_node.setdefault(row["node"], {
            "site_name": row["node"], "node": row["node"], "system": "Voice",
            "impacted_customers": None, "degraded_kpis": [],
        })
        entry["degraded_kpis"].append({
            "name": row["display_name"],
            "kpi": row["kpi"],
            "query": row["query"],
            "current_value": row["current_value"],
            "previous_value": row["previous_value"],
            "deviation_pct": row["deviation_pct"],
            "severity": row["severity"],
            "threshold": row["threshold"],
            "message": row["message"],
            "kpi_data": _series(frames_by_window, row["query"], row["kpi"], row["node"]),
            "site_name": row["node"],
        })
    return list(by_node.values())


class VoiceAnalyzer:
    system = "voice"

    def __init__(self, log=None):
        self.log = log or logger

    def analyze(self, voice_raw, smartcare, ctx) -> Dict[str, Any]:
        raw = voice_raw or {}
        if not raw.get("applicable"):
            return build_result(
                self.system, state=STATE_NOT_APPLICABLE, analysis_run=False,
                message=f"Voice category runs for Voice complaints only "
                        f"(Complain_Type={ctx.get('complain_type')!r}).",
                summary={"entities_analyzed": 0, "affected_count": 0,
                         "has_abnormal_kpis": False, "all_clean": False},
            )

        from ...services.eniq_voice_kpi_service import (
            build_query_outputs, calculate_voice_kpis, evaluate_voice_thresholds,
        )
        windows = raw.get("windows") or {}
        cur_w, base_w = windows.get("current"), windows.get("baseline")
        frames, errors = raw.get("frames") or {}, raw.get("errors") or {}

        cur_blocks = calculate_voice_kpis(_split_by_window(frames, *cur_w), level="node", query_errors=errors)
        cur_tables, cur_frames = build_query_outputs(cur_blocks, level="node")
        base_blocks = calculate_voice_kpis(_split_by_window(frames, *base_w), level="node", query_errors=errors)
        _base_tables, base_frames = build_query_outputs(base_blocks, level="node")

        evaluation = evaluate_voice_thresholds(cur_frames, base_frames)

        # RCA files: one table per query with BOTH windows (yesterday's hours
        # first), because the RCA tool takes the baseline from the same file.
        # Kept on the raw result for the portal to write (never serialized).
        if isinstance(voice_raw, dict) and not raw.get("partial"):
            import pandas as pd
            rca_tables = {}
            for query in sorted(set(base_frames) | set(cur_frames)):
                parts = [f for f in (base_frames.get(query), cur_frames.get(query))
                         if f is not None and not f.empty]
                if parts:
                    rca_tables[query] = pd.concat(parts, ignore_index=True)
            voice_raw["_rca_tables"] = rca_tables
        abnormal = shape_voice_abnormal(evaluation["abnormal"], (base_frames, cur_frames))

        self._write_files(raw.get("out_dir"), cur_frames, evaluation)

        entities = evaluation["nodes_evaluated"]
        affected = evaluation["nodes_affected"]
        kpis_ok = sum(1 for b in cur_blocks if b.get("status") == "SUCCESS")
        state, message = compute_state(True, entities, affected)
        if kpis_ok == 0:
            state, message = STATE_NOT_RUN, "No Voice KPI could be calculated from ENIQ."
        return build_result(
            self.system, state=state, message=message, analysis_run=kpis_ok > 0,
            summary={
                "category": "Voice",
                "nodes_affected_count": affected,
                "entities_analyzed": entities,
                "affected_count": affected,
                "abnormal_kpi_count": len(evaluation["abnormal"]),
                "has_abnormal_kpis": affected > 0,
                "all_clean": entities > 0 and affected == 0,
                "kpis_calculated": kpis_ok,
                "kpis_failed": len(cur_blocks) - kpis_ok,
            },
            metrics={"rules": evaluation["rules"]},
            affected={"nodes_list": sorted({str(r["node"]) for r in evaluation["abnormal"]})},
            details={
                "thresholds": evaluation["results"],
                "outputs": [{k: v for k, v in t.items() if k != "csv"} for t in cur_tables],
                "queries": raw.get("queries") or [],
                "windows": {k: [str(v[0]), str(v[1])] for k, v in windows.items()},
            },
            abnormal_kpis=abnormal,
            insights=[message],
        )

    def _write_files(self, out_dir, cur_frames, evaluation):
        if not out_dir:
            return
        try:
            import pandas as pd
            os.makedirs(out_dir, exist_ok=True)
            for query, df in (cur_frames or {}).items():
                df.to_csv(os.path.join(out_dir, f"{query}_KPI.csv"), index=False)
            if evaluation["results"]:
                pd.DataFrame(evaluation["results"]).to_csv(
                    os.path.join(out_dir, "VOICE_THRESHOLDS.csv"), index=False)
        except Exception as e:
            self.log.warning("Voice output files could not be written: %s", e)
