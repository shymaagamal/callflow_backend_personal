"""
Category thresholds read from the data/threshold file (settings.THRESHOLDING_SHEET_PATH).

The same workbook is copied into every RCA request folder and read by the RCA
HTML tool, so the backend reads the rules from it too instead of keeping a
second copy in Python:

    sheet "TX"     Viavi transport KPIs (category Viavi) columns: Original Name,
                                                         Representation Name,
                                                         Alarming Threshold
    sheet "Voice"  Voice KPIs calculated from ENIQ       same columns + Filename
                                                         (<ENIQ query>_KPI)

Rule text is parsed with ``parse_rule_text``, a port of parseRuleText() in
rca_tool_V25.html, so the result plugs straight into
``orchestration.analyzers.rca_threshold.check_threshold``. Two additions the
HTML parser does not have (the HTML tool never reads these rows):
    * "KPI > 500 AND Deviation > 100%"  - absolute clause written as "KPI <op> <n>"
    * "!= Total Clean"                  - categorical rule on the Viavi status column

The workbook is read once and re-read only when its modification time changes.
"""

from __future__ import annotations

import logging
import os
import re
import threading
from typing import Any, Dict, List, Optional

from django.conf import settings

logger = logging.getLogger(__name__)

VIAVI = "TX"      # sheet holding the Viavi category's thresholds (name kept as TX)
VOICE = "Voice"

_DEV_RE = re.compile(r"Deviation(?:\s+Rate)?\s*>\s*(-?\s*[\d.]+)%", re.I)
_ABS_PATTERNS = (
    re.compile(r"KPI\s+(?:SR|FR)\s*([<>])\s*([\d.]+)%?", re.I),   # "KPI SR < 80%"
    re.compile(r"%\s*([<>])\s*([\d.]+)%?"),                       # "% > 80%"
    re.compile(r"Rejections\s*([<>])\s*([\d.]+)", re.I),          # "Rejections >1000"
    re.compile(r"^([<>])\s*([\d.]+)"),                            # "> 1000"
    re.compile(r"KPI\s*([<>])\s*([\d.]+)%?", re.I),               # "KPI > 500" (Voice sheet)
)
_NOT_EQUAL_RE = re.compile(r"^\s*!=\s*(.+?)\s*$")

_cache_lock = threading.Lock()
_cache: Dict[str, Any] = {"key": None, "sheets": {}}


def parse_rule_text(text) -> Optional[Dict[str, Any]]:
    """Threshold text -> RCA rule dict (see rca_threshold), or None if not a numeric rule."""
    if text is None:
        return None
    text = str(text).strip()
    if not text or text.lower() == "nan":
        return None
    upper = text.upper()
    rule: Dict[str, Any] = {
        "logic": "AND" if (" AND " in upper or " + " in text) else ("OR" if " OR " in upper else "SINGLE"),
    }
    text_for_abs = text
    dev = _DEV_RE.search(text)
    if dev:
        dv = float(dev.group(1).replace(" ", ""))
        rule["devDev"] = "drop" if dv < 0 else "rise"
        rule["devPct"] = abs(dv)
        text_for_abs = re.sub(r"[\s,]*(AND|OR|\+)[\s,]*$", "", text[:dev.start()], flags=re.I).strip()
    for pat in _ABS_PATTERNS:
        m = pat.search(text_for_abs)
        if m:
            rule["operator"] = m.group(1).strip()
            rule["value"] = float(m.group(2))
            break
    rule["severity"] = "CRITICAL"
    return rule if (rule.get("operator") or rule.get("devDev")) else None


def parse_status_rule(text) -> Optional[str]:
    """'!= Total Clean' -> 'Total Clean' (the only status that is not alarming)."""
    m = _NOT_EQUAL_RE.match(str(text or ""))
    return m.group(1) if m else None


def _sheet_path() -> str:
    return str(getattr(settings, "THRESHOLDING_SHEET_PATH", "") or "")


def _read_workbook(path: str) -> Dict[str, List[Dict[str, Any]]]:
    import openpyxl  # already a project dependency (requirements.txt)
    wb = openpyxl.load_workbook(path, read_only=True, data_only=True)
    try:
        out = {}
        for ws in wb.worksheets:
            rows = list(ws.iter_rows(values_only=True))
            if not rows:
                continue
            header = [str(h).strip() if h is not None else "" for h in rows[0]]
            out[ws.title] = [
                {header[i]: v for i, v in enumerate(r) if i < len(header) and header[i]}
                for r in rows[1:] if any(v is not None for v in r)
            ]
        return out
    finally:
        wb.close()


def _sheets() -> Dict[str, List[Dict[str, Any]]]:
    path = _sheet_path()
    try:
        key = (path, os.path.getmtime(path))
    except OSError as e:
        logger.error("[THRESHOLDS] threshold file not readable (%s): %s", path, e)
        return {}
    with _cache_lock:
        if _cache["key"] != key:
            try:
                _cache["sheets"] = _read_workbook(path)
                _cache["key"] = key
                logger.info("[THRESHOLDS] loaded %s sheets=%s", path, list(_cache["sheets"]))
            except Exception as e:
                logger.error("[THRESHOLDS] failed to read %s: %s", path, e, exc_info=True)
                return {}
        return _cache["sheets"]


def _col(row: Dict[str, Any], *patterns: str):
    for k, v in row.items():
        if any(re.search(p, k, re.I) for p in patterns):
            return v
    return None


def category_rules(category: str) -> List[Dict[str, Any]]:
    """
    Rules of one category sheet:
        [{kpi, display_name, text, rule, status_ok, filename}]
    ``rule`` is the numeric RCA rule (None for a status row); ``status_ok`` is set
    for "!= <value>" rows. Rows without a threshold are left out.
    """
    sheet = _sheets().get(category)
    if sheet is None:
        logger.warning("[THRESHOLDS] sheet %r not found in %s", category, _sheet_path())
        return []
    rules = []
    for row in sheet:
        kpi = _col(row, r"^kpi$", r"original.?name")
        text = _col(row, r"threshold", r"alarm")
        if kpi is None or text is None:
            continue
        kpi = str(kpi).strip()
        rule = parse_rule_text(text)
        status_ok = None if rule else parse_status_rule(text)
        if not rule and not status_ok:
            logger.warning("[THRESHOLDS] %s/%s: cannot parse %r - skipped", category, kpi, text)
            continue
        filename = _col(row, r"^file")
        rules.append({
            "kpi": kpi,
            "display_name": str(_col(row, r"representation") or kpi).strip(),
            "text": str(text).strip(),
            "rule": rule,
            "status_ok": status_ok,
            "filename": str(filename).strip() if filename else None,
        })
    return rules


def clear_cache():
    with _cache_lock:
        _cache["key"] = None
        _cache["sheets"] = {}
