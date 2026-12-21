"""
5G setting check for the complainants (Smartcare table "5g_active_locked").

The table is keyed by IMSI, the portal sends MSISDNs. The IMSI of each
complainant is taken from the Smartcare rows already fetched for the request
(the Diameter / S6a queries return IMSI next to MSISDN), then the 5G flag of
those IMSIs is read through Trino for every day of the complaint window.

Result (details.five_g in the job):
    {state, message, days, complainants, imsi_found, no_imsi: [msisdn],
     rows: [{msisdn, imsi, date, flag}]}
    state: DATA | NO_IMSI | NO_DATA
"""

import datetime
import logging
import re

import pandas as pd

from ..constants.trino_5g_queries import FIVE_G_ACTIVE_LOCKED

logger = logging.getLogger(__name__)

ENTERED = "(entered IMSI)"  # key for an IMSI typed in the portal form
MAX_DAYS = 7      # a complaint window longer than this reads its last 7 days
IN_CHUNK = 500    # IMSIs per Trino query


def _id(value) -> str:
    """Digits of an MSISDN / IMSI cell (handles floats such as 6.02e14 -> '602...')."""
    if value is None:
        return ""
    try:
        if pd.isna(value):
            return ""
    except (TypeError, ValueError):
        pass
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    text = str(value).strip()
    if text.endswith(".0"):
        text = text[:-2]
    return re.sub(r"\D", "", text)


def _col(df, name):
    return next((c for c in df.columns if str(c).strip().lower() == name), None)


def imsi_by_msisdn(frame) -> dict:
    """{msisdn: [imsi, ...]} from a Smartcare frame with IMSI and MSISDN columns."""
    if not isinstance(frame, pd.DataFrame) or frame.empty:
        return {}
    imsi_col, msisdn_col = _col(frame, "imsi"), _col(frame, "msisdn")
    if imsi_col is None or msisdn_col is None:
        return {}
    out = {}
    for m, i in zip(frame[msisdn_col], frame[imsi_col]):
        m, i = _id(m), _id(i)
        if m and len(i) >= 6:
            out.setdefault(m, [])
            if i not in out[m]:
                out[m].append(i)
    return out


def complaint_days(start, end) -> list:
    """'YYYY-MM-DD' for every day from start to end (inclusive), at most MAX_DAYS."""
    first, last = pd.Timestamp(start).date(), pd.Timestamp(end).date()
    if last < first:
        first, last = last, first
    days = []
    d = first
    while d <= last:
        days.append(d.isoformat())
        d += datetime.timedelta(days=1)
    return days[-MAX_DAYS:]


def _tail(msisdn: str) -> str:
    return msisdn[-10:]  # 2010... vs 010... -> same subscriber


def _quoted(values):
    return ", ".join(f"'{v}'" for v in values)


def fetch_five_g_status(imsi_map: dict, days: list, msisdn_list=(), run_query=None) -> dict:
    """Read the 5G flag for the IMSIs in imsi_map on the given days."""
    if run_query is None:
        from ..utils.trino_client import run_trino_query as run_query

    complainants = [m for m in (_id(x) for x in (msisdn_list or [])) if m]
    found_tails = {_tail(m) for m in imsi_map}
    no_imsi = [m for m in complainants if _tail(m) not in found_tails]
    base = {
        "days": days,
        "complainants": len(complainants) or len(imsi_map),
        "imsi_found": len([m for m in imsi_map if m != ENTERED]),
        "no_imsi": no_imsi,
        "rows": [],
    }
    imsis = sorted({i for lst in imsi_map.values() for i in lst})
    if not imsis:
        return {**base, "state": "NO_IMSI",
                "message": "Smartcare returned no IMSI for the complainants, so the 5G setting can't be checked."}

    for d in days:  # pasted into the SQL: keep the format strict
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", d):
            raise ValueError(f"bad day {d!r}")
    frames = []
    for k in range(0, len(imsis), IN_CHUNK):
        sql = FIVE_G_ACTIVE_LOCKED.format(daypartitions=_quoted(days),
                                          imsis=_quoted(imsis[k:k + IN_CHUNK]))
        df = run_query(sql)
        if df is not None and not df.empty:
            frames.append(df)
    data = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()

    owner = {i: m for m, lst in imsi_map.items() for i in lst}
    rows = []
    if not data.empty:
        imsi_col, date_col, flag_col = _col(data, "imsi"), _col(data, "date"), _col(data, "flag")
        for rec in data.to_dict(orient="records"):
            imsi = _id(rec.get(imsi_col))
            flag = rec.get(flag_col)
            rows.append({
                "msisdn": owner.get(imsi, ""),
                "imsi": imsi,
                "date": None if rec.get(date_col) is None else str(rec.get(date_col)),
                "flag": None if flag is None or (isinstance(flag, float) and pd.isna(flag)) else str(flag),
            })
    rows = list({(r["msisdn"], r["imsi"], r["date"], r["flag"]): r for r in rows}.values())
    rows.sort(key=lambda r: (r["msisdn"], r["imsi"], r["date"] or ""))
    if not rows:
        return {**base, "state": "NO_DATA",
                "message": f"No 5G active/locked record for the complainants' IMSIs on {', '.join(days)}."}
    return {**base, "rows": rows, "state": "DATA", "message": ""}


def retrieve_five_g_status(smartcare, ctx) -> dict:
    """Pipeline entry: Smartcare task result + request context -> details.five_g."""
    smartcare = smartcare if isinstance(smartcare, dict) else {}
    imsi_map = dict(smartcare.get("imsi_by_msisdn") or {})
    if not imsi_map:  # older cached Smartcare results: read the processed rows
        imsi_map = imsi_by_msisdn(smartcare.get("processed_data"))
    # An IMSI typed in the portal form is checked too.
    for i in re.split(r"[,\s;]+", str(ctx.get("imsi") or "")):
        i = _id(i)
        if len(i) >= 6 and i not in {x for lst in imsi_map.values() for x in lst}:
            imsi_map.setdefault(ENTERED, []).append(i)
    days = complaint_days(ctx["start_dt"], ctx["end_dt"])
    return fetch_five_g_status(imsi_map, days, ctx.get("msisdn_list") or [])
