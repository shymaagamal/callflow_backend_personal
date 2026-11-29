"""
Viavi retrieval from the Viavi ClickHouse database.

Source table (settings.VIAVI_CH_DATABASE.VIAVI_CH_TABLE), one row per site per
15-minute interval:

    ts_start, ts_end            DateTime('Africa/Cairo'), interval = [ts_start, ts_end)
    site_id, mtx, region        LowCardinality(String)
    hub_id, hub                 Nullable(String)
    be_fd_ms, be_fdv_ms         Nullable(Float64)  BE delay / jitter, ms
    be_flr_dl, be_flr_ul        Nullable(Float64)  BE loss to / from the site, %
    sig_fd_ms, sig_fdv_ms       Nullable(Float64)  signaling delay / jitter, ms
    sig_flr_dl, sig_flr_ul      Nullable(Float64)  signaling loss to / from the site, %
    n_valid                     UInt8              valid 5-min readings (0-3)
    tier                        Nullable(UInt8)    0-3, NULL when Down
    status                      Down / Violating / Clean / Total Clean
    worst_kpi                   KPI behind the tier ("Down" when Down)
    inserted_at                 DateTime('Africa/Cairo')

Returned DataFrame: the columns above (NULL -> NaN / None, times as naive
Africa/Cairo timestamps) plus two compatibility columns the existing consumers
key on, so they did not have to change:

    PERIOD_TIMESTAMP = ts_start   (time axis: KPIAnalyzer, NCI, RCA tool)
    FLWID            = site_id    (entity key: KPIAnalyzer, NCI, RCA tool)

Site matching keeps the old rule (a requested site matches when it is
contained in the identifier, case-insensitive), now on site_id.
"""
import datetime
import logging

import pandas as pd
from django.conf import settings

from ..utils.file_cache import cache_get, cache_set, make_viavi_cache_key

logger = logging.getLogger(__name__)

# Viavi data refreshes at 15-min periods; 30-min TTL is safe.
VIAVI_CACHE_TTL = 1800
VIAVI_TZ = "Africa/Cairo"

VIAVI_DIMENSIONS = ["site_id", "mtx", "region", "hub_id", "hub"]
VIAVI_KPI_COLUMNS = [
    "be_fd_ms", "be_fdv_ms", "be_flr_dl", "be_flr_ul",
    "sig_fd_ms", "sig_fdv_ms", "sig_flr_dl", "sig_flr_ul",
]
VIAVI_SCHEMA_COLUMNS = (
    ["ts_start", "ts_end"] + VIAVI_DIMENSIONS + VIAVI_KPI_COLUMNS
    + ["n_valid", "tier", "status", "worst_kpi", "inserted_at"]
)
# Compatibility aliases (see module docstring).
TIME_COL = "PERIOD_TIMESTAMP"
SITE_COL = "FLWID"
VIAVI_COLUMNS = [TIME_COL, SITE_COL] + VIAVI_SCHEMA_COLUMNS

STATUS_TOTAL_CLEAN = "Total Clean"

# Input formats the callers pass (portal/NCI use the old Oracle 12-hour mask).
_INPUT_FORMATS = ("%Y-%m-%d %I:%M %p", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%dT%H:%M:%S")


def empty_viavi_frame() -> pd.DataFrame:
    return pd.DataFrame(columns=VIAVI_COLUMNS)


def _to_local_str(value) -> str:
    """Caller time (datetime or one of _INPUT_FORMATS) -> 'YYYY-MM-DD HH:MM:SS' Cairo local."""
    if isinstance(value, (datetime.datetime, pd.Timestamp)):
        ts = pd.Timestamp(value)
        if ts.tzinfo is not None:
            ts = ts.tz_convert(VIAVI_TZ).tz_localize(None)
        return ts.strftime("%Y-%m-%d %H:%M:%S")
    text = str(value).strip()
    for fmt in _INPUT_FORMATS:
        try:
            return datetime.datetime.strptime(text, fmt).strftime("%Y-%m-%d %H:%M:%S")
        except ValueError:
            continue
    raise ValueError(f"Unrecognised Viavi time value: {value!r}")




def build_viavi_query():
    cols = ",\n            ".join(VIAVI_SCHEMA_COLUMNS)
    return f"""
        SELECT
            {cols}
        FROM viavi.e2e_site_status_15m 
        WHERE ts_start >= toDateTime({{start:String}}, '{VIAVI_TZ}')
          AND ts_start <= toDateTime({{end:String}}, '{VIAVI_TZ}')
          AND multiSearchAnyCaseInsensitive(site_id, {{sites:Array(String)}})
        ORDER BY ts_start, site_id
    """


def normalize_viavi_frame(df: pd.DataFrame) -> pd.DataFrame:
    """Apply the schema types and add the compatibility columns."""
    if df is None or df.empty:
        return empty_viavi_frame()
    df = df.copy()
    missing = [c for c in VIAVI_SCHEMA_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(f"Missing expected columns in Viavi result: {missing}")
    for c in ("ts_start", "ts_end", "inserted_at"):
        ts = pd.to_datetime(df[c], errors="coerce")
        if getattr(ts.dt, "tz", None) is not None:
            ts = ts.dt.tz_convert(VIAVI_TZ).dt.tz_localize(None)
        df[c] = ts
    for c in VIAVI_KPI_COLUMNS + ["n_valid", "tier"]:
        df[c] = pd.to_numeric(df[c], errors="coerce")       # NULL -> NaN (never 0)
    for c in VIAVI_DIMENSIONS + ["status", "worst_kpi"]:
        df[c] = pd.Series([None if v is None or (isinstance(v, float) and pd.isna(v)) else v
                           for v in df[c]], index=df.index, dtype=object)
    df["region"] = df["region"].map(lambda v: "Unknown" if v is None or v == "" else v)
    df[TIME_COL] = df["ts_start"]
    df[SITE_COL] = df["site_id"]
    return df[VIAVI_COLUMNS]


def viaviQueries(conn, start_date, end_date, suspected_sites, logs_file, timestamp):
    if not conn:
        error_msg = "No Viavi connection provided"
        logger.error(error_msg)
        with open(logs_file, 'a') as f:
            f.write(error_msg + '\n')
        raise ValueError(error_msg)

    if not suspected_sites:
        logger.info("No suspected sites provided → returning empty DataFrame")
        return empty_viavi_frame()

    # ── Cache check ───────────────────────────────────────────────────────────
    cache_key = make_viavi_cache_key(suspected_sites, str(start_date), str(end_date))
    cached = cache_get(cache_key)
    if cached is not None and SITE_COL in getattr(cached, "columns", []) and "site_id" in cached.columns:
        logger.info(f"[VIAVI CACHE HIT] {len(suspected_sites)} sites")
        return cached

    params = {
        "start": _to_local_str(start_date),
        "end": _to_local_str(end_date),
        "sites": [str(s) for s in suspected_sites if str(s).strip()],
    }
    query = build_viavi_query()
    with open(logs_file, 'a') as f:
        f.write(f"Viavi query executed:\n{query}\nparams: {params}\n\n")
    try:
        viavi_output = normalize_viavi_frame(conn.query_df(query, params))
        logger.info(f"Viavi query returned {len(viavi_output)} rows")
        if not viavi_output.empty:
            cache_set(cache_key, viavi_output, ttl_seconds=VIAVI_CACHE_TTL)
        return viavi_output
    except Exception as e:
        error_msg = f"Viavi query failed: {str(e)}"
        logger.error(error_msg, exc_info=True)
        with open(logs_file, 'a') as f:
            f.write(error_msg + '\n')
            f.write(f"Query was:\n{query}\nparams: {params}\n")
        # Raise so upper layers can catch and report
        raise RuntimeError(error_msg) from e
