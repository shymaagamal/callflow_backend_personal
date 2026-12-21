"""
5G active / locked flag per IMSI and day (Smartcare table, read through Trino).

-- close setting flag
Template placeholders (filled by services/five_g_service.py, values validated
there: digits-only IMSIs, YYYY-MM-DD days):
    {daypartitions}  'YYYY-MM-DD', ...   every day of the complaint window
    {imsis}          'IMSI', ...         the complainants' IMSIs (from Smartcare)
"""

FIVE_G_ACTIVE_LOCKED = """select
 date,
 imsi,
 flag
 from hive.smartcare."5g_active_locked"
 where daypartition IN ({daypartitions})
 and imsi IN ({imsis})"""
