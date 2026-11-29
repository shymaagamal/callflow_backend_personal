"""
Tests for the Viavi / Voice categories.

    python manage.py test callflow.core.services.tests_viavi_voice

1. data/thresholds.xlsx: Viavi rules from the TX sheet, Voice rules from Voice,
   every Voice row mapped to an ENIQ KPI column.
2. Viavi: ClickHouse HTTP client (TSV typing, NULLs, query parameters),
   viaviQueries on the new schema, KPIAnalyzer.analyze_viavi with the Viavi
   sheet (absolute, deviation, status rule, NULL readings).
3. Voice: ENIQ query rendering, threshold evaluation per node, VoiceAnalyzer,
   the voice tasks in the Core DAG, the voice-kpi-eniq endpoint.
4. The RCA HTML tool reads the TX sheet and the new Viavi columns
   (headless Chromium; skipped when Playwright / vendor files are missing).
"""

import datetime as dt
import os
import shutil
import tempfile
import uuid
from pathlib import Path
from unittest import mock, skipUnless

import numpy as np
import pandas as pd
from django.conf import settings
from django.test import SimpleTestCase, override_settings
from rest_framework.test import APIRequestFactory

from . import threshold_sheet as ts
from .eniq_voice_kpi_service import (
    evaluate_voice_thresholds, resolve_threshold_column, voice_threshold_rules,
)
from .kpi_analyzer import KPIAnalyzer
from .viavi_service import (
    VIAVI_COLUMNS, normalize_viavi_frame, viaviQueries, build_viavi_query,
)
from ..constants.voice_kpis_Eniq_Formulas import QUERY_OUTPUTS
from ..constants.voice_kpis_Eniq_Queries import VOICE_KPI_ENIQ_QUERIES, render_query
from ..utils.connections import ViaviClickHouseConnection

SHEET = Path(settings.BASE_DIR) / "data" / "thresholds.xlsx"
T0 = pd.Timestamp("2026-11-29 10:00:00")


def viavi_frame(site, times, **kpis):
    rows = []
    for t in times:
        t = pd.Timestamp(t)
        row = {"ts_start": t, "ts_end": t + dt.timedelta(minutes=15), "site_id": site,
               "mtx": "MTX1", "region": "Delta", "hub_id": None, "hub": None,
               "be_fd_ms": 4.0, "be_fdv_ms": 0.5, "be_flr_dl": 0.0, "be_flr_ul": 0.0,
               "sig_fd_ms": 4.0, "sig_fdv_ms": 0.5, "sig_flr_dl": 0.0, "sig_flr_ul": 0.0,
               "n_valid": 3, "tier": 0, "status": "Total Clean", "worst_kpi": "",
               "inserted_at": t}
        for k, v in kpis.items():
            row[k] = v(t) if callable(v) else v
        rows.append(row)
    return normalize_viavi_frame(pd.DataFrame(rows))


# ------------------------------------------------------------ 1. thresholds
class ThresholdSheetTests(SimpleTestCase):

    def test_rule_text_parsing(self):
        p = ts.parse_rule_text
        self.assertEqual(p("Deviation > 20%"),
                         {"logic": "SINGLE", "devDev": "rise", "devPct": 20.0, "severity": "CRITICAL"})
        self.assertEqual(p(" > 1%"), {"logic": "SINGLE", "operator": ">", "value": 1.0, "severity": "CRITICAL"})
        r = p("KPI > 1% OR Deviation > 20%")
        self.assertEqual((r["logic"], r["operator"], r["value"], r["devDev"], r["devPct"]), ("OR", ">", 1.0, "rise", 20.0))
        r = p("KPI < 0.6 OR Deviation > -20%")
        self.assertEqual((r["operator"], r["value"], r["devDev"], r["devPct"]), ("<", 0.6, "drop", 20.0))
        r = p("KPI > 500 AND Deviation > 100%")
        self.assertEqual((r["logic"], r["operator"], r["value"], r["devPct"]), ("AND", ">", 500.0, 100.0))
        self.assertIsNone(p("!= Total Clean"))
        self.assertEqual(ts.parse_status_rule("!= Total Clean"), "Total Clean")

    def test_sheet_names_kept(self):
        import openpyxl
        names = openpyxl.load_workbook(SHEET, read_only=True).sheetnames
        self.assertIn("TX", names)        # Viavi thresholds stay in the TX sheet
        self.assertIn("Voice", names)
        self.assertEqual(ts.VIAVI, "TX")

    def test_viavi_rules_cover_every_viavi_kpi(self):
        ts.clear_cache()
        rules = KPIAnalyzer().viavi_rules()
        self.assertEqual(rules["source"], "sheet")
        self.assertEqual(sorted(rules["kpis"]), sorted([
            "be_fd_ms", "be_fdv_ms", "be_flr_dl", "be_flr_ul",
            "sig_fd_ms", "sig_fdv_ms", "sig_flr_dl", "sig_flr_ul"]))
        self.assertEqual(rules["status_ok"], "Total Clean")
        rule, name = rules["kpis"]["be_flr_dl"]
        self.assertEqual((rule["operator"], rule["value"], name), (">", 1.0, "BE Pktloss DL"))
        rule, _ = rules["kpis"]["sig_fd_ms"]
        self.assertEqual((rule["devDev"], rule["devPct"]), ("rise", 20.0))

    def test_every_voice_row_maps_to_an_eniq_kpi(self):
        ts.clear_cache()
        rows = voice_threshold_rules()
        self.assertEqual(len(rows), 22)
        unmapped = [(r["kpi"], r["filename"]) for r in rows if not (r["query"] and r["column"] and r["rule"])]
        self.assertEqual(unmapped, [])
        by_kpi = {r["kpi"]: r for r in rows}
        self.assertEqual(by_kpi["BGF Packetloss %"]["column"], "Packetloss %")
        self.assertEqual(by_kpi["PMPROCESSORLOAD"]["column"], "PMPROCESSORLOAD")
        self.assertEqual(by_kpi["MSC_Total_LU SR"]["query"], "MGW_LU_UPD_IL")
        for r in rows:  # the column is one of that query's output headers
            self.assertIn(r["column"], [h for h, _ in QUERY_OUTPUTS[r["query"]]])

    def test_missing_sheet_falls_back(self):
        with override_settings(THRESHOLDING_SHEET_PATH="/nonexistent/thresholds.xlsx"):
            ts.clear_cache()
            rules = KPIAnalyzer().viavi_rules()
        ts.clear_cache()
        self.assertEqual(rules["source"], "fallback")
        self.assertIn("be_flr_dl", rules["kpis"])


# ------------------------------------------------------------ 2. viavi
class _FakeResponse:
    def __init__(self, text, status=200):
        self.text, self.status_code = text, status


class ClickHouseClientTests(SimpleTestCase):

    def _conn(self, text):
        conn = ViaviClickHouseConnection("h", 8123, "viavi", "u", "p")
        calls = []

        def post(url, params=None, data=None, timeout=None):
            calls.append({"url": url, "params": params, "sql": data.decode()})
            return _FakeResponse(text)
        conn._session.post = post
        return conn, calls

    def test_types_nulls_and_parameters(self):
        tsv = ("ts_start\tsite_id\thub_id\tbe_fd_ms\ttier\tstatus\n"
               "DateTime('Africa/Cairo')\tLowCardinality(String)\tNullable(String)\t"
               "Nullable(Float64)\tNullable(UInt8)\tLowCardinality(String)\n"
               "2026-11-29 10:00:00\tLU4821\t\\N\t4.25\t\\N\tDown\n"
               "2026-11-29 10:15:00\tLU4821\tHUB7\t\\N\t2\tViolating\n")
        conn, calls = self._conn(tsv)
        df = conn.query_df("SELECT 1", {"sites": ["LU4821", "O'X"], "start": "2026-11-29 10:00:00"})
        self.assertEqual(calls[0]["params"]["param_sites"], "['LU4821','O\\'X']")
        self.assertEqual(calls[0]["params"]["param_start"], "2026-11-29 10:00:00")
        self.assertEqual(calls[0]["params"]["database"], "viavi")
        self.assertTrue(calls[0]["sql"].endswith("FORMAT TabSeparatedWithNamesAndTypes"))
        self.assertEqual(df["ts_start"].tolist(), [T0, T0 + dt.timedelta(minutes=15)])
        self.assertIsNone(df["hub_id"][0])
        self.assertEqual(df["hub_id"][1], "HUB7")
        self.assertEqual(df["be_fd_ms"][0], 4.25)
        self.assertTrue(np.isnan(df["be_fd_ms"][1]))
        self.assertTrue(np.isnan(df["tier"][0]))
        self.assertEqual(df["tier"][1], 2)

    def test_http_error_is_raised(self):
        conn = ViaviClickHouseConnection("h", 8123, "viavi", "u", "p")
        conn._session.post = lambda *a, **k: _FakeResponse("Code: 516. Authentication failed", 516)
        with self.assertRaisesRegex(RuntimeError, "ClickHouse HTTP 516"):
            conn.query_df("SELECT 1")


class _FakeViaviConn:
    def __init__(self, df):
        self.df, self.calls = df, []

    def query_df(self, sql, params=None):
        self.calls.append((sql, params))
        return self.df.copy()


@override_settings(VIAVI_CH_TABLE="viavi_site_15m", VIAVI_CH_DATABASE="viavi")
class ViaviServiceTests(SimpleTestCase):

    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.log = os.path.join(self.tmp, "log.txt")

    def _raw(self):
        df = viavi_frame("LU4821", [T0, T0 + dt.timedelta(minutes=15)])
        df = df.drop(columns=["PERIOD_TIMESTAMP", "FLWID"])
        df.loc[0, "be_fd_ms"] = np.nan
        df.loc[0, "region"] = None
        return df

    def test_query_uses_new_schema_and_parameters(self):
        sql = build_viavi_query()
        self.assertIn("FROM viavi.viavi_site_15m", sql)
        self.assertIn("{start:String}", sql)
        self.assertIn("multiSearchAnyCaseInsensitive(site_id, {sites:Array(String)})", sql)
        for col in ("ts_start", "site_id", "mtx", "hub_id", "be_flr_dl", "sig_fdv_ms", "worst_kpi"):
            self.assertIn(col, sql)

    def test_viavi_queries_maps_new_schema(self):
        conn = _FakeViaviConn(self._raw())
        with mock.patch("callflow.core.services.viavi_service.cache_get", return_value=None), \
                mock.patch("callflow.core.services.viavi_service.cache_set"):
            df = viaviQueries(conn, "2026-11-29 09:00 AM", "2026-11-29 01:30 PM", ["LU4821"], self.log, "ts")
        _sql, params = conn.calls[0]
        self.assertEqual(params, {"start": "2026-11-29 09:00:00", "end": "2026-11-29 13:30:00",
                                  "sites": ["LU4821"]})
        self.assertEqual(list(df.columns), VIAVI_COLUMNS)
        self.assertEqual(df["FLWID"].tolist(), ["LU4821", "LU4821"])
        self.assertEqual(df["PERIOD_TIMESTAMP"].tolist(), df["ts_start"].tolist())
        self.assertTrue(np.isnan(df["be_fd_ms"][0]))        # NULL stays NULL, never 0
        self.assertEqual(df["region"][0], "Unknown")

    def test_missing_column_and_table(self):
        conn = _FakeViaviConn(self._raw().drop(columns=["worst_kpi"]))
        with mock.patch("callflow.core.services.viavi_service.cache_get", return_value=None):
            with self.assertRaisesRegex(RuntimeError, "worst_kpi"):
                viaviQueries(conn, T0, T0, ["LU4821"], self.log, "ts")
        with override_settings(VIAVI_CH_TABLE=None):
            with mock.patch("callflow.core.services.viavi_service.cache_get", return_value=None):
                with self.assertRaisesRegex(ValueError, "VIAVI_CH_TABLE"):
                    viaviQueries(conn, T0, T0, ["LU4821"], self.log, "ts")

    def test_no_sites_returns_empty_schema_frame(self):
        df = viaviQueries(_FakeViaviConn(self._raw()), T0, T0, [], self.log, "ts")
        self.assertTrue(df.empty)
        self.assertEqual(list(df.columns), VIAVI_COLUMNS)


class ViaviAnalysisTests(SimpleTestCase):

    def setUp(self):
        ts.clear_cache()
        self.cur = (T0, T0 + dt.timedelta(hours=2))
        self.prev = (T0 - dt.timedelta(days=1), T0 + dt.timedelta(hours=2) - dt.timedelta(days=1))

    def _times(self, start):
        return pd.date_range(start, start + dt.timedelta(hours=2), freq="15min")

    def _analyze(self, df):
        return KPIAnalyzer().analyze_viavi(df, ["LU4821"], *self.cur, *self.prev, "ts")

    def test_clean_site_not_affected(self):
        df = pd.concat([viavi_frame("LU4821", self._times(self.prev[0])),
                        viavi_frame("LU4821", self._times(self.cur[0]))])
        self.assertEqual(self._analyze(df)["affected_sites_count"], 0)

    def test_loss_latency_and_status(self):
        df = pd.concat([
            viavi_frame("LU4821", self._times(self.prev[0])),
            viavi_frame("LU4821", self._times(self.cur[0]), be_flr_dl=2.5, sig_fd_ms=8.0,
                        status=lambda t: "Violating" if t.minute == 30 else "Clean",
                        worst_kpi="be_flr_dl", tier=2),
        ])
        out = self._analyze(df)
        self.assertEqual(out["affected_sites_list"], ["LU4821"])
        site = out["affected_sites_details"]["LU4821"]
        kpis = site["kpis"]
        self.assertEqual(set(kpis), {"be_flr_dl", "sig_fd_ms", "status"})   # be_fd_ms unchanged
        self.assertAlmostEqual(kpis["be_flr_dl"]["current_value"], 2.5)
        self.assertEqual(kpis["be_flr_dl"]["display_name"], "BE Pktloss DL")
        self.assertEqual(kpis["sig_fd_ms"]["deviation_pct"], 100.0)
        self.assertEqual(kpis["status"]["status"], "Violating")
        self.assertEqual(kpis["status"]["worst_kpi"], "be_flr_dl")
        self.assertEqual(kpis["status"]["tier"], 2)
        self.assertEqual(site["dimensions"]["mtx"], "MTX1")
        self.assertEqual(site["dimensions"]["region"], "Delta")

    def test_null_readings_are_not_zero(self):
        # Down site: every KPI NULL, status Down -> only the status rule fires.
        df = pd.concat([
            viavi_frame("LU4821", self._times(self.prev[0])),
            viavi_frame("LU4821", self._times(self.cur[0]), status="Down", worst_kpi="Down", tier=None,
                        n_valid=0, **{k: None for k in ("be_fd_ms", "be_fdv_ms", "be_flr_dl", "be_flr_ul",
                                                         "sig_fd_ms", "sig_fdv_ms", "sig_flr_dl", "sig_flr_ul")}),
        ])
        kpis = self._analyze(df)["affected_sites_details"]["LU4821"]["kpis"]
        self.assertEqual(list(kpis), ["status"])
        self.assertEqual(kpis["status"]["status"], "Down")

    def test_viavi_analyzer_contract(self):
        from ..orchestration.analyzers import ViaviAnalyzer
        df = pd.concat([viavi_frame("LU4821", self._times(self.prev[0])),
                        viavi_frame("LU4821", self._times(self.cur[0]), be_flr_ul=3.0)])
        ctx = {"_viavi_sites": ["LU4821"], "ts": "ts", "query_time_range": {
            "current_start": self.cur[0], "current_end": self.cur[1],
            "prev_start_1day": self.prev[0], "prev_end_1day": self.prev[1],
            "query_start_1day": self.prev[0], "query_end_1day": self.cur[1]}}
        with mock.patch("callflow.core.orchestration.analyzers.viavi_analyzer.resolve_customer_counts",
                        return_value=mock.Mock(customers_per_cell={}, source="none")):
            res = ViaviAnalyzer().analyze(df, None, ctx)
        self.assertEqual(res["affected"]["sites_list"], ["LU4821"])
        row = res["abnormal_kpis"][0]
        self.assertEqual(row["system"], "Viavi")
        self.assertEqual(row["mtx"], "MTX1")
        self.assertEqual(row["degraded_kpis"][0]["name"], "BE UL")   # sheet Representation Name
        self.assertTrue(row["degraded_kpis"][0]["kpi_data"])


# ------------------------------------------------------------ 3. voice
class VoiceQueryTests(SimpleTestCase):

    def test_render(self):
        for name in VOICE_KPI_ENIQ_QUERIES:
            one = render_query(name, "2026-11-29T08:00", T0)
            self.assertIn("D1.\"DATETIME_ID\" >= '2026-11-29 08:00:00' "
                          "AND D1.\"DATETIME_ID\" < '2026-11-29 10:00:00'", one)
            win = render_query(name, windows=[("2026-11-29 08:00:00", T0), (T0 - dt.timedelta(days=1), "2026-11-28 12:00")])
            self.assertIn("((D1.\"DATETIME_ID\" >= '2026-11-29 08:00:00' AND D1.\"DATETIME_ID\" < '2026-11-29 10:00:00') OR "
                          "(D1.\"DATETIME_ID\" >= '2026-11-28 10:00:00' AND D1.\"DATETIME_ID\" < '2026-11-28 12:00:00'))", win)
            for sql in (one, win):
                self.assertNotIn("{", sql)
                self.assertNotIn("getdate", sql)
        with self.assertRaisesRegex(ValueError, "Invalid date"):
            render_query("MGW_CPU_IL", windows=[("not a time", T0)])
        with self.assertRaisesRegex(ValueError, "Invalid date"):
            render_query("MGW_CPU_IL", "2026-11-29 08:00'; DROP TABLE x --", T0)
        with self.assertRaisesRegex(ValueError, "must be after"):
            render_query("MGW_CPU_IL", T0, T0)
        with self.assertRaisesRegex(ValueError, "required"):
            render_query("MGW_CPU_IL", T0)


def _node_table(query, node_values, times):
    """Node-level output table (as build_query_outputs returns) for one query."""
    layout = QUERY_OUTPUTS[query]
    rows = []
    for t in times:
        for node, values in node_values.items():
            row = {}
            for header, src in layout:
                if src == "node":
                    row[header] = node
                elif src.startswith("kpi:"):
                    row[header] = values.get(header)
                else:
                    row[header] = pd.Timestamp(t).strftime("%Y-%m-%d %H:%M:%S")
            rows.append(row)
    return pd.DataFrame(rows)


class VoiceThresholdTests(SimpleTestCase):

    def setUp(self):
        ts.clear_cache()
        self.cur_t = pd.date_range(T0, periods=4, freq="15min")
        self.base_t = self.cur_t - pd.Timedelta(days=1)

    def test_evaluation_per_node(self):
        cur = {
            "MGW_PKTLOSS_IL": _node_table("MGW_PKTLOSS_IL", {"MGW1": {"MGW_PKTLOSS": 2.0},
                                                             "MGW2": {"MGW_PKTLOSS": 0.2}}, self.cur_t),
            "MGW_LU_UPD_IL": _node_table("MGW_LU_UPD_IL", {"MSC1": {"MSC_Total_LU SR": 0.5}}, self.cur_t),
            "CSSR_CDR_THROTTLING_IL": _node_table("CSSR_CDR_THROTTLING_IL",
                                                  {"SBG1": {"SBG CFR": 1.0, "SBG CDR": 0.5,
                                                            "sbgSipIngressInitRegThrottlingRej": 600}}, self.cur_t),
        }
        base = {
            "MGW_PKTLOSS_IL": _node_table("MGW_PKTLOSS_IL", {"MGW1": {"MGW_PKTLOSS": 1.5},
                                                             "MGW2": {"MGW_PKTLOSS": 0.2}}, self.base_t),
            "MGW_LU_UPD_IL": _node_table("MGW_LU_UPD_IL", {"MSC1": {"MSC_Total_LU SR": 0.55}}, self.base_t),
            "CSSR_CDR_THROTTLING_IL": _node_table("CSSR_CDR_THROTTLING_IL",
                                                  {"SBG1": {"SBG CFR": 1.0, "SBG CDR": 0.5,
                                                            "sbgSipIngressInitRegThrottlingRej": 500}}, self.base_t),
        }
        out = evaluate_voice_thresholds(cur, base)
        ab = {(r["kpi"], r["node"]) for r in out["abnormal"]}
        # MGW_PKTLOSS: "KPI > 1 OR Deviation > 100%" -> MGW1 (2.0 > 1) only
        self.assertIn(("MGW_PKTLOSS", "MGW1"), ab)
        self.assertNotIn(("MGW_PKTLOSS", "MGW2"), ab)
        # LU SR: "KPI < 0.6 OR Deviation > -20%" -> 0.5 < 0.6
        self.assertIn(("MSC_Total_LU SR", "MSC1"), ab)
        # Throttling: "KPI > 500 AND Deviation > 100%" -> 600 but only +20% -> clean
        self.assertNotIn(("sbgSipIngressInitRegThrottlingRej", "SBG1"), ab)
        # CFR / CDR stable -> clean
        self.assertNotIn(("SBG CFR", "SBG1"), ab)
        self.assertEqual(out["nodes_affected"], 2)
        status = {r["kpi"]: r["status"] for r in out["rules"]}
        self.assertEqual(status["MGW_PKTLOSS"], "EVALUATED")
        self.assertEqual(status["SBGSGCREGRESCURRENTTOTALREG"], "NO_DATA")
        row = next(r for r in out["results"] if r["kpi"] == "MGW_PKTLOSS" and r["node"] == "MGW1")
        self.assertEqual((row["current_value"], row["previous_value"], row["category"]), (2.0, 1.5, "Voice"))
        self.assertEqual(row["display_name"], "MGW Packetloss %")

    def test_resolve_column(self):
        self.assertEqual(resolve_threshold_column("BGF_Packerloss_IL", "BGF Packetloss %"), "Packetloss %")
        self.assertEqual(resolve_threshold_column("MGW_CPU_IL", "MGW_CPU"), "PMPROCESSORLOAD")
        self.assertIsNone(resolve_threshold_column("MGW_CPU_IL", "something else"))


def _raw_mgw(times, faults, inits=1000):
    rows = [[pd.Timestamp(t).strftime("%Y-%m-%d %H:%M:%S.0"), "MGW1", "a", inits, f] for t, f in zip(times, faults)]
    return pd.DataFrame(rows, columns=["DATETIMEID", "MGW", "VMGW", "PMNROFORIGNBINIT", "PMNROFORIGNBINITFAULTS"])


class VoiceAnalyzerTests(SimpleTestCase):

    def setUp(self):
        ts.clear_cache()
        self.tmp = tempfile.mkdtemp()

    def test_not_applicable(self):
        from ..orchestration.analyzers import VoiceAnalyzer
        res = VoiceAnalyzer().analyze({"applicable": False}, None, {"complain_type": "Data"})
        self.assertEqual(res["state"], "NOT_APPLICABLE")
        self.assertFalse(res["analysis_run"])

    def test_two_windows_split_and_thresholds(self):
        from ..orchestration.analyzers import VoiceAnalyzer
        cur_t = list(pd.date_range(T0, periods=4, freq="15min"))
        base_t = [t - pd.Timedelta(days=1) for t in cur_t]
        pkt = pd.DataFrame(
            [[t.strftime("%Y-%m-%d %H:%M:%S.0"), "MGW1", "x", lost, 1000 - lost, 0]
             for t, lost in [(t, 5) for t in base_t] + [(t, 40) for t in cur_t]],
            columns=["DATETIMEID", "MGW", "MOID", "PMRTPLOSTPKTS", "PMRTPRECEIVEDPKTSLO", "PMRTPRECEIVEDPKTSHI"])
        raw = {"applicable": True, "frames": {"MGW_PKTLOSS_IL": pkt}, "errors": {}, "queries": [],
               "windows": {"current": (cur_t[0], cur_t[-1]), "baseline": (base_t[0], base_t[-1])},
               "out_dir": self.tmp}
        res = VoiceAnalyzer().analyze(raw, None, {})
        self.assertEqual(res["state"], "SUCCESS_WITH_ABNORMAL_KPIS", res["message"])
        self.assertEqual(res["affected"]["nodes_list"], ["MGW1"])
        row = res["abnormal_kpis"][0]
        self.assertEqual((row["system"], row["node"]), ("Voice", "MGW1"))
        kpi = row["degraded_kpis"][0]
        self.assertEqual(kpi["kpi"], "MGW_PKTLOSS")
        self.assertAlmostEqual(kpi["current_value"], 4.0)      # 100 * 40 / 1000
        self.assertAlmostEqual(kpi["previous_value"], 0.5)
        self.assertEqual(len(kpi["kpi_data"]), 8)               # both windows
        out = {t["query"]: t for t in res["details"]["outputs"]}
        self.assertEqual(len(out["MGW_PKTLOSS_IL"]["results"]), 4)   # current window only
        self.assertTrue(os.path.exists(os.path.join(self.tmp, "VOICE_THRESHOLDS.csv")))
        self.assertTrue(os.path.exists(os.path.join(self.tmp, "MGW_PKTLOSS_IL_KPI.csv")))


class VoicePipelineTests(SimpleTestCase):
    """The voice tasks in the Core DAG, with fake data sources."""

    def _sources(self, voice_raw):
        from ..orchestration.pipeline import DataSources, default_sources
        ok = lambda *a: {"status": "success"}
        src = DataSources(
            get_cells=lambda ctx: ["L18_LU4821_01"], fetch_smartcare=lambda ctx: {},
            derive_sites=lambda cells, ctx: ["LU4821"], retrieve_npp=lambda c, ctx: pd.DataFrame(),
            retrieve_viavi=lambda s, ctx: pd.DataFrame(), retrieve_remedy=lambda s, ctx: {},
            retrieve_splunk=lambda ctx: {}, analyze_npp=ok, analyze_viavi=ok,
            analyze_remedy=ok, analyze_splunk=ok,
            retrieve_voice=voice_raw, analyze_voice=default_sources().analyze_voice,
        )
        return src

    def _run(self, voice_raw, complain="Voice"):
        from ..orchestration import pipeline as pl
        import logging
        task_status = {}
        ctx = {"complain_type": complain, "query_time_range": {}}
        res = pl.run_callflow_analysis(ctx, sources=self._sources(voice_raw),
                                       progress_cb=lambda d, t, name, st: task_status.__setitem__(name, st),
                                       logger_override=logging.getLogger("test"))
        return res, task_status

    def test_plan_without_voice_sources_is_unchanged(self):
        from ..orchestration import pipeline as pl
        src = self._sources(None)
        src.retrieve_voice = src.analyze_voice = None
        names = [t.name for t in pl.build_callflow_plan(src)]
        self.assertNotIn("voice_retrieval", names)
        self.assertEqual(len(names), 11)

    def test_voice_runs_and_does_not_change_overall(self):
        from ..orchestration import pipeline as pl
        res, task_status = self._run(lambda ctx: {"applicable": False})
        self.assertEqual(res["voice"]["status"], "success")
        self.assertEqual(res["voice"]["data"]["state"], "NOT_APPLICABLE")
        systems = pl.rollup_all(task_status)
        self.assertEqual(systems["voice"], "COMPLETED")

        def boom(ctx):
            raise RuntimeError("ENIQ down")
        res, task_status = self._run(boom)
        systems = pl.rollup_all(task_status)
        self.assertEqual(systems["voice"], "FAILED")
        without_voice = {k: v for k, v in systems.items() if k != "voice"}
        self.assertEqual(pl.classify_overall(systems), pl.classify_overall(without_voice))

    def test_retrieval_is_skipped_for_data_complaints(self):
        from ..orchestration.pipeline import retrieve_voice_eniq, is_voice_complaint
        self.assertEqual(retrieve_voice_eniq({"complain_type": "Data"}), {"applicable": False})
        self.assertTrue(is_voice_complaint(" VOICE "))

    def test_retrieval_queries_both_windows_once(self):
        from ..orchestration.pipeline import retrieve_voice_eniq
        seen = {}

        def fake_run(sql_by_name, workers, out_dir):
            seen.update(sql_by_name)
            return ([{"query": n, "status": "SUCCESS", "_df": None} for n in sql_by_name],
                    {n: pd.DataFrame() for n in sql_by_name}, {}, {})
        qtr = {"current_start": T0, "current_end": T0 + dt.timedelta(hours=3),
               "prev_start_1day": T0 - dt.timedelta(days=1), "prev_end_1day": T0 + dt.timedelta(hours=3) - dt.timedelta(days=1)}
        tmp = tempfile.mkdtemp()
        with mock.patch("callflow.core.views.Voice_KPI_Eniq.run_eniq_queries", side_effect=fake_run):
            raw = retrieve_voice_eniq({"complain_type": "Voice", "query_time_range": qtr,
                                       "base_output_dir": tmp, "request_id": "r1"})
        self.assertTrue(raw["applicable"])
        self.assertEqual(len(seen), 19)    # every query that feeds a Voice KPI
        sql = seen["MGW_CPU_IL"]
        self.assertIn(">= '2026-11-29 10:00:00' AND D1.\"DATETIME_ID\" < '2026-11-29 13:00:00') OR", sql)
        self.assertIn(">= '2026-11-28 10:00:00' AND D1.\"DATETIME_ID\" < '2026-11-28 13:00:00')", sql)
        self.assertTrue(raw["out_dir"].endswith(os.path.join("VOICE", "r1")))


class VoiceEndpointTests(SimpleTestCase):

    def setUp(self):
        ts.clear_cache()
        self.tmp = tempfile.mkdtemp()

    def test_endpoint_returns_voice_thresholds(self):
        from ..views import Voice_KPI_Eniq as v
        now = pd.Timestamp("2026-11-29 10:00")
        cur = _raw_mgw([now], [300])      # 30 % rejections
        base = _raw_mgw([now - pd.Timedelta(days=1)], [100])
        sqls = []

        class Cursor:
            def execute(self, sql):
                sqls.append(sql)
                df = base if "'2026-11-28 10:00:00'" in sql else cur
                if "DC_E_MGW_VMGW_RAW" not in sql:
                    df = df.iloc[0:0]
                self.description = [(c,) for c in df.columns]
                self._rows = [tuple(r) for r in df.itertuples(index=False)]

            def fetchall(self):
                return self._rows

            def close(self):
                pass

        class Conn:
            def cursor(self):
                return Cursor()

            def close(self):
                pass

        request = APIRequestFactory().get("/callflow/api/voice-kpi-eniq", {
            "kpis": "MGW_NB_ReJ", "start_date": "2026-11-29 10:00", "end_date": "2026-11-29T11:00"})
        with override_settings(OUTPUT_DIR=self.tmp), mock.patch.object(v, "EniqConnection", side_effect=Conn):
            resp = v.SybaseQueryView.as_view()(request)
        self.assertEqual(resp.status_code, 200, resp.data)
        self.assertEqual(len(sqls), 2)                                # current + baseline
        self.assertIn(">= '2026-11-29 10:00:00' AND D1.\"DATETIME_ID\" < '2026-11-29 11:00:00'", sqls[0])
        self.assertIn(">= '2026-11-28 10:00:00' AND D1.\"DATETIME_ID\" < '2026-11-28 11:00:00'", sqls[1])
        self.assertEqual((resp.data["start_date"], resp.data["end_date"], resp.data["hours"]),
                         ("2026-11-29 10:00:00", "2026-11-29 11:00:00", 1.0))
        self.assertEqual(resp.data["voice"]["baseline_window"],
                         {"start_date": "2026-11-28 10:00:00", "end_date": "2026-11-28 11:00:00"})
        self.assertEqual([q["query"] for q in resp.data["queries"]], ["MGW_NBREJ_IL"])
        voice = resp.data["voice"]
        self.assertEqual(voice["category"], "Voice")
        row = next(r for r in voice["results"] if r["kpi"] == "MGW Rejections")
        self.assertEqual((row["node"], row["current_value"], row["previous_value"]), ("MGW1", 0.3, 0.1))
        self.assertEqual(row["threshold"], "KPI > 100 AND Deviation > 100%")
        self.assertTrue(os.path.exists(voice["csv"]))

        request = APIRequestFactory().get("/callflow/api/voice-kpi-eniq",
                                          {"kpis": "MGW_NB_ReJ", "thresholds": "false", "hours": "2"})
        with override_settings(OUTPUT_DIR=self.tmp), mock.patch.object(v, "EniqConnection", side_effect=Conn):
            resp = v.SybaseQueryView.as_view()(request)
        self.assertIsNone(resp.data["voice"])
        self.assertEqual(resp.data["hours"], 2.0)          # `hours` still works: last 2h up to now

    def test_range_validation(self):
        from ..views import Voice_KPI_Eniq as v
        bad = [
            ({"start_date": "2026-11-29 10:00"}, "together"),
            ({"start_date": "2026-11-29 10:00", "end_date": "2026-11-29 09:00"}, "after"),
            ({"start_date": "2026-11-01 00:00", "end_date": "2026-11-29 00:00"}, "at most 168"),
            ({"start_date": "29/11/2026", "end_date": "2026-11-29 09:00"}, "Invalid date"),
        ]
        for params, msg in bad:
            with self.subTest(params=params), \
                    mock.patch.object(v, "EniqConnection", side_effect=AssertionError("must not connect")):
                resp = v.SybaseQueryView.as_view()(APIRequestFactory().get("/x", params))
                self.assertEqual(resp.status_code, 400)
                self.assertIn(msg, resp.data["error"])


# ------------------------------------------------------------ 4. RCA tool
def _have_browser():
    try:
        import playwright  # noqa: F401
    except Exception:
        return False
    from ..rca_runner.browser_runner import VENDOR_DIR, VENDOR_FILES
    return all((VENDOR_DIR / f).is_file() for _, f in VENDOR_FILES)


@skipUnless(_have_browser(), "Playwright / RCA vendor files not available")
class RcaToolViaviTests(SimpleTestCase):
    """The RCA HTML tool reads the TX sheet and evaluates the new Viavi KPIs."""

    def test_tool_flags_viavi_kpis_from_tx_sheet(self):
        from ..orchestration import rca_files as rf
        from ..rca_runner.browser_runner import run_rca_tool
        base = Path(tempfile.mkdtemp())
        rid = uuid.uuid4().hex
        rf.init_request(base, rid, ["viavi"])
        start, end = T0, T0 + dt.timedelta(hours=2)
        times = lambda s: pd.date_range(s, s + dt.timedelta(hours=2), freq="15min")
        df = pd.concat([
            viavi_frame("LU4821", times(start - dt.timedelta(days=1))),
            viavi_frame("LU4821", times(start), be_flr_dl=3.0),
        ])
        rf.write_system_file(base, rid, "viavi", "viavi_kpi.csv", df.to_csv(index=False))
        rf.provision_threshold(base, rid, str(SHEET))
        out = run_rca_tool(
            request_id=rid, tool_path=settings.RCA_TOOL_PATH,
            files_listing=rf.list_ready_files(base, rid),
            resolve_file=lambda name: rf.resolve_file(base, rid, name),
            start_date=start.strftime("%Y-%m-%dT%H:%M"), end_date=end.strftime("%Y-%m-%dT%H:%M"),
            timezone_id="Africa/Cairo", out_dir=base / "out", timeout_seconds=180,
            launch_args=["--no-sandbox", "--disable-dev-shm-usage"],
        )
        tx = (out.get("results") or {}).get("txAnomalies") or []
        self.assertEqual({a["kpiName"] for a in tx}, {"be_flr_dl"}, tx)
        logs = (base / "out").rglob("*")
        text = "\n".join(p.read_text(errors="ignore") for p in logs if p.is_file() and p.suffix in (".txt", ".log", ".json"))
        self.assertRegex(text, r'Sheet \\?"TX\\?": 9 rows')
        self.assertIn("TX: 8 rules parsed", text)
        shutil.rmtree(base, ignore_errors=True)
