"""
Smartcare access for MI: one JDBC session per job, per-day table execution,
error classification and bounded retries.

Error classes (from the messages Smartcare actually returns):
  unavailable  "Table or view not found: ps.DETAIL_CDR_SGS_20463"   -> never retried
  query_error  other AnalysisException / ParseException / permission -> never retried
  timeout      java.net.SocketTimeoutException, "timed out"          -> retried, reconnect
  connection   reset / refused / broken pipe / closed / transport     -> retried, reconnect
  error        anything else (e.g. Spark TreeNodeException)           -> retried, same connection

Retries: only the failed query is retried (each query retries itself in its
own thread; queries that succeeded are never run again), up to
MI_SMARTCARE_MAX_ATTEMPTS executions, after MI_SMARTCARE_RETRY_BACKOFF_S x 2^n
(max MI_SMARTCARE_RETRY_BACKOFF_MAX_S, +/- MI_SMARTCARE_RETRY_JITTER), and only
while the request still has room under MI_MAX_QUERIES_PER_REQUEST.
"""
import datetime
import queue
import random
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import List, Optional

import pandas as pd
import jaydebeapi
import jpype
from . import config, query_plan

_jvm_lock = threading.Lock()
EPOCH = datetime.datetime(1970, 1, 1)

_PATTERNS = (
    ("unavailable", re.compile(r"Table or view not found|TABLE_OR_VIEW_NOT_FOUND|NoSuchTableException|"
                               r"Path does not exist", re.I)),
    ("query_error", re.compile(r"AnalysisException|ParseException|SemanticException|cannot resolve|"
                               r"AccessControlException|Permission denied", re.I)),
    ("timeout", re.compile(r"SocketTimeoutException|timed out|\btimeout\b", re.I)),
    ("connection", re.compile(r"Connection reset|Connection refused|Broken pipe|connection (is )?closed|"
                              r"No route to host|TTransportException|EOFException|Communication link", re.I)),
)
NON_RETRYABLE = {"unavailable", "query_error", "config", "query_budget"}
FRESH_CONNECTION = {"timeout", "connection"}     # retry these on a new connection (a new session)


class SmartcareConfigError(RuntimeError):
    pass


def classify_error(exc) -> str:
    if isinstance(exc, SmartcareConfigError):
        return "config"
    text = f"{type(exc).__name__}: {exc}"
    for kind, pattern in _PATTERNS:
        if pattern.search(text):
            return kind
    return "error"


def short_error(exc, limit=600):
    text = " ".join(str(exc).split())
    m = re.search(r"(Table or view not found: [\w.]+|SocketTimeoutException[^;\[]*|AnalysisException: [^;\[]{0,200})", text)
    head = m.group(1) if m else text
    return head[:limit]


# ---------------------------------------------------------- Java values
_NATIVE = (str, int, float, bool, type(None))
_JAVA_INT = ("java.lang.Long", "java.lang.Integer", "java.lang.Short", "java.lang.Byte",
             "java.math.BigInteger")
_JAVA_FLOAT = ("java.lang.Double", "java.lang.Float", "java.math.BigDecimal")


def _java_class_name(value):
    """'java.lang.String' for a JPype-boxed object, else None."""
    cls = type(value)
    name = getattr(cls, "__name__", "")
    if name.startswith("java.") or str(cls).startswith("<java"):
        return name or str(cls)
    return None


def to_python(value):
    """
    One Smartcare value as a plain Python value. jaydebeapi hands VARCHAR
    columns back as java.lang.String objects (JPype) when they are not
    converted: those break pandas .str methods, never compare equal in
    isin()/dict lookups with Python str (production: HUB_Counts
    {"subs_per_hub": []} because no CELL_NAME "matched"), and cannot be
    pickled into the Redis job record.
    """
    if isinstance(value, _NATIVE):
        return value
    java = _java_class_name(value)
    if java is None:
        return value                      # datetime, Decimal, ... already Python
    try:
        if java in _JAVA_INT:
            return int(str(value))
        if java in _JAVA_FLOAT:
            return float(str(value))
        if java == "java.lang.Boolean":
            return str(value).lower() == "true"
        return str(value)                 # String, Timestamp, Date, anything else
    except Exception:
        return str(value)


def to_python_deep(obj):
    """to_python over dict keys/values and lists (job results before pickling)."""
    if isinstance(obj, dict):
        return {to_python_deep(k): to_python_deep(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return type(obj)(to_python_deep(v) for v in obj)
    return to_python(obj)


def _native_rows(rows):
    out = []
    for row in rows:
        if all(isinstance(v, _NATIVE) for v in row):
            out.append(tuple(row))
        else:
            out.append(tuple(to_python(v) for v in row))
    return out


def attach_thread_to_jvm():
    """
    Same fix as core/services/smartcare_query_runner.py: a thread that was not
    attached to the JVM gets raw Java objects back from jaydebeapi. MI queries
    run in pool threads (and the worker/thread executors), so each attaches
    itself once the JVM exists.
    """
    try:
        if jpype.isJVMStarted() and not jpype.isThreadAttachedToJVM():
            jpype.attachThreadToJVM()
    except Exception:
        pass


# ------------------------------------------------------------- connection
def connect():
    """Open a Smartcare cursor (cursor._connection is the JDBC connection)."""
    user, password = config.smartcare_user(), config.smartcare_password()
    if not user or not password:
        raise SmartcareConfigError("STCC_SMARTCARE_DB_USER / STCC_SMARTCARE_DB_PASSWORD are not configured")
  

    jar = config.smartcare_jdbc_jar()
    with _jvm_lock:
        if not jpype.isJVMStarted():
            # Same jars as core (Smartcare + ENIQ): one JVM per process.
            from callflow.core.constants.configs import jvm_classpath
            args = [f"-Djava.class.path={jvm_classpath(jar)}"]
            if config.jvm_max_heap():
                args.append(f"-Xmx{config.jvm_max_heap()}")
            jpype.startJVM(jpype.getDefaultJVMPath(), *args)
    props = {
        "user": str(user),
        "password": str(password),
        "socketTimeout": str(config.socket_timeout_ms()),
        "connectTimeout": str(config.connect_timeout_ms()),
        "timeout": "1800",
    }
    conn = jaydebeapi.connect(config.smartcare_jdbc_driver(), config.smartcare_jdbc_url(), props, jar)
    try:
        conn.jconn.setNetworkTimeout(None, config.socket_timeout_ms())
    except Exception:
        pass
    return conn.cursor()


def close_cursor(cursor):
    if cursor is None:
        return
    for closer in (lambda: cursor.close(), lambda: cursor._connection.close()):
        try:
            closer()
        except Exception:
            pass


class Session:
    """One Smartcare connection, used by one thread at a time (JDBC cursors are not thread-safe)."""

    def __init__(self, ctx, connect_fn=None):
        self.ctx = ctx
        self.connect_fn = connect_fn or connect
        self.cursor_obj = None
        self.connects = 0

    def cursor(self):
        if self.cursor_obj is None:
            t0 = time.perf_counter()
            try:
                self.cursor_obj = self.connect_fn()
            except Exception as e:
                self.ctx.warning("smartcare_connect_failed", seconds=round(time.perf_counter() - t0, 3),
                                 kind=classify_error(e), error=short_error(e))
                raise
            if self.cursor_obj is None:          # legacy connect returned None on failure
                raise ConnectionError("Smartcare connection returned None")
            self.connects += 1
            self.ctx.event("smartcare_connected", seconds=round(time.perf_counter() - t0, 3),
                           connection_no=self.connects)
        return self.cursor_obj

    def reset(self):
        close_cursor(self.cursor_obj)
        self.cursor_obj = None

    close = reset


class SessionPool:
    """
    Up to MI_QUERY_PARALLELISM Smartcare sessions for one job. A query borrows
    a session, runs on it, and returns it; sessions are opened lazily and all
    closed by close(). The session opened by the connection check is reused.
    """

    def __init__(self, ctx, connect_fn=None, first=None):
        self.ctx = ctx
        self.connect_fn = connect_fn
        self._idle = queue.LifoQueue()
        self._all = []
        self._lock = threading.Lock()
        if first is not None:
            self._all.append(first)
            self._idle.put(first)

    def borrow(self):
        try:
            return self._idle.get_nowait()
        except queue.Empty:
            session = Session(self.ctx, self.connect_fn)
            with self._lock:
                self._all.append(session)
            return session

    def give_back(self, session):
        self._idle.put(session)

    @property
    def connects(self):
        with self._lock:
            return sum(s.connects for s in self._all)

    def close(self):
        with self._lock:
            sessions = list(self._all)
        for s in sessions:
            s.close()


# ------------------------------------------------------------- execution
@dataclass
class QueryOutcome:
    name: str
    frame: pd.DataFrame
    status: str = "ok"                 # ok | partial | failed | unavailable | gave_up
    tables: List[dict] = field(default_factory=list)
    error_kind: Optional[str] = None
    error: Optional[str] = None
    memo_hit: bool = False
    # (columns, rows) of every statement that succeeded, as fetched; used to
    # rebuild the exact frame a smaller MSISDN list would have returned
    parts: List[tuple] = field(default_factory=list)

    @property
    def complete(self):
        return self.status == "ok"


def day_tables(start, end):
    """Smartcare day-table suffixes (days since 1970-01-01) touched by the window."""
    if config.fix_midnight_tables():
        tables, day = [], start.date()
        while day <= end.date():
            tables.append((datetime.datetime.combine(day, datetime.time()) - EPOCH).days)
            day += datetime.timedelta(days=1)
        return tables
    tables, current = [], pd.to_datetime(start)          # previous behaviour
    while current <= pd.to_datetime(end):
        tables.append((current - EPOCH).days)
        current += datetime.timedelta(days=1)
    return tables


class Executor:
    """
    Runs Smartcare queries for one job. run() executes one query (all its day
    tables, with retries) on a borrowed session; run_many() runs several in
    parallel, at most MI_QUERY_PARALLELISM at a time, and returns the outcomes
    in the order given, so concatenation order - and therefore every result -
    is the same as sequential execution.
    """

    def __init__(self, ctx, request, pool, budget=None):
        """
        budget: query_plan.RequestBudget shared by every Executor of the same MI
        submission; consulted right before each cursor.execute(), so a request
        can never send more DataCube queries than its cap (retries included).
        """
        self.ctx = ctx
        self.request = request
        self.pool = pool
        self.budget = budget
        self.msisdn_sql = "(" + ",".join(f"'{m}'" for m in request.msisdns) + ")"
        self.tables = day_tables(request.start, request.end)
        self._memo = {}
        self._failed = {}
        self._lock = threading.Lock()
        self._seconds_lock = threading.Lock()

    def succeeded(self, template):
        with self._lock:
            return id(template) in self._memo

    def _add_seconds(self, seconds):
        with self._seconds_lock:
            self.ctx.smartcare_seconds += seconds
            return self.ctx.smartcare_seconds

    def run_many(self, items, stage_name="query", parallelism=None):
        """items: [(name, template)] -> [QueryOutcome] in the same order."""
        items = list(items)
        workers = max(1, min(parallelism or config.query_parallelism(), len(items) or 1))

        def task(item):
            name, template = item
            with self.ctx.stage(stage_name, query=name) as rec:
                outcome = self.run(name, template)
                rec["status"], rec["rows"] = outcome.status, len(outcome.frame)
            return outcome

        if workers == 1:
            return [task(item) for item in items]
        self.ctx.event("parallel_start", stage=stage_name, queries=len(items), parallelism=workers)
        with ThreadPoolExecutor(max_workers=workers, thread_name_prefix=f"mi-{self.ctx.job_id[:6]}") as pool:
            return list(pool.map(task, items))

    def run(self, name, template) -> QueryOutcome:
        key = id(template)
        with self._lock:
            cached = self._memo.get(key)
            failures = self._failed.get(key, 0)
        if cached is not None:
            self.ctx.record_query(name=name, memo_hit=True, rows=len(cached.frame), ok=True)
            return QueryOutcome(name=name, frame=cached.frame, status="ok", tables=cached.tables, memo_hit=True)

        if failures >= 2:
            # the same query already failed twice in this job (safety net; with
            # no fallbacks each query normally runs once per job)
            self.ctx.record_query(name=name, ok=False, skipped=True, kind="gave_up",
                                  error="query already failed twice in this job; not executed again")
            return QueryOutcome(name=name, frame=pd.DataFrame(), status="gave_up",
                                error_kind="gave_up", error="already failed twice in this job")
        attempts_allowed = 1 if failures else config.max_attempts()
        data = pd.DataFrame()
        outcomes = []
        parts = []
        session = self.pool.borrow()
        try:
            for table, sql_text in query_plan.statements(template, self.tables, self.msisdn_sql,
                                                         self.request.start, self.request.end):
                result = self._run_table(session, name, table, sql_text, attempts_allowed)
                has_frame = result.pop("_frame", False)
                df = result.pop("_df", None)
                raw = result.pop("_raw", None)
                if result["status"] == "ok" and has_frame:
                    data = pd.concat([data, df], ignore_index=True)      # same concat as before
                    parts.append(raw)
                outcomes.append(result)
        finally:
            self.pool.give_back(session)

        statuses = {o["status"] for o in outcomes}
        if statuses == {"ok"}:
            status = "ok"
        elif "ok" in statuses:
            status = "partial"
        elif statuses == {"unavailable"}:
            status = "unavailable"
        else:
            status = "failed"
        failed = [o for o in outcomes if o["status"] != "ok"]
        outcome = QueryOutcome(name=name, frame=data, status=status, tables=outcomes,
                               error_kind=failed[-1]["kind"] if failed else None,
                               error=failed[-1]["error"] if failed else None, parts=parts)
        with self._lock:
            if outcome.complete:
                self._memo[key] = outcome
            else:
                self._failed[key] = self._failed.get(key, 0) + 1
        return outcome

    def _run_table(self, session, name, table, sql_text, attempts_allowed):
        last_kind = last_error = None
        for attempt in range(1, attempts_allowed + 1):
            t0 = time.perf_counter()
            exec_s = fetch_s = 0.0
            try:
                cursor = session.cursor()
                attach_thread_to_jvm()           # after connect: the JVM exists now
                if self.budget is not None:
                    try:
                        seq = self.budget.acquire((name, str(table)))
                    except query_plan.BudgetDenied as denied:
                        self.ctx.warning("datacube_query_denied", name=name, table=table, attempt=attempt,
                                         reason=denied.reason, detail=denied.detail)
                        last_kind, last_error = "query_budget", denied.detail
                        break
                    self.ctx.event("datacube_query", seq=f"{seq}/{self.budget.limit}", name=name, table=table,
                                   attempt=attempt, retry=attempt > 1)
                cursor.execute(sql_text)
                exec_s = time.perf_counter() - t0
                t1 = time.perf_counter()
                rows = _native_rows(cursor.fetchall())
                fetch_s = time.perf_counter() - t1
                df, columns = None, 0
                if cursor.description:
                    cols = [str(to_python(d[0])) for d in cursor.description]
                    df = pd.DataFrame(rows, columns=cols) if rows else pd.DataFrame(columns=cols)
                    columns = len(cols)
                self._add_seconds(exec_s + fetch_s)
                self.ctx.record_query(name=name, table=table, attempt=attempt, ok=True,
                                      rows=0 if df is None else len(df), columns=columns,
                                      execute_s=round(exec_s, 3), fetch_s=round(fetch_s, 3))
                if attempt > 1 and self.budget is not None:
                    self.budget.retry_result(True)
                return {"table": table, "status": "ok", "attempts": attempt,
                        "rows": 0 if df is None else len(df), "_frame": df is not None, "_df": df,
                        "_raw": (cols, rows) if df is not None else None}
            except Exception as e:
                spent = time.perf_counter() - t0
                total = self._add_seconds(spent)
                last_kind, last_error = classify_error(e), short_error(e)
                over_budget = total >= config.retry_budget_s()
                will_retry = (attempt < attempts_allowed and last_kind not in NON_RETRYABLE
                              and not over_budget)
                self.ctx.record_query(name=name, table=table, attempt=attempt, ok=False,
                                      kind=last_kind, seconds=round(spent, 3), error=last_error,
                                      will_retry=will_retry)
                self.ctx.debug("smartcare_query_error_detail", name=name, table=table,
                               attempt=attempt, error=str(e)[:4000])
                if attempt > 1 and self.budget is not None:
                    self.budget.retry_result(False)
                if not will_retry:
                    if over_budget and attempt < attempts_allowed and last_kind not in NON_RETRYABLE:
                        self.ctx.warning("retry_budget_exhausted", name=name, table=table,
                                         smartcare_s=round(total, 1))
                    break
                # Only a timeout / connection error can leave the connection
                # broken; any other failed query is retried on the same
                # connection, so the retry opens no new DataCube session.
                fresh = last_kind in FRESH_CONNECTION
                if fresh:
                    session.reset()
                delay = min(config.retry_backoff_max_s(), config.retry_backoff_s() * (2 ** (attempt - 1)))
                if delay > 0 and config.retry_jitter() > 0:
                    delay *= 1 + random.uniform(-config.retry_jitter(), config.retry_jitter())
                self.ctx.event("query_retry", name=name, table=table, next_attempt=attempt + 1,
                               after_kind=last_kind, delay_s=round(max(delay, 0.0), 1), fresh_connection=fresh)
                if delay > 0:
                    time.sleep(delay)
        status = "unavailable" if last_kind == "unavailable" else "failed"
        return {"table": table, "status": status, "attempts": attempt, "kind": last_kind, "error": last_error}
