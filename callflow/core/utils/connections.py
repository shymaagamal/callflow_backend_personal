# DB/API connections (Smartcare, Viavi, etc.)
import jaydebeapi
from django.conf import settings
from ..constants.configs import  jdbc_driver_jar,  jdbc_driver_class, jdbc_url
import requests
from rest_framework.response import Response
from rest_framework import status
import logging
import jpype
import threading
from ..constants import configs

# One JVM per process, shared by Smartcare and ENIQ: start it once, under a lock,
# with both driver jars on the classpath (configs.jvm_classpath).
_JVM_LOCK = threading.Lock()


def _start_jvm(*extra_args):
  with _JVM_LOCK:
    if not jpype.isJVMStarted():
      classpath = configs.jvm_classpath()
      logger.info("[JVM] starting with classpath: %s", classpath)
      jpype.startJVM(jpype.getDefaultJVMPath(), f"-Djava.class.path={classpath}", *extra_args)

logger = logging.getLogger(__name__)

#____________________________________  Smartcare INTEGRATION ______________________________________#
def smartcareConnection(logs_file):


  connection_properties = {
      "user": settings.SMARTCARE_DB_USER,
      "password": settings.SMARTCARE_DB_PASSWORD,
      "socketTimeout": "1800000",
      "connectTimeout": "60000",
      
  }

  conn = None
  try:
    logger.info("Trying to connect to smartcare database....")
    if not jpype.isJVMStarted():
      logger.info("[SMARTCARE] Starting JVM with driver JAR: %s", jdbc_driver_jar)
      _start_jvm()
    conn = jaydebeapi.connect(
      jdbc_driver_class,
      jdbc_url,
      connection_properties,
      jdbc_driver_jar,
      # connection_properties 
    )
    try:
        conn.jconn.setNetworkTimeout(None, 1800000)  
        logger.info("[SMARTCARE] setNetworkTimeout applied successfully")
    except Exception as timeout_err:
        logger.warning(f"[SMARTCARE] could not apply setNetworkTimeout: {timeout_err}")

    return conn
  except Exception as e:
        msg = f"Smartcare connection failed: {str(e)}"
        logger.error(msg, exc_info=True)
        with open(logs_file, 'a') as f:
            f.write(msg + '\n')
        raise RuntimeError(msg)




#____________________________________  VIAVI INTEGRATION (ClickHouse) ______________________________________#
class ViaviClickHouseConnection:
  """
  Thin client for the Viavi ClickHouse database over its HTTP interface
  (the port the JDBC driver uses, 8123 by default). No extra driver is needed.

  query_df(sql, params) sends the SQL with ClickHouse query parameters
  ({name:Type} placeholders, values passed as param_<name>), so site names and
  times are never pasted into the SQL text. Results come back as
  TabSeparatedWithNamesAndTypes and are typed here: Nullable(...) "\\N" -> NaN/None,
  DateTime('Africa/Cairo') -> naive Cairo-local timestamps (the time zone the
  rest of the code base works in).
  """

  def __init__(self, host, port, database, user, password, secure=False, timeout=120):
    scheme = "https" if secure else "http"
    self.url = f"{scheme}://{host}:{port}/"
    self.database = database
    self.timeout = timeout
    self._session = requests.Session()
    self._session.auth = (user or "default", password or "")

  def _post(self, sql, params=None):
    query_params = {"database": self.database}
    for k, v in (params or {}).items():
      query_params[f"param_{k}"] = _ch_param(v)
    resp = self._session.post(self.url, params=query_params, data=sql.encode("utf-8"),
                              timeout=self.timeout)
    if resp.status_code != 200:
      raise RuntimeError(f"ClickHouse HTTP {resp.status_code}: {resp.text.strip()[:500]}")
    return resp.text

  def ping(self):
    return self._post("SELECT 1").strip() == "1"

  def query_df(self, sql, params=None):
    import io
    import pandas as pd
    text = self._post(sql.rstrip().rstrip(";") + "\nFORMAT TabSeparatedWithNamesAndTypes", params)
    lines = text.split("\n", 2)
    if len(lines) < 2 or not lines[0]:
      return pd.DataFrame()
    names = lines[0].split("\t")
    types = lines[1].split("\t")
    body = lines[2] if len(lines) > 2 else ""
    df = pd.read_csv(io.StringIO(body), sep="\t", header=None, names=names, dtype=str,
                     na_values=["\\N"], keep_default_na=False, quoting=3)
    for col, ch_type in zip(names, types):
      df[col] = _ch_cast(df[col], ch_type)
    return df

  def close(self):
    try:
      self._session.close()
    except Exception:
      pass


def _ch_param(value):
  if isinstance(value, (list, tuple, set)):
    return "[" + ",".join("'" + str(v).replace("\\", "\\\\").replace("'", "\\'") + "'" for v in value) + "]"
  return str(value)


def _ch_cast(series, ch_type):
  import pandas as pd
  base = ch_type
  for wrapper in ("LowCardinality(", "Nullable("):
    while base.startswith(wrapper):
      base = base[len(wrapper):-1]
  if base.startswith("DateTime"):
    return pd.to_datetime(series, errors="coerce")
  if base.startswith(("Float", "Decimal")):
    return pd.to_numeric(series, errors="coerce")
  if base.startswith(("UInt", "Int")):
    return pd.to_numeric(series, errors="coerce")  # float: NULL -> NaN, JSON/CSV safe
  # String: TSV escapes, NULL stays None
  return pd.Series(
    [v.replace("\\t", "\t").replace("\\n", "\n").replace("\\\\", "\\") if isinstance(v, str) else None
     for v in series], index=series.index, dtype=object)


def viaviConnection(logs_file):
  """Open (and check) a connection to the Viavi ClickHouse database."""
  try:
    if not settings.VIAVI_CH_HOST:
      raise ValueError("VIAVI_CH_HOST (viavi_ch_host) is not set")
    conn = ViaviClickHouseConnection(
      settings.VIAVI_CH_HOST, settings.VIAVI_CH_PORT, settings.VIAVI_CH_DATABASE,
      settings.VIAVI_CH_USER, settings.VIAVI_CH_PASSWORD,
      secure=settings.VIAVI_CH_SECURE, timeout=settings.VIAVI_CH_TIMEOUT,
    )
    if not conn.ping():
      raise RuntimeError("SELECT 1 did not return 1")
    logger.info("Viavi (ClickHouse) connection successful")
    return conn
  except Exception as e:
    error_msg = f"Viavi connection failed: {str(e)}"
    logger.error(error_msg, exc_info=True)
    if logs_file:
      with open(logs_file, 'a') as logs_f:
          logs_f.write(error_msg + '\n')
    raise RuntimeError(error_msg)


def EniqConnection():


  JDBC_URL_Eniq = ( f"jdbc:sybase:Tds:{settings.SYBASE_ENIQ_HOST}:{settings.SYBASE_ENIQ_PORT}" f"?ServiceName={settings.SYBASE_ENIQ_DATABASE}" ) 
  jdbc_driver_jar_eniq = configs.SYBASE_ENIQ_JAR_PATH
  connection_properties = {
      "user": settings.SYBASE_ENIQ_USER,
      "password": settings.SYBASE_ENIQ_PASSWORD,
      "ssl": "false",
      "useSSL": "false",
      "encrypt": "false",
      "secure": "false",
  }

  conn = None
  try:
    logger.info("Trying to connect to eniq database....")
    if not jpype.isJVMStarted():
      logger.info("[eniq] Starting JVM with driver JAR: %s", jdbc_driver_jar_eniq)
      _start_jvm("-Dsun.net.client.defaultConnectTimeout=600000",
                 "-Dsun.net.client.defaultReadTimeout=600000")
    conn = jaydebeapi.connect(
      "com.sybase.jdbc4.jdbc.SybDriver",
      JDBC_URL_Eniq,
      connection_properties,
      jdbc_driver_jar_eniq,
  
      # connection_properties 
  )
    return conn
  except Exception as e:
        msg = f"Eniq connection failed: {str(e)}"
        logger.error(msg, exc_info=True)
        raise RuntimeError(msg) from e

