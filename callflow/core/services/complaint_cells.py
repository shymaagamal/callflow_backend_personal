# callflow/core/services/complaint_cells.py
"""
Cells from the complaint file (Excel / CSV) uploaded on the input page.

The file is a customer record export (e.g. Smartcare "Service Record Query":
columns MSISDN, Cell ID, Cell Name, ...) or a plain list with a cell name column.

    rows_from_file()  -> [{"cell_name", "msisdn"}] unique, + how many could not be used
    clean_rows()      -> the same rows, validated again when the analysis is submitted
    add_to_request()  -> joins them to the Trino cells of one analysis request, so NPP
                         (cells) and Viavi / Remedy (sites of the cells) use both
"""

import csv
import io
import logging
import os
import re

import pandas as pd

from ..orchestration.customer_counts import CTX_KEY
from ..utils.mapping_cell_name import cell_id_to_site_name
from .trino_service import _msisdn_column, customer_counts_from_df

logger = logging.getLogger(__name__)

EXTENSIONS = (".xlsx", ".xls", ".csv")
HEADER_SCAN_ROWS = 20       # exports may start with title rows above the header
_NAME_HEADERS = ("cellname", "cell", "cells", "ecellname", "ltecellname", "nrcellname")
_ID_HEADERS = ("cellid", "cgi", "ecgi", "cgisaiecgi", "saicgiecgi")
_MSISDN_HEADERS = ("msisdn", "msisdns")


def _norm(value):
    return re.sub(r"[^a-z0-9]", "", str(value or "").lower())


def _text(value):
    text = "" if value is None or (isinstance(value, float) and pd.isna(value)) else str(value).strip()
    return "" if text.lower() in ("", "-", "--", "nan", "none", "null", "n/a") else text


def _is_cell_name(text):
    # "L21_LJ2999_02", "CJ20573": letters and digits. A bare number is a CI, not a name.
    return bool(re.fullmatch(r"[A-Za-z0-9_\-./ ]{3,64}", text)
                and re.search(r"[A-Za-z]", text) and re.search(r"\d", text))


def _msisdn(value):
    """Portal format (10 digits, no 0 / 20 prefix), same as the complaint list and Trino."""
    digits = re.sub(r"\D", "", re.sub(r"\.0$", "", _text(value)))
    return digits[-10:] if len(digits) >= 10 else ""


def _read_tables(filename, content):
    if filename.lower().endswith(".csv"):
        for enc in ("utf-8-sig", "cp1256"):
            try:
                text = content.decode(enc)
                break
            except UnicodeDecodeError:
                continue
        else:
            raise ValueError(f"{filename}: unknown text encoding")
        head = text[:20000]
        delim = max(",;\t|", key=head.count)
        return [list(csv.reader(io.StringIO(text), delimiter=delim))]
    try:
        sheets = pd.read_excel(io.BytesIO(content), sheet_name=None, header=None, dtype=str)
    except Exception as e:
        raise ValueError(f"{filename}: could not be read as Excel ({e}). Save it as .xlsx or .csv.")
    return [df.values.tolist() for df in sheets.values()]


def _find(header, names):
    return next((header.index(n) for n in names if n in header), None)


def rows_from_file(filename, content):
    """-> (rows, skipped). skipped: records that had cell data but no usable cell name.
    Raises ValueError when the file has no cell name column or no usable cell."""
    if not filename.lower().endswith(EXTENSIONS):
        raise ValueError(f"{filename}: only Excel (.xlsx, .xls) or CSV files are accepted")
    rows, skipped, found = {}, 0, False
    for table in _read_tables(filename, content):
        for h, raw in enumerate(table[:HEADER_SCAN_ROWS]):
            header = [_norm(v) for v in raw]
            name_col = _find(header, _NAME_HEADERS)
            if name_col is not None:
                break
        else:
            continue
        found = True
        id_col, ms_col = _find(header, _ID_HEADERS), _find(header, _MSISDN_HEADERS)

        def at(rec, i):
            return _text(rec[i]) if i is not None and i < len(rec) else ""
        for rec in table[h + 1:]:
            name, cell_id = at(rec, name_col), at(rec, id_col)
            if not name and not cell_id:
                continue
            if not _is_cell_name(name):
                # e.g. Cell Name "46206" / "--": Smartcare had no name for this cell.
                # Resolve its Cell ID with the same mapping the Trino cells use.
                mapped = cell_id_to_site_name(cell_id) if cell_id else None
                name = _text(mapped) if isinstance(mapped, str) else ""
                if not name:
                    skipped += 1
                    continue
            ms = _msisdn(at(rec, ms_col))
            rows[(name, ms)] = {"cell_name": name, "msisdn": ms}
    if not found:
        raise ValueError(f"{filename}: no 'Cell Name' column found")
    if not rows:
        raise ValueError(f"{filename}: the 'Cell Name' column has no usable cell name")
    return list(rows.values()), skipped


def clean_rows(value):
    """complaint_cells of the analysis request body -> validated unique rows."""
    if not value:
        return []
    if not isinstance(value, list):
        raise ValueError("complaint_cells must be a list")
    rows = {}
    for item in value:
        item = item if isinstance(item, dict) else {"cell_name": item}
        name = _text(item.get("cell_name"))
        if not _is_cell_name(name):
            raise ValueError(f"complaint_cells: invalid cell name {name!r}")
        ms = _msisdn(item.get("msisdn"))
        rows[(name, ms)] = {"cell_name": name, "msisdn": ms}
    return list(rows.values())


def cell_names(rows):
    return list(dict.fromkeys(r["cell_name"] for r in rows))


def rca_filter_csv(rows):
    """Filter file for the RCA tool, so it also keeps the file's cells / sites."""
    return pd.DataFrame([{"MSISDN": r["msisdn"], "cell_name": r["cell_name"]} for r in rows]).to_csv(index=False)


def add_to_request(ctx, trino_frame, rows):
    """Customer counts over the Trino rows + the file rows (unique MSISDN per cell / site)."""
    parts = [pd.DataFrame([{"MSISDN": r["msisdn"] or None, "cell_name": r["cell_name"]} for r in rows])]
    if trino_frame is not None and not trino_frame.empty:
        ms_col = _msisdn_column(trino_frame)
        if ms_col is not None:
            parts.insert(0, pd.DataFrame({"MSISDN": trino_frame[ms_col].astype(str),
                                          "cell_name": trino_frame["cell_name"]}))
    ctx[CTX_KEY] = customer_counts_from_df(pd.concat(parts, ignore_index=True),
                                           ctx.get("log_path") or os.devnull)
