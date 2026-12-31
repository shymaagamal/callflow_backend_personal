# callflow/core/views/complaint_cells.py
"""
POST /callflow/api/complaint-cells   (multipart, one or more "files")
    -> {"cells": ["L21_LJ2999_02", ...],
        "rows": [{"cell_name", "msisdn"}, ...],   # send back as complaint_cells in POST /analysis
        "skipped": n}                             # records without a usable cell name
Nothing is stored; the file is only read.
"""

import logging

from rest_framework import status as http_status
from rest_framework.parsers import MultiPartParser
from rest_framework.response import Response

from ..services.complaint_cells import cell_names, clean_rows, rows_from_file
from .base import BaseCallFlowAPIView

logger = logging.getLogger(__name__)

MAX_FILE_MB = 25


class ComplaintCellsAPIView(BaseCallFlowAPIView):
    parser_classes = [MultiPartParser]

    def post(self, request):
        files = request.FILES.getlist("files")
        try:
            if not files:
                raise ValueError("no file was sent")
            rows, skipped = [], 0
            for f in files:
                if f.size > MAX_FILE_MB * 1024 * 1024:
                    raise ValueError(f"{f.name}: larger than {MAX_FILE_MB} MB")
                r, s = rows_from_file(f.name, f.read())
                rows += r
                skipped += s
            rows = clean_rows(rows)
        except ValueError as e:
            return Response({"error": str(e)}, status=http_status.HTTP_400_BAD_REQUEST)
        except Exception:
            logger.exception("[COMPLAINT-CELLS] could not read the uploaded file")
            return Response({"error": "The file could not be read"},
                            status=http_status.HTTP_500_INTERNAL_SERVER_ERROR)
        return Response({"cells": cell_names(rows), "rows": rows, "skipped": skipped})
