import base64
import csv
import hmac
import io
import json
import os
import re
import unicodedata
from datetime import datetime
from pathlib import Path
from uuid import uuid4

import boto3

BUCKET = os.environ["BUCKET"]
BUCKET_OWNER = os.environ["BUCKET_OWNER"]
ACCESS_CODE = os.environ["ACCESS_CODE"]
JOB = "sutran-pipeline-completo"
PREFIX = "demo/entradas/accidentes/web-"
COLUMNS = (
    "fecha_corte",
    "fecha",
    "hora",
    "departamento",
    "codigo_via",
    "kilometro",
    "modalidad",
    "fallecidos",
    "heridos",
)
MAX_BYTES = 2 * 1024 * 1024
HTML = Path(__file__).with_name("index.html").read_text(encoding="utf-8")
S3 = boto3.client("s3")
GLUE = boto3.client("glue")


def reply(status, body, content_type="application/json; charset=utf-8"):
    return {
        "statusCode": status,
        "headers": {
            "content-type": content_type,
            "cache-control": "no-store",
            "x-content-type-options": "nosniff",
            "referrer-policy": "no-referrer",
            "content-security-policy": (
                "default-src 'none'; script-src 'self'; style-src 'self'; "
                "connect-src 'self'; base-uri 'none'; frame-ancestors 'none'; form-action 'self'"
            ),
        },
        "body": json.dumps(body, ensure_ascii=False) if isinstance(body, dict) else body,
    }


def normalize_csv(data):
    if b"\0" in data:
        raise ValueError("Selecciona un CSV de texto en UTF-8 o Windows-1252.")
    try:
        text = data.decode("utf-8-sig")
    except UnicodeDecodeError:
        text = data.decode("cp1252")
    first_line = text.splitlines()[0] if text.strip() else ""
    delimiter = ";" if ";" in first_line else ","
    reader = csv.reader(io.StringIO(text, newline=""), delimiter=delimiter, strict=True)
    names = []
    for name in next(reader, []):
        folded = unicodedata.normalize("NFKD", name.strip().lower())
        names.append(
            re.sub(
                r"[^a-z0-9]+", "_", "".join(c for c in folded if not unicodedata.combining(c))
            ).strip("_")
        )
    if len(names) != len(COLUMNS) or set(names) != set(COLUMNS):
        raise ValueError("El encabezado debe contener las nueve columnas de accidentes SUTRAN.")
    positions = [names.index(name) for name in COLUMNS]
    stream = io.StringIO(newline="")
    writer = csv.writer(stream, delimiter=";")
    writer.writerow(COLUMNS)
    rows = 0
    for record in reader:
        if not any(value.strip() for value in record):
            continue
        if len(record) != len(COLUMNS):
            raise ValueError(f"La fila {reader.line_num} tiene un número incorrecto de columnas.")
        row = [record[i].strip() for i in positions]
        for fmt in ("%Y%m%d", "%Y-%m-%d", "%d/%m/%Y"):
            try:
                row[1] = datetime.strptime(row[1], fmt).strftime("%Y%m%d")
                break
            except ValueError:
                continue
        else:
            raise ValueError(f"La fila {reader.line_num} tiene una fecha de accidente inválida.")
        if not row[3] or row[3].upper() in {"NI", "N.I."}:
            raise ValueError(f"La fila {reader.line_num} requiere un departamento.")
        if any(any(c in value for c in "\r\n") for value in row):
            raise ValueError(
                f"La fila {reader.line_num} contiene un salto de línea dentro de un campo."
            )
        for column in (7, 8):
            if row[column] and not re.fullmatch(r"\d{1,8}", row[column]):
                raise ValueError(
                    f"La fila {reader.line_num} requiere conteos enteros no negativos."
                )
        if row[5] and not re.fullmatch(r"\d{1,9}([.,]\d{1,5})?", row[5]):
            raise ValueError(f"La fila {reader.line_num} tiene un kilómetro inválido.")
        writer.writerow(row)
        rows += 1
    if not rows:
        raise ValueError("El CSV debe contener al menos un registro.")
    return stream.getvalue().encode("cp1252")


def handler(event, context):
    method = event["requestContext"]["http"]["method"]
    path = event.get("rawPath", "/")
    if method == "GET" and path == "/":
        return reply(200, HTML, "text/html; charset=utf-8")
    assets = {"/site.js": "application/javascript", "/site.css": "text/css"}
    if method == "GET" and path in assets:
        asset = Path(__file__).with_name(path[1:]).read_text(encoding="utf-8")
        return reply(200, asset, assets[path] + "; charset=utf-8")

    valid_status = method == "GET" and bool(re.fullmatch(r"/api/status/[a-f0-9]{32}", path))
    if not valid_status and (method, path) != ("POST", "/api/upload"):
        return reply(404, {"error": "Página no encontrada."})
    supplied = event.get("headers", {}).get("x-demo-code", "")
    if not hmac.compare_digest(supplied.encode(), ACCESS_CODE.encode()):
        return reply(403, {"error": "El código de acceso es incorrecto."})

    if valid_status:
        ticket = path.rsplit("/", 1)[-1]
        key = PREFIX + ticket + ".csv"
        runs = GLUE.get_job_runs(JobName=JOB, MaxResults=30)["JobRuns"]
        run = next((r for r in runs if r.get("Arguments", {}).get("--demo-entrada") == key), None)
        return reply(200, {"state": run["JobRunState"] if run else "PENDING"})

    body = event.get("body") or ""
    if len(body) > MAX_BYTES * 2:
        return reply(413, {"error": "El CSV supera el límite de carga."})
    try:
        data = (
            base64.b64decode(body, validate=True)
            if event.get("isBase64Encoded")
            else body.encode("utf-8")
        )
    except ValueError:
        return reply(400, {"error": "El archivo no se pudo leer."})
    if len(data) > MAX_BYTES:
        return reply(413, {"error": "El CSV supera el límite de carga."})
    try:
        data = normalize_csv(data)
    except UnicodeError:
        return reply(
            422, {"error": "El CSV contiene caracteres incompatibles con el formato SUTRAN."}
        )
    except csv.Error:
        return reply(422, {"error": "El CSV tiene delimitadores o comillas inválidos."})
    except ValueError as exc:
        return reply(422, {"error": str(exc)})
    ticket = uuid4().hex
    S3.put_object(
        Bucket=BUCKET,
        Key=PREFIX + ticket + ".csv",
        Body=data,
        ContentType="text/csv",
        ExpectedBucketOwner=BUCKET_OWNER,
    )
    return reply(202, {"ticket": ticket})
