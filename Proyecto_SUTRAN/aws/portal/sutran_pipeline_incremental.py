"""Procesa lotes incrementales de accidentes sobre una base SUTRAN."""

import argparse
import csv
import hashlib
import io
import json
import re
import unicodedata
from datetime import datetime, timezone
from uuid import uuid4

import boto3
from pyspark.ml import PipelineModel
from pyspark.ml.feature import StringIndexerModel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

BUCKET = "sutran-g5-datos-2026-4821"
BUCKET_OWNER = "710249944369"
BATCH_PREFIX = "demo/entradas/accidentes/"
MODEL_URI = f"s3://{BUCKET}/scripts/modelo/prueba-inferencia-v1/modelo_base"
CURRENT_PARQUET = "resultados/demo/consumo/indicadores/indicadores.parquet"


def header(s):
    s = unicodedata.normalize("NFKD", str(s or ""))
    s = "".join(x for x in s if not unicodedata.combining(x))
    return re.sub("[^a-z0-9]+", "_", s.lower()).strip("_")


def norm(col):
    return F.regexp_replace(
        F.upper(F.trim(F.translate(F.col(col), "áéíóúüñÁÉÍÓÚÜÑ", "aeiouunAEIOUUN"))), r"\s+", " "
    )


def number(col, kind="double"):
    return F.regexp_replace(F.regexp_replace(F.trim(F.col(col)), r"\s+", ""), ",", ".").cast(kind)


def add_predictions(indicators):
    model = PipelineModel.load(MODEL_URI)
    department_index = next(
        stage
        for stage in model.stages
        if isinstance(stage, StringIndexerModel) and stage.getInputCol() == "departamento"
    )
    known = F.coalesce(F.col("departamento").isin(department_index.labels), F.lit(False))
    target = F.add_months(F.to_date(F.concat(F.col("mes"), F.lit("-01"))), 1)
    angle = F.month(target) * (2 * 3.141592653589793 / 12)
    features = indicators.select(
        "*",
        F.date_format(target, "yyyy-MM").alias("mes_objetivo"),
        F.col("registros_accidentes").cast("double").alias("accidentes_previos"),
        F.col("fallecidos_reportados").cast("double").alias("fallecidos_previos"),
        F.col("heridos_reportados").cast("double").alias("heridos_previos"),
        F.col("exceso_promedio_kmh").alias("exceso_previo_kmh"),
        F.log1p("registros_velocidad").alias("log_detecciones_previas"),
        F.log1p("pasos_vehiculares_peajes").alias("log_pasos_peajes_previos"),
        F.col("cobertura_velocidad").cast("double").alias("cobertura_velocidad_previa"),
        F.col("cobertura_peajes").cast("double").alias("cobertura_peajes_previa"),
        F.sin(angle).alias("mes_seno"),
        F.cos(angle).alias("mes_coseno"),
    )
    base_columns = indicators.columns + ["mes_objetivo"]
    prediction = F.col("prediction")
    valid = prediction.isNotNull() & ~F.isnan(prediction) & (F.abs(prediction) < float("inf"))
    scored = model.transform(features.filter(known)).select(
        *base_columns,
        F.when(valid, F.greatest(prediction, F.lit(0.0))).alias("prediccion_accidentes"),
        F.when(valid, F.lit("ok"))
        .otherwise(F.lit("prediccion_invalida"))
        .alias("estado_prediccion"),
    )
    unsupported = features.filter(~known).select(
        *base_columns,
        F.lit(None).cast("double").alias("prediccion_accidentes"),
        F.lit("departamento_no_entrenado").alias("estado_prediccion"),
    )
    return scored.unionByName(unsupported)


# La línea base se prepara una sola vez con la salida Silver y Gold verificadas.
SEED_REPORT = "resultados/demo/ejecuciones/20261129T092046Z_826b5c81/resultado_pipeline.json"
STATE_PREFIX = "resultados/demo/incremental/"
MONTH_KEYS = ["departamento", "mes"]
ACCIDENT_COUNTS = [
    "registros_accidentes",
    "fallecidos_reportados",
    "heridos_reportados",
    "registros_duplicados_sospechosos",
    "registros_sin_fallecidos_informados",
]
CSV_COLUMNS = [
    "fecha_corte",
    "fecha",
    "hora",
    "departamento",
    "codigo_via",
    "kilometro",
    "modalidad",
    "fallecidos",
    "heridos",
]
MAX_BATCH_BYTES = 4 * 1024 * 1024
CSV_SCHEMA = ", ".join(f"{name} string" for name in CSV_COLUMNS)


def put_json(s3, key, document):
    s3.put_object(
        Bucket=BUCKET,
        Key=key,
        ContentType="application/json",
        ExpectedBucketOwner=BUCKET_OWNER,
        Body=json.dumps(document, ensure_ascii=False).encode("utf-8"),
    )


def get_json(s3, key):
    with s3.get_object(Bucket=BUCKET, Key=key, ExpectedBucketOwner=BUCKET_OWNER)["Body"] as body:
        return json.load(body)


def read_batch(s3, key):
    with s3.get_object(Bucket=BUCKET, Key=key, ExpectedBucketOwner=BUCKET_OWNER)["Body"] as body:
        data = body.read(MAX_BATCH_BYTES + 1)
    if len(data) > MAX_BATCH_BYTES or b"\0" in data:
        raise ValueError("CSV de accidentes inválido o superior al límite de tamaño")
    try:
        content = data.decode("utf-8-sig")
    except UnicodeDecodeError:
        content = data.decode("cp1252")
    first_line = content.splitlines()[0] if content.strip() else ""
    reader = csv.reader(
        io.StringIO(content, newline=""), delimiter=";" if ";" in first_line else ",", strict=True
    )
    names = [header(name) for name in next(reader, [])]
    if len(names) != len(CSV_COLUMNS) or set(names) != set(CSV_COLUMNS):
        raise ValueError("Encabezado de accidentes incompatible")
    positions = [names.index(name) for name in CSV_COLUMNS]
    rows = []
    for record in reader:
        if not any(value.strip() for value in record):
            continue
        if len(record) != len(CSV_COLUMNS):
            raise ValueError(f"Número de columnas inválido en la fila {reader.line_num}")
        rows.append(tuple(record[i].strip() or None for i in positions))
    if not rows:
        raise ValueError("El CSV no contiene registros")
    return hashlib.sha256(data).hexdigest(), rows


def initialize_incremental(spark, s3):
    report = get_json(s3, SEED_REPORT)
    if report.get("status") != "success":
        raise ValueError("La ejecución elegida como línea base no terminó correctamente")
    outputs = report["outputs"]
    known = set()
    for name in ["standardized/accidentes", "quarantine/F01"]:
        d = spark.read.parquet(outputs[name]["path"]).select("fila_hash").distinct()
        known.update(row.fila_hash for row in d.collect() if row.fila_hash)

    speed = (
        spark.read.parquet(outputs["standardized/velocidad_2019_2021"]["path"])
        .filter(F.col("fecha").between("2021-01-01", "2021-09-30"))
        .groupBy(*MONTH_KEYS)
        .agg(
            F.count("*").alias("registros_velocidad"),
            F.avg("exceso_kmh").alias("exceso_promedio_kmh"),
        )
    )
    flow = (
        spark.read.parquet(outputs["standardized/flujo_peajes"]["path"])
        .filter(F.col("fecha").between("2021-01-01", "2021-09-30"))
        .withColumn("mes", F.col("mes_periodo"))
        .groupBy(*MONTH_KEYS)
        .agg(
            F.sum("veh_total").alias("pasos_vehiculares_peajes"),
            F.countDistinct("codigo_peaje").alias("peajes_con_datos"),
        )
    )
    context = [row.asDict() for row in speed.join(flow, MONTH_KEYS, "full").collect()]
    return {
        "version": 1,
        "seed": SEED_REPORT,
        "hashes": sorted(known),
        "context": context,
        "processed": {},
    }


def incremental_batch(spark, s3, run_id, key, test_parent=None, reserved_test_keys=()):
    verify_only = test_parent is not None
    output = f"{STATE_PREFIX}ejecuciones/{run_id}/"
    report_key = output + "resultado_pipeline.json"
    quality_key = output + "resultado_calidad.json"
    report = {
        "run_id": run_id,
        "status": "running",
        "modo": "incremental",
        "entrada": key,
        "fuentes_raw_releidas": 0,
        "publicacion_omitida_por_prueba": verify_only,
        "reporte_calidad": f"s3://{BUCKET}/{quality_key}",
    }
    try:
        head = s3.head_object(Bucket=BUCKET, Key=CURRENT_PARQUET, ExpectedBucketOwner=BUCKET_OWNER)
        gold_key, previous_key = (
            test_parent
            if verify_only
            else (CURRENT_PARQUET, head.get("Metadata", {}).get("state-key"))
        )
        state = get_json(s3, previous_key) if previous_key else initialize_incremental(spark, s3)
        report["lectura_silver_inicial"] = not bool(previous_key)
        report["estado_padre"] = previous_key
        if reserved_test_keys:
            if not verify_only or previous_key:
                raise ValueError(
                    "La reserva de registros solo se permite desde la línea base de prueba"
                )
            reserved = [read_batch(s3, test_key)[1] for test_key in reserved_test_keys]
            if any(len(batch) != 1 or not batch[0][1].startswith("2020") for batch in reserved):
                raise ValueError(
                    "Usa un registro real de 2020 por lote, fuera del período Gold de la línea base"
                )
            reserved_hashes = {
                row.fila_hash
                for row in spark.createDataFrame([batch[0] for batch in reserved], CSV_SCHEMA)
                .select(F.sha2(F.to_json(F.struct(*CSV_COLUMNS)), 256).alias("fila_hash"))
                .collect()
            }
            if len(reserved_hashes) != len(reserved) or not reserved_hashes.issubset(
                state["hashes"]
            ):
                raise ValueError(
                    "Los registros reservados deben ser distintos y pertenecer a Silver histórico"
                )
            state["hashes"] = sorted(set(state["hashes"]) - reserved_hashes)
            report["registros_reservados_para_prueba"] = len(reserved_hashes)
        digest, rows = read_batch(s3, key)
        raw_count = len(rows)
        is_duplicate_file = digest in state["processed"]
        report.update(sha256_fuente=digest, duplicado_archivo=is_duplicate_file)
        frame = spark.createDataFrame([] if is_duplicate_file else rows, CSV_SCHEMA)
        incoming = frame.withColumn("fila_hash", F.sha2(F.to_json(F.struct(*CSV_COLUMNS)), 256))
        hashes = set(state["hashes"])
        # El índice persistente solo contiene identificadores de las filas.
        index = spark.createDataFrame([(h,) for h in hashes], "fila_hash string")
        new = (
            incoming.dropDuplicates(["fila_hash"])
            .join(F.broadcast(index), "fila_hash", "left_anti")
            .withColumn("fecha_evento", F.to_date(F.try_to_timestamp("fecha", F.lit("yyyyMMdd"))))
            .withColumn("mes", F.date_format("fecha_evento", "yyyy-MM"))
            .withColumn("departamento", norm("departamento"))
            .withColumn("fallecidos_num", F.expr("try_cast(fallecidos as int)"))
            .withColumn("heridos_num", F.expr("try_cast(heridos as int)"))
            .withColumn("kilometro_num", F.expr("try_cast(replace(kilometro, ',', '.') as double)"))
            .withColumn(
                "invalido",
                F.coalesce(
                    F.col("fecha_evento").isNull()
                    | F.col("departamento").isNull()
                    | F.col("departamento").isin("", "NI", "N.I.")
                    | (F.col("fallecidos_num") < 0)
                    | (F.col("heridos_num") < 0)
                    | (F.col("kilometro_num") < 0),
                    F.lit(False),
                ),
            )
            .cache()
        )
        unique_count = new.count()
        accepted = new.filter(~F.col("invalido")).cache()
        accepted_count = accepted.count()
        rejected_count = unique_count - accepted_count
        duplicate_count = raw_count - unique_count
        if rejected_count:
            new.filter(F.col("invalido")).write.mode("error").parquet(
                f"s3://{BUCKET}/{output}quarantine"
            )
        if accepted_count:
            accepted.withColumn("lote_s3", F.lit(key)).withColumn(
                "sha256_fuente", F.lit(digest)
            ).withColumn("fuente_id", F.lit("F01")).write.mode("error").parquet(
                f"s3://{BUCKET}/{output}silver/accidentes"
            )
        report.update(
            filas_entrada=raw_count,
            aceptadas=accepted_count,
            duplicadas=duplicate_count,
            cuarentena=rejected_count,
        )
        public = spark.read.parquet(f"s3://{BUCKET}/{gold_key}")
        old = {(r["departamento"], r["mes"]): r.asDict() for r in public.collect()}
        report["total_accidentes_gold_antes"] = sum(
            row["registros_accidentes"] for row in old.values()
        )
        context = {(r["departamento"], r["mes"]): r for r in state["context"]}
        affected = []
        if accepted_count:
            delta = accepted.groupBy(*MONTH_KEYS).agg(
                F.count("*").alias(ACCIDENT_COUNTS[0]),
                F.sum("fallecidos_num").alias(ACCIDENT_COUNTS[1]),
                F.sum("heridos_num").alias(ACCIDENT_COUNTS[2]),
                F.lit(0).cast("long").alias(ACCIDENT_COUNTS[3]),
                F.sum(F.col("fallecidos_num").isNull().cast("int")).alias(ACCIDENT_COUNTS[4]),
            )
            for row in delta.collect():
                month = (row.departamento, row.mes)
                existing = old.get(month)
                combined = dict(existing or context.get(month) or {})
                combined.update(
                    departamento=month[0],
                    mes=month[1],
                    nivel_geografico="departamento",
                    cobertura_velocidad=combined.get("registros_velocidad") is not None,
                    cobertura_peajes=combined.get("pasos_vehiculares_peajes") is not None,
                )
                for col in ACCIDENT_COUNTS:
                    before = existing.get(col) if existing else None
                    increment = row[col]
                    combined[col] = (
                        None
                        if before is None and increment is None
                        else (before or 0) + (increment or 0)
                    )
                affected.append(combined)
        calc_fields = [
            f
            for f in public.schema.fields
            if f.name not in {"mes_objetivo", "prediccion_accidentes", "estado_prediccion"}
        ]
        if affected:
            schema = StructType(calc_fields)
            changed = spark.createDataFrame(
                [tuple(row.get(f.name) for f in calc_fields) for row in affected], schema
            )
            for row in add_predictions(changed).collect():
                old[(row.departamento, row.mes)] = row.asDict()
        if raw_count != accepted_count + duplicate_count + rejected_count:
            raise ValueError(
                "Los conteos de entrada, aceptados, duplicados y cuarentena no concilian"
            )
        if any(row["estado_prediccion"] == "prediccion_invalida" for row in old.values()):
            raise ValueError("La salida contiene predicciones inválidas")
        report["claves_recalculadas"] = [
            {"departamento": row["departamento"], "mes": row["mes"]} for row in affected
        ]
        report["filas_gold"] = len(old)
        report["total_accidentes_gold"] = sum(row["registros_accidentes"] for row in old.values())
        quality = {
            "run_id": run_id,
            "run_id_pipeline": run_id,
            "status": "passed",
            "pipeline_report": f"s3://{BUCKET}/{report_key}",
            "entrada": key,
            "filas_entrada": raw_count,
            "aceptadas": accepted_count,
            "duplicadas": duplicate_count,
            "cuarentena": rejected_count,
            "controles": [
                "esquema",
                "fecha y departamento",
                "medidas no negativas",
                "deduplicación",
                "conciliación de filas",
                "predicción válida",
            ],
        }
        put_json(s3, quality_key, quality)
        if affected or not previous_key:
            hashes.update(r.fila_hash for r in accepted.select("fila_hash").collect())
            state["hashes"] = sorted(hashes)
            if accepted_count:
                state["processed"][digest] = {
                    "run_id": run_id,
                    "aceptadas": accepted_count,
                    "entrada": key,
                }
            state_key = output + "estado.json"
            put_json(s3, state_key, state)
            gold_dir = output + "gold/"
            schema = public.schema
            gold_data = [tuple(row[f.name] for f in schema.fields) for row in old.values()]
            spark.createDataFrame(gold_data, schema).coalesce(1).write.mode("error").parquet(
                f"s3://{BUCKET}/{gold_dir}"
            )
            objs = s3.list_objects_v2(
                Bucket=BUCKET, Prefix=gold_dir, ExpectedBucketOwner=BUCKET_OWNER
            ).get("Contents", [])
            (part,) = (item["Key"] for item in objs if item["Key"].endswith(".parquet"))
            if not verify_only:
                s3.copy_object(
                    Bucket=BUCKET,
                    Key=CURRENT_PARQUET,
                    CopySource={"Bucket": BUCKET, "Key": part},
                    ExpectedBucketOwner=BUCKET_OWNER,
                    ExpectedSourceBucketOwner=BUCKET_OWNER,
                    MetadataDirective="REPLACE",
                    Metadata={"state-key": state_key},
                )
            report["gold_corrida"] = f"s3://{BUCKET}/{part}"
            report["estado_candidato"] = state_key
            gold_key, previous_key = part, state_key
        report["status"] = "success"
    except Exception as exc:
        report["status"] = "failed"
        report["error"] = str(exc)
        raise
    finally:
        put_json(s3, report_key, report)
    print(f"PIPELINE_OK s3://{BUCKET}/{report_key}", flush=True)
    return gold_key, previous_key, report


def main():
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--demo-entrada")
    parser.add_argument("--verificar-lotes")
    parser.add_argument("--reservar-historico", action="store_true")
    options, _ = parser.parse_known_args()
    spark = SparkSession.builder.appName("SUTRAN-incremental").getOrCreate()
    s3 = boto3.client("s3")
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "_" + uuid4().hex[:8]
    try:
        if options.verificar_lotes:
            keys = options.verificar_lotes.split(",")
            if len(keys) != 3 or any(
                not re.fullmatch(r"scripts/demo/pruebas/[a-z0-9-]+\.csv", k) for k in keys
            ):
                raise ValueError(
                    "Indica los lotes A, B y una copia de A bajo scripts/demo/pruebas/"
                )
            head = s3.head_object(
                Bucket=BUCKET, Key=CURRENT_PARQUET, ExpectedBucketOwner=BUCKET_OWNER
            )
            parent = (CURRENT_PARQUET, head.get("Metadata", {}).get("state-key"))
            results = []
            for suffix, key in zip(("a", "b", "a-reintento"), keys, strict=True):
                reserve = keys[:2] if options.reservar_historico and suffix == "a" else ()
                gold, state, evidence = incremental_batch(
                    spark, s3, f"{run_id}-{suffix}", key, parent, reserve
                )
                parent = (gold, state)
                results.append(evidence)
            assert [r["aceptadas"] for r in results] == [1, 1, 0]
            assert results[-1]["duplicadas"] == 1
            assert results[-1]["duplicado_archivo"]
            assert results[0]["sha256_fuente"] == results[-1]["sha256_fuente"]
            assert (
                results[0]["total_accidentes_gold"] == results[0]["total_accidentes_gold_antes"] + 1
            )
            assert results[1]["total_accidentes_gold"] == results[0]["total_accidentes_gold"] + 1
            assert results[-1]["total_accidentes_gold"] == results[1]["total_accidentes_gold"]
            assert all(
                get_json(s3, r["reporte_calidad"].split("/", 3)[-1])["run_id_pipeline"]
                == r["run_id"]
                for r in results
            )
            assert all(r["fuentes_raw_releidas"] == 0 for r in results)
            assert (
                s3.head_object(
                    Bucket=BUCKET, Key=CURRENT_PARQUET, ExpectedBucketOwner=BUCKET_OWNER
                )["ETag"]
                == head["ETag"]
            )
            put_json(s3, f"{STATE_PREFIX}pruebas/{run_id}/verificacion.json", results)
        elif options.demo_entrada and re.fullmatch(
            r"demo/entradas/accidentes/[^/]+\.csv", options.demo_entrada
        ):
            incremental_batch(spark, s3, run_id, options.demo_entrada)
        else:
            raise ValueError("Se requiere la clave de un lote para actualizar la demo incremental")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
