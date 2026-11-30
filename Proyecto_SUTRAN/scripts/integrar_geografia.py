"""Enriquece tablas históricas con la referencia vial 2018 y límites 2017."""

import argparse
import hashlib
import json
import re
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

PROJECT = Path(__file__).resolve().parents[1]
INPUT = PROJECT / "documentation/geoespacial/entradas"
OUTPUT = PROJECT / "documentation/geoespacial/integracion"
GEOGRAPHY = "dim_geografia_departamento.csv"
HISTORICAL = "indicadores_departamento_mes.csv"
MODEL_INPUT = INPUT / "dataset_modelo_42"
MODEL_KEYS = ["departamento", "mes_objetivo"]
INDICATOR_KEYS = ["departamento", "mes"]
GEO_SCHEMA = (
    "codigo_departamento string, departamento string, area_departamento_km2 double, "
    "longitud_red_vial_km double, cantidad_rutas int, cantidad_elementos_viales int, "
    "longitud_asfaltada_km double, porcentaje_via_asfaltada double, "
    "densidad_vial_km_por_100km2 double, referencia_vial string, referencia_limites string"
)
HIST_SCHEMA = (
    "departamento string, mes string, registros_accidentes long, fallecidos_reportados long, "
    "heridos_reportados long, registros_duplicados_sospechosos long, "
    "registros_sin_fallecidos_informados long, registros_velocidad long, "
    "exceso_promedio_kmh double, pasos_vehiculares_peajes long, peajes_con_datos long, "
    "cobertura_velocidad boolean, cobertura_peajes boolean, nivel_geografico string"
)
GEO_FEATURES = [
    "area_departamento_km2",
    "longitud_red_vial_km",
    "cantidad_rutas",
    "cantidad_elementos_viales",
    "longitud_asfaltada_km",
    "porcentaje_via_asfaltada",
    "densidad_vial_km_por_100km2",
]
RUN_PATTERN = r"\d{8}T\d{6}Z_[0-9a-f]{8}"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def read_csv(spark, name, schema):
    path = INPUT / name
    require(path.is_file(), f"Falta {name} en documentation/geoespacial/entradas")
    # Las dos entradas son extractos pequenos. El driver las distribuye al cluster;
    # los ejecutores YARN no necesitan montar la carpeta local /project.
    require(path.resolve().is_relative_to(PROJECT), "Ruta de entrada fuera del proyecto")
    lines = spark.sparkContext.parallelize(path.read_text(encoding="utf-8-sig").splitlines(), 1)
    return (
        spark.read.schema(schema)
        .option("header", True)
        .option("enforceSchema", False)
        .option("mode", "FAILFAST")
        .csv(lines)
    )


def validate_keys(frame, keys):
    groups = frame.groupBy(*keys).count()
    invalid = F.col("count") > 1
    for key in keys:
        invalid |= F.col(key).isNull() | (F.trim(F.col(key).cast("string")) == "")
    require(groups.filter(invalid).limit(1).count() == 0, f"Claves nulas o duplicadas: {keys}")


def validate_dimension(dim):
    require(dim.count() == 25, "La dimension debe tener 25 departamentos")
    validate_keys(dim, ["departamento"])
    validate_keys(dim, ["codigo_departamento"])
    require(
        dim.filter(~F.col("codigo_departamento").rlike(r"^(0[1-9]|1[0-9]|2[0-5])$")).count() == 0,
        "Codigo departamental invalido",
    )
    invalid = F.lit(False)
    for name in GEO_FEATURES:
        value = F.col(name).cast("double")
        invalid |= value.isNull() | F.isnan(value) | (F.abs(value) == float("inf")) | (value < 0)
    require(dim.filter(invalid).limit(1).count() == 0, "Medida geografica invalida")
    require(
        dim.filter(
            (F.col("area_departamento_km2") <= 0)
            | (F.col("longitud_red_vial_km") <= 0)
            | (F.col("longitud_asfaltada_km") > F.col("longitud_red_vial_km"))
            | (F.col("cantidad_rutas") <= 0)
            | (F.col("cantidad_elementos_viales") < F.col("cantidad_rutas"))
        )
        .limit(1)
        .count()
        == 0,
        "Medidas geograficas inconsistentes",
    )
    require(
        dim.filter(~F.col("porcentaje_via_asfaltada").between(0, 100)).limit(1).count() == 0,
        "Porcentaje fuera de rango",
    )
    invalid_ref = (
        F.col("referencia_vial").isNull()
        | F.col("referencia_limites").isNull()
        | (F.col("referencia_vial") != "2018-12")
        | (F.col("referencia_limites") != "2017")
    )
    require(dim.filter(invalid_ref).count() == 0, "Referencia temporal inesperada")


def verify_same_rows(before, after):
    restored = after.select(*before.columns)
    require(dict(restored.dtypes) == dict(before.dtypes), "Se alteraron los tipos originales")
    differences = before.exceptAll(restored).union(restored.exceptAll(before))
    require(differences.limit(1).count() == 0, "Se alteraron filas originales")


def enriquecer_geografia(base, dim, keys):
    """Union muchos-a-uno. No modifica ni imputa los atributos originales."""
    validate_keys(base, keys)
    validate_keys(dim, ["departamento"])
    required = [field.split()[0] for field in GEO_SCHEMA.split(", ")]
    dim = dim.select(*required)
    collisions = (set(base.columns) & set(dim.columns)) - {"departamento"}
    require(not collisions, f"Columnas ya presentes: {sorted(collisions)}")
    joined = base.join(F.broadcast(dim), "departamento", "left")
    counts = joined.agg(
        F.count("*").alias("rows"),
        F.count(F.when(F.col("codigo_departamento").isNull(), 1)).alias("missing"),
    ).first()
    require(counts.rows == base.count(), "La union cambio la cardinalidad")
    require(counts.missing == 0, f"Filas sin correspondencia geografica: {counts.missing}")
    verify_same_rows(base, joined)
    return joined


def publish(spark, frame, destination):
    frame.coalesce(1).write.mode("errorifexists").option("compression", "snappy").parquet(
        destination
    )
    restored = spark.read.parquet(destination)
    verify_same_rows(frame, restored)


def read_json(path):
    require(path.resolve().is_relative_to(PROJECT), "Ruta de metadatos fuera del proyecto")
    return json.loads(path.read_text(encoding="utf-8-sig"))


def read_pointer(name):
    return read_json(PROJECT / "config" / name)


def checked_run(value):
    require(
        isinstance(value, str) and re.fullmatch(RUN_PATTERN, value, flags=re.ASCII),
        "Identificador invalido",
    )
    return value


def hdfs_inputs(spark):
    layout = read_pointer("ultimo_almacenamiento.json")
    quality = read_pointer("ultimo_control_calidad.json")
    model = read_pointer("ultimo_dataset_modelo.json")
    require(
        layout["status"] == "success" and quality["status"] == "passed", "Historico no validado"
    )
    pipeline = checked_run(layout["pipeline_run"])
    layout_id = checked_run(layout["layout_id"])
    require(pipeline == quality["run_id_pipeline"], "Calidad y almacenamiento no coinciden")
    dataset = checked_run(model["dataset_id"])
    require(model["status"] == "prepared", "Dataset del modelo no preparado")
    serving = (
        f"hdfs://sutran/sutran/serving/run={pipeline}/layout={layout_id}/"
        "indicadores_departamento_mes_2021"
    )
    model_path = f"hdfs://sutran/sutran/modeling_42/dataset={dataset}"
    require(
        layout["outputs"]["serving/indicadores_departamento_mes_2021"]["path"] == serving,
        "Ruta historica inesperada",
    )
    require(model["path"] == model_path, "Ruta del dataset inesperada")
    model_report = PROJECT / "documentation/modelo_42/preparacion" / dataset / "dataset_modelo.json"
    report = read_json(model_report)
    require(
        report["pipeline_run"] == pipeline and report["layout_id"] == layout_id,
        "El dataset del modelo proviene de otro historico",
    )
    return (
        spark.read.parquet(serving),
        spark.read.parquet(model_path),
        {"pipeline_run": pipeline, "layout_id": layout_id, "dataset_id": dataset},
    )


def summary(frame, measures):
    totals = frame.agg(*[F.sum(name).alias(name) for name in measures]).first().asDict()
    missing = (
        frame.agg(*[F.count(F.when(F.col(name).isNull(), 1)).alias(name) for name in frame.columns])
        .first()
        .asDict()
    )
    return {
        "filas": frame.count(),
        "departamentos": frame.select("departamento").distinct().count(),
        "totales": totals,
        "faltantes": {name: count for name, count in missing.items() if count},
    }


def model_partition_summary(frame):
    return [
        row.asDict()
        for row in frame.groupBy("particion")
        .agg(
            F.count("*").alias("filas"),
            F.min("mes_objetivo").alias("desde"),
            F.max("mes_objetivo").alias("hasta"),
            F.sum("label").alias("total_objetivo"),
        )
        .orderBy("particion")
        .collect()
    ]


def enrich_model(spark, model, dim, root, report):
    from contrato_modelo import NUMERIC_FEATURES

    required = {*MODEL_KEYS, "mes_fecha", "label", "particion", *NUMERIC_FEATURES}
    require(required <= set(model.columns), "El dataset no cumple el contrato del modelo 4.2")
    partition = F.when(F.col("mes_objetivo") <= "2021-06-01", "train").otherwise("test")
    valid = (
        F.col("mes_objetivo").between("2020-02-01", "2021-09-01")
        & (F.dayofmonth("mes_objetivo") == 1)
        & (F.col("mes_fecha") == F.add_months("mes_objetivo", -1))
        & (F.col("label") >= 0)
        & ~F.isnan("label")
        & (F.col("label") < float("inf"))
        & (F.col("particion") == partition)
    )
    require(
        model.filter(~F.coalesce(valid, F.lit(False))).limit(1).count() == 0,
        "Fechas, objetivo o particion invalidos",
    )
    enriched = enriquecer_geografia(model, dim, MODEL_KEYS)
    before = model_partition_summary(model)
    after = model_partition_summary(enriched)
    require({row["particion"] for row in before} == {"train", "test"}, "Falta train o test")
    require(before == after, "Cambió la partición del modelo")
    destination = root + "/dataset_modelo_enriquecido"
    publish(spark, enriched, destination)
    report["salidas"]["dataset_modelo"] = destination
    report["modelo"] = {
        "antes": before,
        "despues": after,
        "filas_antes": sum(row["filas"] for row in before),
        "filas_despues": sum(row["filas"] for row in after),
        "columnas_originales": model.columns,
        "variables_numericas_geograficas": GEO_FEATURES,
        "variables_numericas_base": NUMERIC_FEATURES,
        "clave": MODEL_KEYS,
        "variable_objetivo": "label",
        "formato_verificado": "parquet",
    }


def run_integration(spark, args, run_id, out, report):
    dim = read_csv(spark, GEOGRAPHY, GEO_SCHEMA).cache()
    validate_dimension(dim)
    if args.hdfs:
        base, model, provenance = hdfs_inputs(spark)
        root = f"hdfs://sutran/sutran/geoespacial/run={run_id}"
        report["historico"] = provenance
    else:
        base = read_csv(spark, HISTORICAL, HIST_SCHEMA)
        model = None
        if args.modelo_local:
            require(
                MODEL_INPUT.is_dir() and MODEL_INPUT.resolve().is_relative_to(PROJECT),
                "Falta el Parquet original en documentation/geoespacial/entradas/dataset_modelo_42",
            )
            model = spark.read.parquet(MODEL_INPUT.as_uri())
            report["origen_modelo"] = (
                "Parquet local aportado; verificar procedencia con su manifiesto"
            )
        root = out.as_uri()
        report["historico_sha256"] = hashlib.sha256((INPUT / HISTORICAL).read_bytes()).hexdigest()
    report["dimension_sha256"] = hashlib.sha256((INPUT / GEOGRAPHY).read_bytes()).hexdigest()
    base = base.cache()
    enriched = enriquecer_geografia(base, dim, INDICATOR_KEYS)
    measures = ["registros_accidentes", "fallecidos_reportados", "heridos_reportados"]
    report["antes"] = summary(base, measures)
    report["despues"] = summary(enriched, measures)
    require(report["antes"] == report["despues"], "Los totales cambiaron")
    publish(spark, dim, root + "/dim_geografia_departamento")
    publish(spark, enriched, root + "/indicadores_enriquecidos")
    report["salidas"] = {
        "dimension": root + "/dim_geografia_departamento",
        "indicadores": root + "/indicadores_enriquecidos",
    }
    if model is not None:
        enrich_model(spark, model, dim, root, report)
    report["parquet_releido_y_comparado"] = True
    report["filas_sin_geografia"] = 0
    report["estado"] = "passed"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--hdfs", action="store_true", help="Usar Parquet historico y modelo en HDFS")
    mode.add_argument(
        "--modelo-local", action="store_true", help="Incluir el Parquet local del modelo"
    )
    args = parser.parse_args()
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "_" + uuid4().hex[:8]
    out = OUTPUT / run_id
    require(out.resolve().is_relative_to(PROJECT), "Ruta de salida fuera del proyecto")
    out.mkdir(parents=True, exist_ok=False)
    master = "yarn" if args.hdfs else "local[2]"
    spark = (
        SparkSession.builder.master(master).appName("SUTRAN-integracion-geografica").getOrCreate()
    )
    spark.conf.set("spark.sql.session.timeZone", "America/Lima")
    spark.conf.set("spark.sql.shuffle.partitions", "8")
    report = {
        "estado": "running",
        "run_id": run_id,
        "application_id": spark.sparkContext.applicationId,
        "modo": "hdfs" if args.hdfs else "evidencia_csv",
        "spark_master": spark.sparkContext.master,
        "spark_version": spark.version,
        "referencias": {"red_vial": "2018-12", "limites": "2017"},
        "peajes_2024_2025_usados": False,
        "modelo_reentrenado": False,
        "limitacion": "Referencia estatica; longitudes por departamento declarado, no certificadas.",
    }
    try:
        run_integration(spark, args, run_id, out, report)
    except Exception as exc:
        report.update(estado="failed", error=str(exc))
        raise
    finally:
        (out / "resultado_integracion_geografia.json").write_text(
            json.dumps(report, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8"
        )
        spark.stop()
    print("INTEGRACION_GEOGRAFICA_OK " + run_id, flush=True)
    print(json.dumps(report["despues"], ensure_ascii=False, default=str), flush=True)


if __name__ == "__main__":
    main()
