"""Evalúa una dimensión departamental sin cambiar el modelo de la demostración."""

import argparse
import csv
import hashlib
import json
import math
from pathlib import Path

from contrato_modelo import NUMERIC_FEATURES, normalize_department
from entrenar_modelo_42 import build_pipeline
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

GEO_FEATURES = [
    "area_departamento_km2",
    "longitud_red_vial_km",
    "cantidad_rutas",
    "cantidad_elementos_viales",
    "longitud_asfaltada_km",
    "porcentaje_via_asfaltada",
    "densidad_vial_km_por_100km2",
]
PARTITIONS = {"train": ("2020-02-01", "2021-06-01", 371), "test": ("2021-07-01", "2021-09-01", 75)}
PROJECT = Path(__file__).resolve().parents[1]
GEOGRAPHY = PROJECT / "referencias/geografia_departamental/dim_geografia_departamento.csv"
METHODS = ("persistencia", "regresion_base", "regresion_geografia")


def read_geography(path):
    with path.open(newline="", encoding="utf-8-sig") as stream:
        rows = list(csv.DictReader(stream))
    departments = [normalize_department(row["departamento"]) for row in rows]
    codes = [row["codigo_departamento"].strip() for row in rows]
    if (
        len(rows) != 25
        or len(set(departments)) != len(rows)
        or "" in departments
        or len(set(codes)) != len(rows)
        or any(not code.isdigit() or len(code) != 2 for code in codes)
    ):
        raise ValueError("La dimensión requiere 25 departamentos y códigos únicos de dos dígitos.")
    if any(
        row["referencia_vial"] != "2018-12" or row["referencia_limites"] != "2017" for row in rows
    ):
        raise ValueError("La prueba requiere la referencia vial 2018 y los límites 2017.")
    result = []
    for department, row in zip(departments, rows):
        values = [float(row[key]) for key in GEO_FEATURES]
        if any(not math.isfinite(value) or value < 0 for value in values):
            raise ValueError(f"Valor geográfico inválido para {department}.")
        result.append((department, *values))
    return result


def collect_predictions(test, train, features, method):
    model = build_pipeline(features).fit(train)
    return model.transform(test).select(
        "departamento",
        "mes_objetivo",
        F.greatest(F.lit(0.0), F.col("prediction")).alias(method),
    )


def metrics(rows):
    return {
        method: {
            "n": len(rows),
            "mae": math.fsum(abs(row[method] - row["label"]) for row in rows) / len(rows),
            "rmse": math.sqrt(
                math.fsum((row[method] - row["label"]) ** 2 for row in rows) / len(rows)
            ),
        }
        for method in METHODS
    }


def validate_baseline(rows, path):
    with path.open(newline="", encoding="utf-8-sig") as stream:
        published = {
            (row["departamento"], row["mes_objetivo"]): row for row in csv.DictReader(stream)
        }
    keyed = {(row["departamento"], str(row["mes_objetivo"])): row for row in rows}
    if keyed.keys() != published.keys() or len(rows) != len(keyed):
        raise ValueError("Las claves de evaluación no reproducen las predicciones publicadas.")
    comparison = {
        "label": "label",
        "mes_fecha": "mes_fecha",
        "persistencia": "prediccion_referencia",
    }
    for key, record in keyed.items():
        if any(
            str(record[field]) != published[key][original] for field, original in comparison.items()
        ):
            raise ValueError(
                f"La observación de evaluación cambió respecto de la publicación: {key}"
            )
    maximum = max(
        abs(record["regresion_base"] - float(published[key]["prediccion_modelo"]))
        for key, record in keyed.items()
    )
    if maximum > 1e-6:
        raise ValueError(f"La regresión base no reprodujo el pronóstico publicado: {maximum}")
    return maximum


def evaluate(spark, args, geography):
    original = spark.read.parquet(args.dataset).cache()
    keys = ["departamento", "mes_objetivo"]
    counts = original.groupBy("particion").agg(
        F.min("mes_objetivo").alias("desde"),
        F.max("mes_objetivo").alias("hasta"),
        F.count("*").alias("filas"),
    )
    actual = {
        row.particion: (str(row.desde), str(row.hasta), row.filas) for row in counts.collect()
    }
    if actual != PARTITIONS or original.select(*keys).distinct().count() != sum(
        part[2] for part in PARTITIONS.values()
    ):
        raise ValueError(f"El dataset no coincide con las particiones históricas: {actual}")
    train_original = original.filter(F.col("particion") == "train")
    test_original = original.filter(F.col("particion") == "test")
    dimension = spark.createDataFrame(geography, ["departamento", *GEO_FEATURES])
    enriched = original.join(F.broadcast(dimension), "departamento", "left").cache()
    if (
        enriched.count() != original.count()
        or enriched.filter(F.col(GEO_FEATURES[0]).isNull()).count()
    ):
        raise ValueError(
            "El cruce geográfico cambió la cardinalidad o dejó departamentos sin datos."
        )

    base = collect_predictions(test_original, train_original, NUMERIC_FEATURES, "regresion_base")
    geo = collect_predictions(
        enriched.filter(F.col("particion") == "test"),
        enriched.filter(F.col("particion") == "train"),
        NUMERIC_FEATURES + GEO_FEATURES,
        "regresion_geografia",
    )
    rows = [
        row.asDict()
        for row in test_original.select(
            *keys, "mes_fecha", "label", F.col("accidentes_previos").alias("persistencia")
        )
        .join(base, keys)
        .join(geo, keys)
        .orderBy("mes_objetivo", "departamento")
        .collect()
    ]
    difference = validate_baseline(rows, args.predicciones_base)
    by_month = {
        month: metrics([row for row in rows if str(row["mes_objetivo"]) == month])
        for month in sorted({str(row["mes_objetivo"]) for row in rows})
    }
    decimals = metrics(rows)
    delta = {
        key: decimals["regresion_geografia"][key] - decimals["regresion_base"][key]
        for key in ("mae", "rmse")
    }
    result = {
        "spark": spark.version,
        "dataset": args.dataset,
        "particiones": {
            name: {"desde": p[0], "hasta": p[1], "filas": p[2]} for name, p in actual.items()
        },
        "geografia_sha256": hashlib.sha256(GEOGRAPHY.read_bytes()).hexdigest(),
        "variables_geograficas": GEO_FEATURES,
        "filas_antes": sum(p[2] for p in actual.values()),
        "filas_despues": sum(p[2] for p in actual.values()),
        "filas_sin_geografia": 0,
        "diferencia_maxima_base_publicada": difference,
        "metricas": decimals,
        "delta_geografia_frente_a_base": delta,
        "por_mes": by_month,
    }
    output = PROJECT / "documentation/geografia"
    output.mkdir(parents=True, exist_ok=True)
    (output / "resultado_geografia.json").write_text(
        json.dumps(result, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    with (output / "predicciones_geografia.csv").open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    print(json.dumps(decimals, ensure_ascii=False), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", required=True, help="Parquet histórico del modelo 4.2")
    parser.add_argument("--predicciones-base", type=Path, required=True)
    args = parser.parse_args()
    geography = read_geography(GEOGRAPHY)
    spark = (
        SparkSession.builder.master("local[2]").appName("SUTRAN-evaluacion-geografia").getOrCreate()
    )
    try:
        spark.conf.set("spark.sql.session.timeZone", "America/Lima")
        spark.conf.set("spark.sql.shuffle.partitions", "8")
        evaluate(spark, args, geography)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
