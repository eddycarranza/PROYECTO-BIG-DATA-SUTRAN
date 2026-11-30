"""Compara el error territorial de la variante geográfica ya publicada."""

import hashlib
import json
import math
from collections import defaultdict

from auditar_linaje_geografia import PROJECT, REPO, read_json, safe_path
from auditar_sesgos_53 import load_csv, metrics, require

EVIDENCE = REPO / "docs/evidencias"
GEOGRAPHY = EVIDENCE / "geografia"
METHODS = ("regresion_base", "regresion_geografia", "persistencia")


def prediction_key(row):
    return row["departamento"], row["mes_objetivo"], row["mes_fecha"]


def validated_predictions(comparison):
    base = load_csv(safe_path(EVIDENCE / "modelo/predicciones_prueba.csv"))
    original = {prediction_key(row): row for row in base}
    rows = load_csv(safe_path(comparison))
    keys = {prediction_key(row) for row in rows}
    require(len(original) == len(base) == len(rows) == len(keys), "Cardinalidad distinta")
    require(keys == original.keys(), "Las claves y fechas difieren del histórico")
    for row in rows:
        historical = original[prediction_key(row)]
        for column in (*METHODS, "label"):
            row[column] = float(row[column])
            require(math.isfinite(row[column]) and row[column] >= 0, f"Medida inválida: {column}")
        require(row["label"] == float(historical["label"]), "Objetivo histórico distinto")
        require(
            row["persistencia"] == float(historical["prediccion_referencia"]),
            "Persistencia distinta",
        )
        require(
            math.isclose(
                row["regresion_base"],
                float(historical["prediccion_modelo"]),
                rel_tol=0,
                abs_tol=1e-8,
            ),
            "Predicción base distinta",
        )
    return rows


def territorial_summary(rows):
    groups = defaultdict(list)
    for row in rows:
        groups[row["departamento"]].append(row)
    return {dept: compare(group) for dept, group in sorted(groups.items())}


def compare(rows):
    return {method: metrics(rows, method) for method in METHODS}


def main():
    source = GEOGRAPHY / "predicciones_geografia.csv"
    metadata = read_json(GEOGRAPHY / "resultado_geografia.json")
    dimension = safe_path(
        PROJECT / "referencias/geografia_departamental/dim_geografia_departamento.csv"
    )
    require(
        hashlib.sha256(dimension.read_bytes()).hexdigest() == metadata["geografia_sha256"],
        "La dimensión publicada difiere de la evaluada",
    )
    rows = validated_predictions(source)
    overall = compare(rows)
    require(
        all(overall[method]["n"] == metadata["particiones"]["test"]["filas"] for method in METHODS),
        "Conteo de prueba inconsistente",
    )
    for method in METHODS:
        for measure in ("mae", "rmse"):
            require(
                math.isclose(
                    overall[method][measure],
                    metadata["metricas"][method][measure],
                    rel_tol=0,
                    abs_tol=1e-8,
                ),
                f"Métrica distinta: {method}/{measure}",
            )
    report = {
        "estado": "AUDITORIA_RETROSPECTIVA_OK",
        "alcance": "Evaluación publicada por Eddy con la dimensión fijada; no reentrena el modelo",
        "fuente_sha256": hashlib.sha256(source.read_bytes()).hexdigest(),
        "dimension_sha256": metadata["geografia_sha256"],
        "periodo": metadata["particiones"]["test"],
        "convencion_error": "predicho menos observado",
        "globales": overall,
        "por_departamento": territorial_summary(rows),
        "limitacion": "Tres meses por departamento. Las diferencias son descriptivas y no acreditan equidad ni causalidad.",
    }
    out = safe_path(EVIDENCE / "gobierno/auditoria_sesgos_geografia.json")
    out.write_text(
        json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8", newline="\n"
    )
    print(report["estado"])


if __name__ == "__main__":
    main()
