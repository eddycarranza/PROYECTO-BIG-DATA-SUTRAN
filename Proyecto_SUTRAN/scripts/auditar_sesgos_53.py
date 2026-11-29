"""Auditoría retrospectiva del modelo base 4.2 (no reentrena ni consulta AWS)."""

import argparse
import csv
import json
import math
from collections import defaultdict
from pathlib import Path
from statistics import mean

ROOT = Path(__file__).resolve().parents[2]


def load_json(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))


def load_csv(path):
    with path.open(encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


def metrics(rows, pred):
    errors = [r[pred] - r["label"] for r in rows]
    return {
        "n": len(errors),
        "mae": mean(abs(e) for e in errors),
        "rmse": math.sqrt(mean(e * e for e in errors)),
        "error_medio_con_signo": mean(errors),
        "subestimaciones": sum(e < -1e-9 for e in errors),
        "sobreestimaciones": sum(e > 1e-9 for e in errors),
        "iguales": sum(abs(e) <= 1e-9 for e in errors),
        "observados": sum(r["label"] for r in rows),
        "predichos": sum(r[pred] for r in rows),
    }


def compare(rows):
    return {
        "modelo": metrics(rows, "prediccion_modelo"),
        "referencia": metrics(rows, "prediccion_referencia"),
    }


def group_metrics(rows, field):
    groups = defaultdict(list)
    for row in rows:
        groups[row[field]].append(row)
    return {k: compare(v) for k, v in sorted(groups.items())}


def flag(value):
    value = value.strip().lower()
    if value not in ("true", "false"):
        raise ValueError(f"Indicador de cobertura no reconocido: {value}")
    return value == "true"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def audit(root):
    evidence = root / "docs/evidencias"
    dataset = load_json(evidence / "dataset_modelo/dataset_modelo.json")
    model = load_json(evidence / "modelo/resultado_modelo.json")
    gold = load_csv(evidence / "pipeline/indicadores_departamento_mes.csv")
    rows = load_csv(evidence / "modelo/predicciones_prueba.csv")
    require(dataset["dataset_id"] == model["dataset_id"], "Dataset y modelo no corresponden")
    require(len(rows) == dataset["test_rows"] == model["test_rows"], "Conteo test inconsistente")
    require(dataset["rows"] == dataset["train_rows"] + dataset["test_rows"], "Split inconsistente")
    require(not dataset["synthetic_data_used"], "No se admiten datos sintéticos para la auditoría")
    lookup = {(r["departamento"], r["mes"]): r for r in gold}
    require(len(lookup) == len(gold), "Clave Gold duplicada")
    keys = {(r["departamento"], r["mes_objetivo"]) for r in rows}
    require(len(keys) == len(rows), "Clave de predicción duplicada")
    known = set(model["department_labels"])
    split = dataset["split_rule"]
    for r in rows:
        for col in ("label", "prediccion_modelo", "prediccion_referencia"):
            r[col] = float(r[col])
            require(math.isfinite(r[col]) and r[col] >= 0, f"Valor inválido: {col}")
        prev_key = (r["departamento"], r["mes_fecha"][:7])
        target_key = (r["departamento"], r["mes_objetivo"][:7])
        require(
            split["test_target_start"] <= r["mes_objetivo"] <= split["test_target_end"],
            "Mes fuera de test",
        )
        require(prev_key in lookup and target_key in lookup, "Predicción sin correspondencia Gold")
        previous = lookup[prev_key]
        target = lookup[target_key]
        require(float(target["registros_accidentes"]) == r["label"], "Label difiere de Gold")
        require(
            float(previous["registros_accidentes"]) == r["prediccion_referencia"],
            "Persistencia difiere de Gold previo",
        )
        # Cobertura histórica observable en Gold del mes de origen, no del mes futuro.
        r["velocidad_previa"] = (
            "con_datos" if flag(previous["cobertura_velocidad"]) else "sin_datos"
        )
        r["peajes_previos"] = "con_datos" if flag(previous["cobertura_peajes"]) else "sin_datos"
        r["categoria_entrenada"] = "conocida" if r["departamento"] in known else "no_observada"
    overall = compare(rows)
    for method in ("modelo", "referencia"):
        for key in ("mae", "rmse"):
            require(
                math.isclose(overall[method][key], model["metrics"][method][key], abs_tol=1e-7),
                f"Métrica no concilia: {method}/{key}",
            )
    missing = {
        k: {
            "faltantes": v,
            "total": dataset["rows"],
            "porcentaje_faltante": 100 * v / dataset["rows"],
        }
        for k, v in dataset["missing"].items()
    }
    return {
        "estado": "AUDITORIA_RETROSPECTIVA_OK",
        "modelo_run_id": model["run_id"],
        "dataset_id": dataset["dataset_id"],
        "periodo_test": [split["test_target_start"], split["test_target_end"]],
        "convencion_error": "predicho - observado; negativo = subestimación",
        "metricas_globales": overall,
        "faltantes_dataset_completo": missing,
        "por_mes": group_metrics(rows, "mes_objetivo"),
        "por_departamento": group_metrics(rows, "departamento"),
        "por_cobertura_velocidad_gold_previa": group_metrics(rows, "velocidad_previa"),
        "por_cobertura_peajes_gold_previa": group_metrics(rows, "peajes_previos"),
        "por_categoria_entrenada": group_metrics(rows, "categoria_entrenada"),
        "categorias_test_no_observadas_train": sorted({r["departamento"] for r in rows} - known),
        "criterio_seleccion_dataset": dataset["selection"],
        "limitaciones": [
            "Backtest histórico; no mide el modelo enriquecido ni el despliegue AWS.",
            "La cobertura se aproxima con indicadores del Gold del mes previo, no con un extracto de las características de test; no acredita disponibilidad operativa o número de dispositivos.",
            "Las tasas de faltantes se calculan sobre train y test juntos; no son tasas exclusivas de test.",
            "Grupos territoriales con pocas observaciones: diagnóstico descriptivo, no prueba de sesgo sistemático ni causalidad.",
            "No hay información individual para evaluar equidad demográfica. No representa todos los siniestros reales.",
            "Diferencias de MAE pueden reflejar distintos volúmenes de accidentes, no inequidad por sí solas.",
            dataset["publication_caveat"],
        ],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", type=Path, default=ROOT)
    args = parser.parse_args()
    result = audit(args.repo)
    out = args.repo / "docs/evidencias/gobierno"
    out.mkdir(parents=True, exist_ok=True)
    path = out / "auditoria_sesgos_53.json"
    path.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    table = out / "sesgos_por_departamento.csv"
    with table.open("w", encoding="utf-8-sig", newline="") as f:
        columns = [
            "departamento",
            "n",
            "mae_modelo",
            "mae_referencia",
            "error_medio_con_signo",
            "subestimaciones",
            "sobreestimaciones",
            "observados",
            "predichos",
        ]
        writer = csv.DictWriter(f, fieldnames=columns)
        writer.writeheader()
        for department, methods in result["por_departamento"].items():
            m = methods["modelo"]
            writer.writerow(
                {
                    "departamento": department,
                    "n": m["n"],
                    "mae_modelo": m["mae"],
                    "mae_referencia": methods["referencia"]["mae"],
                    **{k: m[k] for k in columns[4:]},
                }
            )
    print(result["estado"])
    m = result["metricas_globales"]["modelo"]
    print(f"observaciones_test: {m['n']}")
    print(f"mae_modelo: {m['mae']:.4f}")
    print(f"rmse_modelo: {m['rmse']:.4f}")
    print(f"error_medio_con_signo: {m['error_medio_con_signo']:.4f}")
    print(f"subestimaciones: {m['subestimaciones']}")
    print(f"sobreestimaciones: {m['sobreestimaciones']}")
    print(
        "categorias_no_observadas_train:", ", ".join(result["categorias_test_no_observadas_train"])
    )
    print("JSON:", path)
    print("CSV:", table)


if __name__ == "__main__":
    main()
