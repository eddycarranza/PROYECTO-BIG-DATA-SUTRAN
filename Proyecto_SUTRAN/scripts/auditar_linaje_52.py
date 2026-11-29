"""Audita consistencia documental del Hito 1, sin acceso a HDFS ni AWS."""

import argparse
import csv
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
TABLES = {
    "F01": "accidentes",
    "F02": "velocidad_2019_2021",
    "F03": "flujo_peajes",
    "F04": "pesaje_2021_contexto",
    "F05": "red_vial_2018_atributos",
    "F06": "velocidad_2022_reserva",
    "F07": "pesaje_2022_reserva",
}


def load(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))


def audit(root, departamento, mes):
    evidence = root / "docs/evidencias"
    config = load(root / "Proyecto_SUTRAN/config/sources_hdfs.json")
    pipeline = load(evidence / "pipeline/resultado_pipeline.json")
    quality = load(evidence / "calidad/resultado_calidad.json")
    with (evidence / "pipeline/indicadores_departamento_mes.csv").open(
        encoding="utf-8-sig", newline=""
    ) as f:
        rows = list(csv.DictReader(f))

    checks = []

    def check(name, result):
        checks.append({"control": name, "cumple": bool(result)})

    sources = {s["id"]: s for s in config["sources"]}
    check("IDs únicos en inventario", len(sources) == len(config["sources"]))
    check("Mismo conjunto de fuentes", set(sources) == set(pipeline["sources"]) == set(TABLES))
    check("Corrida de calidad enlazada", quality["run_id_pipeline"] == pipeline["run_id"])
    check("Pipeline exitoso", pipeline["status"] == "success")
    check(
        "Calidad sin bloqueos", quality["status"] == "passed" and quality["blocking_failures"] == 0
    )
    lineage = []
    for sid, table in TABLES.items():
        s = sources[sid]
        p = pipeline["sources"][sid]
        output = pipeline["outputs"][f"standardized/{table}"]
        quarantine = pipeline["outputs"][f"quarantine/{sid}"]
        check(f"{sid}: conteo Raw coincide", s["records_before_cleaning"] == p["raw_rows"])
        check(
            f"{sid}: balance Raw = aceptados + cuarentena",
            p["raw_rows"] == p["accepted"] + p["quarantined"],
        )
        check(f"{sid}: SHA-256 declarado en ruta Raw", f"/version={s['sha256']}/" in p["input"])
        check(
            f"{sid}: conteos Silver y calidad",
            output["rows"] == p["accepted"] == quality["tables"][sid]["rows"],
        )
        check(f"{sid}: conteo cuarentena", quarantine["rows"] == p["quarantined"])
        lineage.append(
            {
                "fuente_id": sid,
                "publicador": s["publisher"],
                "url_origen": s["source_url"],
                "sha256_declarado": s["sha256"],
                "raw": p["input"],
                "silver": output["path"],
                "cuarentena": quarantine["path"],
                "originales": p["raw_rows"],
                "aceptados": p["accepted"],
                "rechazados": p["quarantined"],
            }
        )

    total_raw = sum(s["originales"] for s in lineage)
    total_accepted = sum(s["aceptados"] for s in lineage)
    total_rejected = sum(s["rechazados"] for s in lineage)
    check("Total rechazos concilia con calidad", total_rejected == quality["rejected_total"])
    keys = {(r["departamento"], r["mes"]) for r in rows}
    check("Clave departamento-mes única", len(keys) == len(rows))
    curated = pipeline["outputs"]["curated/integracion_departamento_mes_2021"]
    serving = pipeline["outputs"]["serving/indicadores_departamento_mes_2021"]
    check(
        "Cardinalidad del CSV, Curated, Gold y join coincide",
        len(rows)
        == curated["rows"]
        == serving["rows"]
        == pipeline["join_rows_before"]
        == pipeline["join_rows_after"],
    )
    check("Ruta Gold coincide", serving["path"] == pipeline["serving_path"])
    matches = [r for r in rows if r["departamento"] == departamento and r["mes"] == mes]
    check("Indicador solicitado tiene una fila única", len(matches) == 1)
    example = matches[0] if len(matches) == 1 else None
    if example:
        example = dict(example)
        for k in ("registros_accidentes", "fallecidos_reportados", "heridos_reportados"):
            example[k] = int(example[k]) if example[k] else None

    return {
        "estado": "CONSISTENTE" if all(c["cumple"] for c in checks) else "REVISAR",
        "alcance": "Auditoría documental de evidencia histórica on-premise; no ejecución del pipeline.",
        "run_id_pipeline": pipeline["run_id"],
        "periodo": pipeline["periodo_integracion"],
        "totales": {
            "originales": total_raw,
            "aceptados": total_accepted,
            "cuarentena": total_rejected,
            "reglas_calidad": len(quality["rules"]),
            "advertencias": quality["warnings"],
            "bloqueos": quality["blocking_failures"],
            "filas_gold": len(rows),
            "registros_accidentes_gold": sum(int(r["registros_accidentes"]) for r in rows),
        },
        "linaje_fuentes": lineage,
        "controles": checks,
        "indicador": {
            "fila_csv": example,
            "curated": curated["path"],
            "gold": serving["path"],
            "fuente_principal": "F01",
            "fuentes_contextuales": ["F02", "F03"],
            "formula": "COUNT(*) de registros aceptados F01 por departamento y mes, dentro del periodo de integración",
            "transformacion": "pipeline_33.py: agregado mensual F01 y left joins con agregados F02/F03; la ausencia permanece nula",
        },
        "limitaciones": [
            "No se recalcula el hash de archivos originales: solo se compara la huella declarada con la ruta.",
            "No se inspeccionan filas Raw/Silver ni archivos Parquet de HDFS; no prueba linaje a nivel de evento.",
            "No valida AWS, Glue, Power BI, incrementalidad ni fuentes contextuales pendientes.",
            "Los registros de revisión de rutas 2018 no son rechazos adicionales: se conservan en accidentes aceptados.",
        ],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", type=Path, default=ROOT)
    parser.add_argument("--departamento", default="AREQUIPA")
    parser.add_argument("--mes", default="2021-09")
    args = parser.parse_args()
    result = audit(args.repo, args.departamento.strip().upper(), args.mes)
    path = args.repo / "docs/evidencias/gobierno/auditoria_linaje_52.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print("LINAJE_DOCUMENTAL_" + result["estado"])
    print(
        "controles_superados:",
        sum(c["cumple"] for c in result["controles"]),
        "/",
        len(result["controles"]),
    )
    for key, value in result["totales"].items():
        print(f"{key}: {value}")
    row = result["indicador"]["fila_csv"]
    if row:
        print(
            f"{row['departamento']} {row['mes']}: {row['registros_accidentes']} registros de accidentes"
        )
    print("JSON:", path)
    if result["estado"] != "CONSISTENTE":
        for c in result["controles"]:
            if not c["cumple"]:
                print("REVISAR:", c["control"])
        raise SystemExit(1)


if __name__ == "__main__":
    main()
