"""Auditoria documental AWS, seccion 5.2. No ejecuta Glue ni accede a S3."""

import argparse
import ast
import hashlib
import json
from pathlib import Path, PurePosixPath
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[2]
REPORTS = {
    "principal": "pipeline_principal_ultimo_resultado.json",
    "demo_duplicados": "demo_01_resultado_pipeline.json",
    "demo_lote": "demo_02_resultado_pipeline.json",
    "demo_base": "demo_03_resultado_pipeline.json",
}
STANDARD = {
    "F01": "accidentes",
    "F02": "velocidad_2019_2021",
    "F03": "flujo_peajes",
    "F04": "pesaje_2021_contexto",
    "F05": "red_vial_2018_atributos",
    "F06": "velocidad_2022_reserva",
    "F07": "pesaje_2022_reserva",
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("zip", type=Path, help="ZIP de evidencias entregado por Eddy")
    parser.add_argument(
        "--salida",
        type=Path,
        default=ROOT / "docs/evidencias/gobierno/auditoria_linaje_aws_52.json",
    )
    parser.add_argument(
        "--calidad-historica",
        type=Path,
        default=ROOT / "docs/evidencias/calidad/resultado_calidad.json",
    )
    args = parser.parse_args()
    checks = []
    fingerprints = {}

    def check(name, condition):
        checks.append({"control": name, "cumple": bool(condition)})

    with ZipFile(args.zip) as archive:

        def read(name):
            matches = [p for p in archive.namelist() if PurePosixPath(p).name == name]
            if len(matches) != 1:
                raise ValueError(f"Se esperaba exactamente un archivo {name}: {len(matches)}")
            data = archive.read(matches[0])
            fingerprints[name] = hashlib.sha256(data).hexdigest()
            return data.decode("utf-8-sig")

        def read_json(name):
            return json.loads(read(name))

        conf = read_json("Job details - Glue.json")
        quality = read_json("control_calidad_ultimo_resultado.json")
        trial = read_json("Arequipa_resultado_ensayo.json")
        reports = {label: read_json(name) for label, name in REPORTS.items()}
        scripts = {
            name: read(name)
            for name in (
                "sutran_pipeline_glue.py",
                "sutran_pipeline_lotes_portal.py",
                "lambda_function.py",
            )
        }
        read("LEEME.txt")
        read("Arbol de prefijos S3.txt")

    summaries = {}
    for name, report in reports.items():
        check(f"{name}: estado success", report["status"] == "success")
        check(f"{name}: siete fuentes", set(report["sources"]) == set(STANDARD))
        for sid, record in report["sources"].items():
            check(
                f"{name}/{sid}: conciliacion",
                record["raw_rows"] == record["accepted"] + record["quarantined"],
            )
            check(
                f"{name}/{sid}: salida standardized",
                report["outputs"]["standardized/" + STANDARD[sid]]["rows"] == record["accepted"],
            )
            check(
                f"{name}/{sid}: salida quarantine",
                report["outputs"]["quarantine/" + sid]["rows"] == record["quarantined"],
            )
        gold = report["outputs"]["serving/indicadores_departamento_mes"]
        check(
            f"{name}: cardinalidad Gold",
            gold["rows"] == report["join_rows_before"] == report["join_rows_after"],
        )
        check(f"{name}: ruta Gold", gold["path"] == report["serving_path"])
        inference = report["inferencia"]
        check(
            f"{name}: conciliacion de inferencia",
            inference["filas_con_prediccion"] + inference["filas_departamento_no_entrenado"]
            == gold["rows"],
        )
        summaries[name] = {
            "run_id": report["run_id"],
            "originales_reportados": sum(s["raw_rows"] for s in report["sources"].values()),
            "aceptados": sum(s["accepted"] for s in report["sources"].values()),
            "cuarentena": sum(s["quarantined"] for s in report["sources"].values()),
            "filas_gold": gold["rows"],
            "con_prediccion": inference["filas_con_prediccion"],
            "sin_prediccion_departamento_no_entrenado": inference[
                "filas_departamento_no_entrenado"
            ],
            "segundos_reportados": report["elapsed_seconds"],
            "lotes": [
                {k: v for k, v in batch.items() if k != "key"}
                for batch in report["accident_batches"]
            ],
        }

    check(
        "principal: archivo identico detectado",
        any(b["status"] == "duplicate_file" for b in reports["principal"]["accident_batches"]),
    )
    batch = reports["demo_duplicados"]["accident_batches"][0]
    check(
        "demo: dos duplicados de contenido, cero aceptados",
        batch["raw_rows"] == batch["duplicates"] == 2
        and batch["accepted"] == batch["unique_rows"] == 0,
    )
    batch = reports["demo_lote"]["accident_batches"][0]
    check(
        "demo: cinco aceptados",
        batch["raw_rows"] == batch["accepted"] == 5 and batch["quarantined"] == 0,
    )
    check(
        "demo: diferencia de cinco aceptados respecto a base reservada",
        summaries["demo_lote"]["aceptados"] - summaries["demo_base"]["aceptados"]
        == batch["accepted"],
    )
    check(
        "calidad: conciliacion de aceptados",
        sum(t["rows"] for t in quality["tables"].values()) == quality["accepted_total"],
    )
    check(
        "calidad: sin bloqueos reportados",
        quality["blocking_failures"] == 0 and quality["status"] == "passed",
    )
    check(
        "ensayo Arequipa: diferencia de accidentes",
        trial["despues"]["accidentes"] - trial["antes"]["accidentes"] == trial["filas_aceptadas"],
    )
    check(
        "ensayo Arequipa: cinco aceptados",
        trial["filas_aceptadas"] == 5 and trial["filas_en_cuarentena"] == 0,
    )

    # AST: leer constantes sin ejecutar los scripts de AWS.
    inventories = []
    for name in ("sutran_pipeline_glue.py", "sutran_pipeline_lotes_portal.py"):
        tree = ast.parse(scripts[name])
        assignment = next(
            n
            for n in tree.body
            if isinstance(n, ast.Assign)
            and any(isinstance(t, ast.Name) and t.id == "SOURCES" for t in n.targets)
        )
        inventories.append(ast.literal_eval(assignment.value))
    check("scripts: inventarios originales iguales", inventories[0] == inventories[1])
    check("scripts: siete fuentes declaradas", set(inventories[0]) == set(STANDARD))

    historical = None
    rule_diff = None
    if args.calidad_historica.is_file():
        data = args.calidad_historica.read_bytes()
        historical = json.loads(data.decode("utf-8-sig"))
        fingerprints["calidad_historica_local.json"] = hashlib.sha256(data).hexdigest()

        def rule_keys(report):
            return {(r["tabla"], r["regla"], r["severidad"]) for r in report["rules"]}

        rule_diff = {
            "reglas_historicas": len(historical["rules"]),
            "reglas_aws": len(quality["rules"]),
            "solo_aws": sorted(rule_keys(quality) - rule_keys(historical)),
            "solo_historico": sorted(rule_keys(historical) - rule_keys(quality)),
        }

    findings = [
        {
            "hallazgo": "Ambas variantes descargan nuevamente las siete fuentes Raw",
            "archivo": "sutran_pipeline_glue.py y sutran_pipeline_lotes_portal.py",
            "estado": "incrementalidad_pendiente",
        },
        {
            "hallazgo": "El principal enumera los lotes de entrada en cada corrida; seen solo vive durante esa corrida",
            "archivo": "sutran_pipeline_glue.py",
            "estado": "reprocesamiento",
        },
        {
            "hallazgo": "La variante portal une el historico con demo_key, no con todos los lotes anteriores aceptados",
            "archivo": "sutran_pipeline_lotes_portal.py",
            "estado": "acumulacion_pendiente",
        },
        {
            "hallazgo": "El estado de consumo se publica desde la ultima corrida; las salidas por run_id se conservan",
            "archivo": "ambos scripts Glue",
            "estado": "versionamiento_no_incrementalidad",
        },
        {
            "hallazgo": "La calidad AWS corresponde a otro run_id que el reporte principal adjunto",
            "estado": "verificar_misma_corrida"
            if quality["run_id_pipeline"] != reports["principal"]["run_id"]
            else "misma_corrida",
        },
        {
            "hallazgo": "Los reportes demo con reserva de cinco filas no prueban que el script actual reproduzca exactamente ese ensayo",
            "estado": "solicitar_version_exacta_y_manifiesto",
        },
        {
            "hallazgo": "La clave del lote se transmite a Glue como --demo-entrada",
            "archivo": "lambda_function.py",
            "estado": "trazabilidad_estatica",
        },
        {
            "hallazgo": "No se adjuntan registros originales, detalle Silver ni extractos Gold/Athena para auditar fila por fila",
            "estado": "pendiente_verificacion_fisica",
        },
    ]
    result = {
        "alcance": "Auditoria documental de ZIP recibido; sin ejecucion AWS, sin certificacion incremental ni seguridad.",
        "estado": "CONSISTENCIA_DOCUMENTAL_AWS_OK"
        if all(c["cumple"] for c in checks)
        else "REVISAR_INCONSISTENCIAS",
        "sha256_evidencias": fingerprints,
        "configuracion": {
            k: conf.get(k)
            for k in (
                "Nombre",
                "Version",
                "Workers",
                "TipoWorker",
                "TimeoutMin",
                "Reintentos",
                "ParametroBookmarks",
                "MaxConcurrentRuns",
            )
        },
        "corridas": summaries,
        "calidad_aws": {
            "run_id_pipeline": quality["run_id_pipeline"],
            "reglas": len(quality["rules"]),
            "aceptados": quality["accepted_total"],
            "cuarentena": quality["rejected_total"],
            "advertencias": quality["warnings"],
            "bloqueos": quality["blocking_failures"],
        },
        "comparacion_reglas": rule_diff,
        "ensayo_arequipa": {
            k: trial[k]
            for k in (
                "departamento",
                "mes_observado",
                "antes",
                "despues",
                "filas_aceptadas",
                "filas_en_cuarentena",
                "segundos_desde_la_carga_hasta_fin_de_glue",
            )
        },
        "controles": checks,
        "controles_superados": sum(c["cumple"] for c in checks),
        "controles_totales": len(checks),
        "hallazgos_revision_estatica": findings,
    }
    args.salida.parent.mkdir(parents=True, exist_ok=True)
    args.salida.write_text(
        json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    print(result["estado"])
    print(f"controles_documentales: {result['controles_superados']} / {len(checks)}")
    print(f"reglas_calidad_aws: {len(quality['rules'])}")
    print(
        f"calidad_y_principal_misma_corrida: {quality['run_id_pipeline'] == reports['principal']['run_id']}"
    )
    print("incrementalidad: PENDIENTE (revision estatica)")
    print(f"JSON: {args.salida}")
    return 0 if all(c["cumple"] for c in checks) else 1


if __name__ == "__main__":
    raise SystemExit(main())
