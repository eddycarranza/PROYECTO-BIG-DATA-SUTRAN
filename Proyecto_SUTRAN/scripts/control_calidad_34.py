"""Comprueba las reglas de calidad sobre las salidas del pipeline."""

import argparse
import csv
import json
from datetime import datetime, timezone
from pathlib import Path

from calidad_reglas import inspect_quality
from ingest import atomic_json
from pyspark.sql import SparkSession

PROJECT = Path(__file__).resolve().parents[1]
DEFAULT_POINTER = PROJECT / "config/ultimo_pipeline.json"
QUALITY_REPORT = "resultado_calidad.json"


def audit_inputs(ap, path):
    pointer_path = path.resolve()
    if not pointer_path.is_relative_to(PROJECT / "config"):
        ap.error("El puntero de pipeline debe estar en config")
    pointer = json.loads(pointer_path.read_text(encoding="utf-8"))
    previous_path = (PROJECT / pointer["report_relative_path"]).resolve()
    if not previous_path.is_relative_to(PROJECT / "documentation"):
        raise ValueError("Informe de pipeline fuera de documentation")
    previous = json.loads(previous_path.read_text(encoding="utf-8"))
    if previous["status"] != "success" or previous["run_id"] != pointer["run_id"]:
        raise ValueError("Informe sin éxito o asociado a otra corrida")
    quality_root = PROJECT / "documentation/calidad_34"
    out = (quality_root / pointer["run_id"]).resolve()
    if out.parent != quality_root:
        raise ValueError("Identificador de corrida inválido")
    return pointer_path, pointer, previous, out


def publish_pointer(pointer_path, result, out):
    if pointer_path == DEFAULT_POINTER:
        current = json.loads(DEFAULT_POINTER.read_text(encoding="utf-8"))
        if current["run_id"] != result["run_id_pipeline"]:
            raise RuntimeError("El pipeline vigente cambió durante la validación")
        atomic_json(
            PROJECT / "config/ultimo_control_calidad.json",
            {
                "status": result["status"],
                "run_id_pipeline": result["run_id_pipeline"],
                "application_id": result["application_id"],
                "blocking_failures": result["blocking_failures"],
                "report_relative_path": (out / QUALITY_REPORT).relative_to(PROJECT).as_posix(),
            },
        )


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pointer", type=Path, default=DEFAULT_POINTER)
    args = ap.parse_args()
    pointer_path, pointer, previous, out = audit_inputs(ap, args.pointer)
    out.mkdir(parents=True, exist_ok=True)
    spark = SparkSession.builder.appName("SUTRAN-control-calidad-3.4").getOrCreate()
    profiles = []
    rules = []
    outliers = []
    rejections = []
    result = {
        "run_id_pipeline": pointer["run_id"],
        "application_id": spark.sparkContext.applicationId,
        "started_utc": datetime.now(timezone.utc).isoformat(),
        "tables": {},
    }
    try:
        inspect_quality(
            spark, previous, pointer["outputs"], result, profiles, rules, outliers, rejections
        )
    finally:
        result["finished_utc"] = datetime.now(timezone.utc).isoformat()
        (out / QUALITY_REPORT).write_text(
            json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        for name, rows in [
            ("completitud_campos", profiles),
            ("reglas_calidad", rules),
            ("atipicos_revision", outliers),
            ("motivos_rechazo", rejections),
        ]:
            if rows:
                with (out / (name + ".csv")).open("w", encoding="utf-8-sig", newline="") as f:
                    writer = csv.DictWriter(f, fieldnames=list(rows[0]))
                    writer.writeheader()
                    writer.writerows(rows)
        spark.stop()
    if result["blocking_failures"]:
        raise SystemExit("CALIDAD_NO_CUMPLE: revisar resultado_calidad.json")
    publish_pointer(pointer_path, result, out)
    print("CALIDAD_OK " + str(out / QUALITY_REPORT))


if __name__ == "__main__":
    main()
