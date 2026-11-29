"""Publica una versión del procesador de Glue en el disparador de la demo."""

import argparse
import base64
import hashlib
import json
import subprocess
import tempfile
from pathlib import Path
from urllib.request import urlretrieve
from zipfile import ZipFile

BUCKET = "sutran-g5-datos-2026-4821"
FUNCTION = "sutran-disparador-demo"
HANDLER_FILE = "lambda_function.py"
SOURCE = Path(__file__).resolve().parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", default="sutran")
    parser.add_argument("--region", default="us-east-2")
    args = parser.parse_args()

    def aws(*command):
        return subprocess.check_output(
            [
                "aws",
                *command,
                "--profile",
                args.profile,
                "--region",
                args.region,
                "--no-cli-pager",
            ]
        )

    glue_script = SOURCE / "sutran_pipeline_incremental.py"
    version = hashlib.sha256(glue_script.read_bytes()).hexdigest()
    key = f"scripts/demo/incremental/{version}/sutran_pipeline_incremental.py"
    function = json.loads(aws("lambda", "get-function", "--function-name", FUNCTION))
    config = function["Configuration"]
    if config["Handler"] != "lambda_function.lambda_handler":
        raise ValueError("El disparador activo tiene un handler diferente")

    source = (SOURCE / HANDLER_FILE).read_text(encoding="utf-8")
    source = source.replace("__SCRIPT_VERSION__", version)
    compile(source, HANDLER_FILE, "exec")
    rollback_key = f"scripts/demo/incremental/rollback/{config['RevisionId']}.zip"
    with tempfile.TemporaryDirectory(prefix="sutran-incremental-") as tmp:
        backup = Path(tmp, "anterior.zip")
        bundle = Path(tmp, "disparador.zip")
        urlretrieve(function["Code"]["Location"], backup)
        if (
            base64.b64encode(hashlib.sha256(backup.read_bytes()).digest()).decode()
            != config["CodeSha256"]
        ):
            raise ValueError("El respaldo del disparador no coincide con la versión activa")
        with ZipFile(bundle, "w") as archive:
            archive.writestr(HANDLER_FILE, source)
        aws("s3", "cp", str(backup), f"s3://{BUCKET}/{rollback_key}", "--only-show-errors")
        aws("s3", "cp", str(glue_script), f"s3://{BUCKET}/{key}", "--only-show-errors")
        aws(
            "lambda",
            "update-function-code",
            "--function-name",
            FUNCTION,
            "--revision-id",
            config["RevisionId"],
            "--zip-file",
            f"fileb://{bundle}",
        )
        aws("lambda", "wait", "function-updated-v2", "--function-name", FUNCTION)
        active = json.loads(
            aws("lambda", "get-function-configuration", "--function-name", FUNCTION)
        )
        expected = base64.b64encode(hashlib.sha256(bundle.read_bytes()).digest()).decode()
        if active["CodeSha256"] != expected:
            raise RuntimeError("La versión activa de Lambda no coincide con el paquete publicado")

    print(json.dumps({"version": version, "script": key, "respaldo": rollback_key}))


if __name__ == "__main__":
    main()
