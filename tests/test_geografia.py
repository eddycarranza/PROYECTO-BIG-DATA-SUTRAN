import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "Proyecto_SUTRAN/scripts"))
from contrato_modelo import NUMERIC_FEATURES
from integrar_geografia import (
    GEO_FEATURES,
    GEO_SCHEMA,
    INDICATOR_KEYS,
    checked_run,
    enrich_model,
    enriquecer_geografia,
    publish,
    read_csv,
    validate_dimension,
)
from preparar_geoespacial import summarize_history

PROJECT = Path(__file__).resolve().parents[1]


class GeographySparkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("SUTRAN-pruebas-geografia")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")
        with (
            patch("integrar_geografia.INPUT", PROJECT / "docs/evidencias/geoespacial"),
            patch("integrar_geografia.PROJECT", PROJECT),
        ):
            cls.dim = read_csv(cls.spark, "dim_geografia_departamento.csv", GEO_SCHEMA)
        cls.base = cls.spark.createDataFrame(
            [("AMAZONAS", "2021-01", 10, None), ("LIMA", "2021-01", 4, 0)],
            "departamento string, mes string, accidentes int, fallecidos int",
        )

    def test_dimension_is_valid(self):
        validate_dimension(self.dim)

    def test_invalid_geographic_values_and_percentages(self):
        for column, value, message in (
            ("area_departamento_km2", float("inf"), "Medida"),
            ("longitud_red_vial_km", -0.1, "Medida"),
            ("porcentaje_via_asfaltada", 100.01, "Porcentaje"),
            ("referencia_vial", "2025-12", "temporal"),
        ):
            invalid = self.dim.withColumn(column, F.lit(value))
            with self.subTest(column=column), self.assertRaisesRegex(ValueError, message):
                validate_dimension(invalid)

    def test_duplicate_dimension_would_multiply_rows(self):
        duplicates = self.dim.unionByName(self.dim.filter("departamento = 'LIMA'"))
        with self.assertRaisesRegex(ValueError, "duplicadas"):
            enriquecer_geografia(self.base, duplicates, INDICATOR_KEYS)

    def test_duplicate_history_and_missing_department(self):
        duplicate_history = self.base.union(self.base)
        with self.assertRaisesRegex(ValueError, "duplicadas"):
            enriquecer_geografia(duplicate_history, self.dim, INDICATOR_KEYS)
        unknown = self.base.withColumn("departamento", F.lit("SIN EQUIVALENCIA")).limit(1)
        with self.assertRaisesRegex(ValueError, "sin correspondencia"):
            enriquecer_geografia(unknown, self.dim, INDICATOR_KEYS)

    def test_historical_round_trip_and_dimension_allowlist(self):
        dim = self.dim.withColumn("peajes_2025", F.lit(78))
        enriched = enriquecer_geografia(self.base, dim, INDICATOR_KEYS)
        self.assertEqual(len(enriched.columns), len(self.base.columns) + 10)
        self.assertNotIn("peajes_2025", enriched.columns)
        with tempfile.TemporaryDirectory() as directory:
            path = (Path(directory) / "enriched").as_uri()
            publish(self.spark, enriched, path)
            restored = self.spark.read.parquet(path)
            self.assertCountEqual(
                restored.select(*self.base.columns).collect(), self.base.collect()
            )

    def test_model_preserves_label_dates_and_split(self):
        model = self.spark.sql(
            "SELECT * FROM VALUES "
            "('LIMA', DATE'2021-05-01', DATE'2021-06-01', 9D, 'train'), "
            "('LIMA', DATE'2021-06-01', DATE'2021-07-01', 6D, 'test') "
            "AS t(departamento, mes_fecha, mes_objetivo, label, particion)"
        ).select("*", *[F.lit(None).cast("double").alias(c) for c in NUMERIC_FEATURES])
        with tempfile.TemporaryDirectory() as directory:
            report = {"salidas": {}}
            enrich_model(self.spark, model, self.dim, Path(directory).as_uri(), report)
            self.assertEqual(report["modelo"]["antes"], report["modelo"]["despues"])
            self.assertEqual(report["modelo"]["variables_numericas_geograficas"], GEO_FEATURES)
            restored = self.spark.read.parquet(report["salidas"]["dataset_modelo"])
            self.assertCountEqual(restored.select(*model.columns).collect(), model.collect())
        invalid_split = model.withColumn("particion", F.lit("test"))
        with self.assertRaisesRegex(ValueError, "particion"):
            enrich_model(self.spark, invalid_split, self.dim, "", {})


class GeographyGeometryTests(unittest.TestCase):
    def test_percentage_at_floating_point_boundary(self):
        import geopandas as gpd
        from shapely.geometry import box

        codes = [str(n).zfill(2) for n in range(1, 26)]
        departments = gpd.GeoDataFrame(
            {"ccdd": codes, "nombdep": [f"D{code}" for code in codes]},
            geometry=[box(-76, -12, -75, -11)] * len(codes),
            crs="EPSG:4326",
        )
        roads = departments[["ccdd"]].rename(columns={"ccdd": "CODDEP"})
        roads = roads.assign(
            CODRUTA="PE-1", OBJECTID=range(25), proyectado=False, asfaltado=True, longitud_km=0.007
        )
        dim = summarize_history(roads, departments)
        self.assertTrue(dim.porcentaje_via_asfaltada.eq(100).all())
        self.assertGreater(100 * 0.007 / 0.007, 100)

    def test_invalid_run_id(self):
        with self.assertRaisesRegex(ValueError, "Identificador"):
            checked_run("../historico")
