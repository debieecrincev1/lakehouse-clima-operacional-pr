import json
import sys
import tempfile
import unittest
from copy import deepcopy
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from clima_pr.core import (
    CITIES,
    SNAPSHOT_PERIOD,
    Period,
    parse_daily,
    quality_checks,
    read_landing,
    to_silver,
    write_landing,
)


class DataContractsTest(unittest.TestCase):
    def setUp(self):
        self.snapshot = ROOT / "data" / "open_meteo"

    def test_four_public_responses_reconcile_to_silver(self):
        with tempfile.TemporaryDirectory() as directory:
            landing = Path(directory)
            manifest = write_landing(landing, SNAPSHOT_PERIOD, "snapshot", self.snapshot)
            _, bronze = read_landing(landing, SNAPSHOT_PERIOD)
        silver = to_silver(bronze)
        expected = len(CITIES) * SNAPSHOT_PERIOD.days
        self.assertEqual(len(bronze), expected)
        self.assertEqual(sum(item["linhas"] for item in manifest["arquivos"]), expected)
        self.assertEqual(sum(quality_checks(silver, expected).values()), 0)

    def test_corrupted_landing_is_rejected_even_if_json_is_valid(self):
        with tempfile.TemporaryDirectory() as directory:
            landing = Path(directory)
            write_landing(landing, SNAPSHOT_PERIOD, "snapshot", self.snapshot)
            path = landing / "curitiba.json"
            path.write_bytes(path.read_bytes() + b"\n")
            with self.assertRaisesRegex(ValueError, "SHA-256"):
                read_landing(landing, SNAPSHOT_PERIOD)

    def test_invalid_units_and_interval_are_rejected(self):
        raw = json.loads((self.snapshot / "curitiba.json").read_bytes())
        raw["daily_units"]["precipitation_sum"] = "cm"
        with self.assertRaisesRegex(ValueError, "unidades"):
            parse_daily(json.dumps(raw).encode(), SNAPSHOT_PERIOD)
        with self.assertRaisesRegex(ValueError, "intervalo"):
            Period.parse("2025-02-01", "2025-01-01")

    def test_quality_records_missing_duplicate_range_and_count_errors(self):
        row = {
            "municipio_id": "curitiba",
            "municipio": "Curitiba",
            "data_local": date(2025, 1, 1),
            "temperatura_max_c": 29.5,
            "precipitacao_mm": 2.5,
            "rajada_max_kmh": 56.0,
        }
        outlier = deepcopy(row)
        outlier["temperatura_max_c"] = 100.0
        missing = deepcopy(row)
        missing["data_local"] = None
        self.assertEqual(quality_checks([row, outlier, missing], 4), {
            "campos_obrigatorios": 1,
            "chave_unica_municipio_dia": 1,
            "faixas_plausiveis": 1,
            "contagem_landing_silver": 1,
        })


if __name__ == "__main__":
    unittest.main()
