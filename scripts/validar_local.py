import argparse
import csv
import json
import sqlite3
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from clima_pr.core import CITIES, SNAPSHOT_PERIOD, quality_checks, read_landing, to_silver, write_landing


THRESHOLDS = {"calor": 35.0, "chuva": 30.0, "rajada": 60.0}
SILVER_COLUMNS = (
    "municipio_id", "municipio", "data_local", "ano_mes",
    "temperatura_max_c", "precipitacao_mm", "rajada_max_kmh",
)


def gold_queries(rows: list[dict]) -> tuple[list[sqlite3.Row], list[sqlite3.Row]]:
    sql_dir = ROOT / "sql"
    monthly_sql = (sql_dir / "clima_municipio_mes.sql").read_text(encoding="utf-8")
    ranking_sql = (sql_dir / "ranking_exposicao_mensal.sql").read_text(encoding="utf-8")
    with sqlite3.connect(":memory:") as connection:
        connection.row_factory = sqlite3.Row
        connection.execute("""
            CREATE TABLE clima_diario (
                municipio_id TEXT NOT NULL, municipio TEXT NOT NULL, data_local TEXT NOT NULL,
                ano_mes TEXT NOT NULL, temperatura_max_c REAL NOT NULL,
                precipitacao_mm REAL NOT NULL, rajada_max_kmh REAL NOT NULL,
                PRIMARY KEY (municipio_id, data_local)
            )
        """)
        connection.executemany(
            "INSERT INTO clima_diario VALUES (?, ?, ?, ?, ?, ?, ?)",
            [tuple(str(row[key]) if key == "data_local" else row[key] for key in SILVER_COLUMNS) for row in rows],
        )
        connection.execute(
            "CREATE TABLE clima_municipio_mes AS " + monthly_sql.format(silver="clima_diario"),
            THRESHOLDS,
        )
        monthly = connection.execute(
            "SELECT * FROM clima_municipio_mes ORDER BY ano_mes, municipio_id"
        ).fetchall()
        ranking = connection.execute(
            ranking_sql.format(mensal="clima_municipio_mes") + " ORDER BY ano_mes, posicao, municipio_id"
        ).fetchall()
    return monthly, ranking


def export_csv(path: Path, rows: list[sqlite3.Row]) -> None:
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(rows[0].keys())
        writer.writerows(rows)


def verify(output: Path) -> None:
    with TemporaryDirectory(prefix="clima-pr-") as directory:
        landing = Path(directory)
        manifest = write_landing(landing, SNAPSHOT_PERIOD, "snapshot", ROOT / "data" / "open_meteo")
        _, bronze = read_landing(landing, SNAPSHOT_PERIOD)
        silver = to_silver(bronze)

    expected = len(CITIES) * SNAPSHOT_PERIOD.days
    checks = quality_checks(silver, expected)
    if any(checks.values()):
        raise ValueError(f"Falha na validação local: {checks}")
    monthly, ranking = gold_queries(silver)
    if len(monthly) != 48 or len(ranking) != 48:
        raise ValueError("As tabelas Gold devem conter uma linha para cada um dos 48 município-mês.")
    if sum(row["dias_na_base"] for row in monthly) != expected:
        raise ValueError("A contagem de dias na Gold difere da Silver.")
    if any(not 0 <= row["dias_evento"] <= row["dias_na_base"] for row in monthly):
        raise ValueError("Há dupla contagem de dias expostos na Gold.")

    output.mkdir(parents=True, exist_ok=True)
    export_csv(output / "clima_municipio_mes.csv", monthly)
    export_csv(output / "ranking_exposicao_mensal.csv", ranking)
    (output / "manifesto-fontes.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    top = max(monthly, key=lambda row: (row["percentual_dias_evento"], row["dias_evento"]))
    report = [
        "# Validação local",
        "",
        "Execução reprodutível com Python e SQLite a partir das quatro respostas históricas da Open-Meteo.",
        "",
        "| Verificação | Resultado |",
        "|---|---|",
        f"| Respostas JSON conferidas por SHA-256 | {len(manifest['arquivos'])} |",
        f"| Registros da extração e da Bronze local | {len(bronze)} |",
        f"| Registros diários válidos na Silver local | {len(silver)} |",
        f"| Linhas de clima por município e mês | {len(monthly)} |",
        f"| Linhas do ranking mensal | {len(ranking)} |",
        "",
        "| Regra Silver | Violações |",
        "|---|---|",
        *[f"| {name} | {count} |" for name, count in checks.items()],
        "",
        f"Com os limiares do projeto, {top['municipio']} em {top['ano_mes']} teve "
        f"{top['dias_evento']} dias com pelo menos um critério atendido entre "
        f"{top['dias_na_base']} dias analisados ({top['percentual_dias_evento']:.2f}%).",
        "",
        "Os CSVs reproduzem as duas consultas Gold. A execução no Databricks gera os registros do job e as tabelas Delta.",
        "",
    ]
    (output / "VALIDACAO-LOCAL.md").write_text("\n".join(report), encoding="utf-8")
    print(f"Validação local OK. {len(silver)} dias, {len(monthly)} resumos e {len(ranking)} posições mensais.")
    print(f"Maior proporção de dias com pelo menos um critério: {top['municipio']}, {top['ano_mes']}, "
          f"{top['dias_evento']}/{top['dias_na_base']} dias.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Valida localmente os dados da Open-Meteo e as consultas Gold.")
    parser.add_argument("--saida", type=Path, default=ROOT / "evidencias")
    verify(parser.parse_args().saida)
