import json
import math
import re
from datetime import datetime, timezone
from pathlib import Path

from .core import CITIES, Period, quality_checks, read_landing, to_silver, write_landing


DEFAULTS = {
    "catalogo": "clima_operacional_pr",
    "inicio": "2025-01-01",
    "fim": "2025-12-31",
    "modo_fonte": "api",
    "grupo_leitura": "",
    "corte_calor_c": "35",
    "corte_chuva_mm": "30",
    "corte_rajada_kmh": "60",
    "execucao_id": "manual",
}

BRONZE_SCHEMA = (
    "execucao_id STRING, municipio_id STRING, data_original STRING, registro_json STRING, "
    "url_fonte STRING, arquivo_landing STRING, sha256_arquivo STRING, modo_fonte STRING, "
    "ingestao_utc TIMESTAMP"
)
SILVER_SCHEMA = (
    "municipio_id STRING, municipio STRING, data_local DATE, ano_mes STRING, "
    "temperatura_max_c DOUBLE, precipitacao_mm DOUBLE, rajada_max_kmh DOUBLE, "
    "ingestao_utc TIMESTAMP, execucao_id STRING"
)
QUALITY_SCHEMA = (
    "execucao_id STRING, regra STRING, violacoes LONG, linhas_esperadas LONG, "
    "linhas_observadas LONG, resultado STRING, verificado_utc TIMESTAMP"
)


def read_parameter(dbutils, name: str) -> str:
    try:
        return dbutils.widgets.get(name)
    except Exception:
        dbutils.widgets.text(name, DEFAULTS[name])
        return dbutils.widgets.get(name)


def identifier(name: str) -> str:
    marker = chr(96)
    return marker + name.replace(marker, marker * 2) + marker


def path_segment(value: str, parameter: str) -> str:
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,100}", value):
        raise ValueError(f"{parameter} deve conter apenas letras, números, hífen ou underline.")
    return value


class Pipeline:
    def __init__(self, spark, dbutils, root: Path):
        self.spark = spark
        self.root = root
        self.params = {name: read_parameter(dbutils, name) for name in DEFAULTS}
        self.catalog_name = path_segment(self.params["catalogo"], "catalogo")
        self.catalog = identifier(self.catalog_name)
        self.run_id = path_segment(self.params["execucao_id"], "execucao_id")
        self.period = Period.parse(self.params["inicio"], self.params["fim"])
        self.landing = (
            Path("/Volumes") / self.catalog_name / "bronze" / "landing" / "open_meteo"
            / f"inicio={self.period.start}" / f"fim={self.period.end}" / f"execucao={self.run_id}"
        )

    def sql_file(self, name: str) -> str:
        return (self.root / "sql" / name).read_text(encoding="utf-8")

    def merge(self, table: str, rows: list[dict], schema: str, key: tuple[str, ...]) -> None:
        view = "pleno_lote"
        self.spark.createDataFrame(rows, schema).createOrReplaceTempView(view)
        match = " AND ".join(f"alvo.{column} = lote.{column}" for column in key)
        self.spark.sql(f"""
            MERGE INTO {table} AS alvo
            USING {view} AS lote ON {match}
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """)

    def setup(self) -> None:
        existing = {row[0] for row in self.spark.sql("SHOW CATALOGS").collect()}
        if self.catalog_name not in existing:
            self.spark.sql(f"CREATE CATALOG IF NOT EXISTS {self.catalog}")
        for layer in ("bronze", "silver", "gold"):
            self.spark.sql(f"CREATE SCHEMA IF NOT EXISTS {self.catalog}.{layer}")
        self.spark.sql(f"""
            CREATE VOLUME IF NOT EXISTS {self.catalog}.bronze.landing
            COMMENT 'Respostas originais da API Open-Meteo, com manifestos por execução'
        """)
        ddl = self.sql_file("tabelas.sql").format(catalogo=self.catalog)
        for statement in ddl.split(";"):
            if statement.strip():
                self.spark.sql(statement)

    def extract(self) -> None:
        self.setup()
        manifest = write_landing(
            self.landing, self.period, self.params["modo_fonte"], self.root / "data" / "open_meteo"
        )
        print(json.dumps({"etapa": "landing", "volume": str(self.landing), **manifest}, ensure_ascii=False))

    def bronze(self) -> None:
        manifest, rows = read_landing(self.landing, self.period)
        for row in rows:
            row["execucao_id"] = self.run_id

        table = f"{self.catalog}.bronze.open_meteo_diario_bruto"
        self.merge(table, rows, BRONZE_SCHEMA, ("execucao_id", "municipio_id", "data_original"))
        found = self.spark.sql(
            f"""SELECT municipio_id, sha256_arquivo, COUNT(*) AS linhas
                FROM {table} WHERE execucao_id = :execucao
                GROUP BY municipio_id, sha256_arquivo""",
            args={"execucao": self.run_id},
        ).collect()
        expected = {(item["municipio_id"], item["sha256"], item["linhas"]) for item in manifest["arquivos"]}
        if {(row.municipio_id, row.sha256_arquivo, row.linhas) for row in found} != expected:
            raise ValueError("Os hashes ou as contagens da Bronze diferem do manifesto da Landing.")
        print(json.dumps({"etapa": "bronze", "execucao_id": self.run_id, "linhas": len(rows)}))

    def silver(self) -> None:
        expected = len(CITIES) * self.period.days
        source = self.spark.sql(
            f"""SELECT * FROM {self.catalog}.bronze.open_meteo_diario_bruto
                WHERE execucao_id = :execucao""",
            args={"execucao": self.run_id},
        )
        found = source.count()
        rows = to_silver([row.asDict() for row in source.limit(expected + 1).collect()])
        checks = quality_checks(rows, expected)
        checks["contagem_landing_silver"] = abs(expected - found)
        verified = datetime.now(timezone.utc)
        log = [
            {
                "execucao_id": self.run_id,
                "regra": rule,
                "violacoes": errors,
                "linhas_esperadas": expected,
                "linhas_observadas": found,
                "resultado": "REPROVADO" if errors else "APROVADO",
                "verificado_utc": verified,
            }
            for rule, errors in checks.items()
        ]
        self.merge(f"{self.catalog}.silver.auditoria_qualidade", log, QUALITY_SCHEMA, ("execucao_id", "regra"))
        print(json.dumps({"etapa": "silver", "execucao_id": self.run_id, "linhas": found, "qualidade": checks}))
        if any(checks.values()):
            failed = ", ".join(rule for rule, errors in checks.items() if errors)
            raise ValueError(f"Lote reprovado nas regras: {failed}. Consulte silver.auditoria_qualidade.")

        for row in rows:
            row["execucao_id"] = self.run_id
        self.merge(f"{self.catalog}.silver.clima_diario", rows, SILVER_SCHEMA, ("municipio_id", "data_local"))

    def gold(self) -> None:
        thresholds = {
            "calor": float(self.params["corte_calor_c"]),
            "chuva": float(self.params["corte_chuva_mm"]),
            "rajada": float(self.params["corte_rajada_kmh"]),
        }
        if any(not math.isfinite(value) for value in thresholds.values()):
            raise ValueError("Os limiares precisam ser números finitos.")
        if thresholds["chuva"] < 0 or thresholds["rajada"] < 0:
            raise ValueError("Os limiares de precipitação e rajada devem ser não negativos.")

        silver = f"{self.catalog}.silver.clima_diario"
        monthly_query = self.sql_file("clima_municipio_mes.sql").format(silver=silver)
        monthly = self.spark.sql(monthly_query, args=thresholds)
        monthly.createOrReplaceTempView("pleno_municipio_mes")
        rank_query = self.sql_file("ranking_exposicao_mensal.sql").format(mensal="pleno_municipio_mes")
        rank = self.spark.sql(rank_query)
        rank.createOrReplaceTempView("pleno_ranking")
        monthly_count = monthly.count()
        rank_count = rank.count()
        daily_count = self.spark.table(silver).count()
        monthly_days = monthly.agg({"dias_na_base": "sum"}).first()[0]
        if not monthly_count or (rank_count, monthly_days) != (monthly_count, daily_count):
            raise ValueError("A cobertura das tabelas Gold diverge da Silver ou do ranking.")

        self.spark.sql(f"INSERT OVERWRITE {self.catalog}.gold.clima_municipio_mes SELECT * FROM pleno_municipio_mes")
        self.spark.sql(f"INSERT OVERWRITE {self.catalog}.gold.ranking_exposicao_mensal SELECT * FROM pleno_ranking")
        self.grant_read_access()
        print(json.dumps({
            "etapa": "gold", "execucao_id": self.run_id, "silver": daily_count,
            "clima_municipio_mes": monthly_count, "ranking_exposicao_mensal": rank_count,
        }))

    def grant_read_access(self) -> None:
        member = self.params["grupo_leitura"].strip() or self.spark.sql("SELECT current_user()").first()[0]
        principal = identifier(member)
        self.spark.sql(f"GRANT USE CATALOG ON CATALOG {self.catalog} TO {principal}")
        for layer in ("silver", "gold"):
            self.spark.sql(f"GRANT USE SCHEMA ON SCHEMA {self.catalog}.{layer} TO {principal}")
        for table in (
            "silver.clima_diario", "silver.auditoria_qualidade",
            "gold.clima_municipio_mes", "gold.ranking_exposicao_mensal",
        ):
            self.spark.sql(f"GRANT SELECT ON TABLE {self.catalog}.{table} TO {principal}")


def run_step(spark, dbutils, root: Path, step: str) -> None:
    pipeline = Pipeline(spark, dbutils, root)
    steps = {
        "landing": pipeline.extract,
        "bronze": pipeline.bronze,
        "silver": pipeline.silver,
        "gold": pipeline.gold,
    }
    steps[step]()
