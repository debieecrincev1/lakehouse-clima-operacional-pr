import hashlib
import json
import math
import time
from collections import Counter
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen


API_ENDPOINT = "https://archive-api.open-meteo.com/v1/archive"
TIMEZONE = "America/Sao_Paulo"
API_UNITS = {
    "time": "iso8601",
    "temperature_2m_max": "°C",
    "precipitation_sum": "mm",
    "wind_gusts_10m_max": "km/h",
}
METRICS = tuple(key for key in API_UNITS if key != "time")


@dataclass(frozen=True)
class City:
    code: str
    name: str
    latitude: float
    longitude: float


CITIES = (
    City("curitiba", "Curitiba", -25.43, -49.27),
    City("londrina", "Londrina", -23.31, -51.16),
    City("maringa", "Maringá", -23.42, -51.94),
    City("cascavel", "Cascavel", -24.95, -53.46),
)
CITY_NAMES = {city.code: city.name for city in CITIES}


@dataclass(frozen=True)
class Period:
    start: date
    end: date

    @classmethod
    def parse(cls, start: str, end: str) -> "Period":
        period = cls(date.fromisoformat(start), date.fromisoformat(end))
        if (start, end) != (str(period.start), str(period.end)):
            raise ValueError("Use datas no formato AAAA-MM-DD.")
        if not 1 <= period.days <= 366:
            raise ValueError("O intervalo deve conter de 1 a 366 dias, inclusive.")
        return period

    @property
    def days(self) -> int:
        return (self.end - self.start).days + 1

    def dates(self) -> list[str]:
        return [str(self.start + timedelta(days=offset)) for offset in range(self.days)]


SNAPSHOT_PERIOD = Period.parse("2025-01-01", "2025-12-31")


def request_url(city: City, period: Period) -> str:
    params = {
        "latitude": city.latitude,
        "longitude": city.longitude,
        "start_date": str(period.start),
        "end_date": str(period.end),
        "daily": ",".join(METRICS),
        "timezone": TIMEZONE,
    }
    return f"{API_ENDPOINT}?{urlencode(params)}"


def fetch(url: str) -> bytes:
    for attempt in range(3):
        try:
            request = Request(url, headers={"User-Agent": "ProjetoPlenoClimaPR/1.0"})
            with urlopen(request, timeout=25) as response:
                return response.read()
        except HTTPError as exc:
            if exc.code not in {429, 500, 502, 503, 504} or attempt == 2:
                raise
        except (TimeoutError, URLError):
            if attempt == 2:
                raise
        time.sleep(2**attempt)
    raise RuntimeError("Consulta sem resposta após as tentativas previstas.")


def fingerprint(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def parse_daily(raw: bytes, period: Period) -> list[dict]:
    payload = json.loads(raw)
    if not isinstance(payload, dict) or payload.get("error"):
        raise ValueError("A API retornou uma resposta de erro ou fora do contrato.")
    if payload.get("timezone") != TIMEZONE:
        raise ValueError("O fuso da resposta diverge do fuso solicitado.")
    if payload.get("daily_units") != API_UNITS:
        raise ValueError("As variáveis ou unidades da resposta divergem do contrato.")
    daily = payload.get("daily")
    if not isinstance(daily, dict) or daily.get("time") != period.dates():
        raise ValueError("A lista de datas retornadas diverge do intervalo solicitado.")
    if any(not isinstance(daily.get(key), list) or len(daily[key]) != period.days for key in METRICS):
        raise ValueError("As séries diárias têm comprimentos incompatíveis.")
    return [
        {"time": day, **{key: daily[key][index] for key in METRICS}}
        for index, day in enumerate(daily["time"])
    ]


def read_source(city: City, period: Period, mode: str, snapshot_dir: Path) -> bytes:
    if mode == "api":
        return fetch(request_url(city, period))
    if mode == "snapshot" and period == SNAPSHOT_PERIOD:
        return (snapshot_dir / f"{city.code}.json").read_bytes()
    raise ValueError("Selecione 'api' ou 'snapshot'. O snapshot cobre apenas 2025 completo.")


def write_landing(directory: Path, period: Period, mode: str, snapshot_dir: Path) -> dict:
    directory.mkdir(parents=True, exist_ok=True)
    manifest = {
        "inicio": str(period.start),
        "fim": str(period.end),
        "modo_fonte": mode,
        "ingestao_utc": datetime.now(timezone.utc).isoformat(),
        "arquivos": [],
    }
    for city in CITIES:
        raw = read_source(city, period, mode, snapshot_dir)
        records = parse_daily(raw, period)
        file = directory / f"{city.code}.json"
        file.write_bytes(raw)
        stored = file.read_bytes()
        if raw != stored or parse_daily(stored, period) != records:
            raise ValueError(f"A resposta e o arquivo de {city.name} divergem.")
        manifest["arquivos"].append({
            "municipio_id": city.code,
            "arquivo": file.name,
            "url": request_url(city, period),
            "linhas": len(records),
            "bytes": len(raw),
            "sha256": fingerprint(raw),
        })
    (directory / "manifesto.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    return manifest


def read_landing(directory: Path, period: Period) -> tuple[dict, list[dict]]:
    manifest = json.loads((directory / "manifesto.json").read_text(encoding="utf-8"))
    if (manifest["inicio"], manifest["fim"]) != (str(period.start), str(period.end)):
        raise ValueError("O período do manifesto difere do período da execução.")
    files = manifest["arquivos"]
    if Counter(item["municipio_id"] for item in files) != Counter(CITY_NAMES.keys()):
        raise ValueError("O manifesto deve conter um arquivo por município.")
    rows = []
    for item in files:
        expected_name = f"{item['municipio_id']}.json"
        if item["arquivo"] != expected_name:
            raise ValueError(f"Nome de arquivo inválido no manifesto: {item['arquivo']}")
        file = directory / expected_name
        raw = file.read_bytes()
        records = parse_daily(raw, period)
        if (len(raw), len(records), fingerprint(raw)) != (item["bytes"], item["linhas"], item["sha256"]):
            raise ValueError(f"Bytes, contagem ou SHA-256 divergentes no arquivo {file.name}.")
        for record in records:
            rows.append({
                "municipio_id": item["municipio_id"],
                "data_original": record["time"],
                "registro_json": json.dumps(record, ensure_ascii=False, separators=(",", ":")),
                "url_fonte": item["url"],
                "arquivo_landing": str(file),
                "sha256_arquivo": item["sha256"],
                "modo_fonte": manifest["modo_fonte"],
                "ingestao_utc": datetime.fromisoformat(manifest["ingestao_utc"]),
            })
    return manifest, rows


def numeric(value):
    return float(value) if type(value) in (int, float) else None


def to_silver(bronze_rows: list[dict]) -> list[dict]:
    rows = []
    for row in bronze_rows:
        record = json.loads(row["registro_json"])
        try:
            day = date.fromisoformat(row["data_original"])
            if record.get("time") != str(day):
                day = None
        except (TypeError, ValueError):
            day = None
        rows.append({
            "municipio_id": row["municipio_id"],
            "municipio": CITY_NAMES.get(row["municipio_id"]),
            "data_local": day,
            "ano_mes": str(day)[:7] if day else None,
            "temperatura_max_c": numeric(record.get("temperature_2m_max")),
            "precipitacao_mm": numeric(record.get("precipitation_sum")),
            "rajada_max_kmh": numeric(record.get("wind_gusts_10m_max")),
            "ingestao_utc": row["ingestao_utc"],
        })
    return rows


LIMITS = {
    "temperatura_max_c": (-30.0, 60.0),
    "precipitacao_mm": (0.0, 500.0),
    "rajada_max_kmh": (0.0, 300.0),
}


def quality_checks(rows: list[dict], expected: int) -> dict[str, int]:
    keys = Counter((row["municipio_id"], row["data_local"]) for row in rows)
    required = ("municipio_id", "municipio", "data_local", *LIMITS)
    return {
        "campos_obrigatorios": sum(any(row[key] is None for key in required) for row in rows),
        "chave_unica_municipio_dia": sum(count - 1 for count in keys.values()),
        "faixas_plausiveis": sum(
            any(row[key] is not None and (not math.isfinite(row[key]) or not low <= row[key] <= high)
                for key, (low, high) in LIMITS.items())
            for row in rows
        ),
        "contagem_landing_silver": abs(expected - len(rows)),
    }
