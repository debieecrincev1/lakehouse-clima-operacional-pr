WITH flags AS (
    SELECT
        ano_mes,
        municipio_id,
        municipio,
        temperatura_max_c,
        precipitacao_mm,
        rajada_max_kmh,
        CASE WHEN temperatura_max_c >= :calor THEN 1 ELSE 0 END AS calor,
        CASE WHEN precipitacao_mm >= :chuva THEN 1 ELSE 0 END AS chuva,
        CASE WHEN rajada_max_kmh >= :rajada THEN 1 ELSE 0 END AS rajada
    FROM {silver}
)
SELECT
    ano_mes,
    municipio_id,
    municipio,
    COUNT(*) AS dias_na_base,
    SUM(calor) AS dias_calor,
    SUM(chuva) AS dias_chuva_intensa,
    SUM(rajada) AS dias_rajada,
    SUM(CASE WHEN calor + chuva + rajada > 0 THEN 1 ELSE 0 END) AS dias_evento,
    ROUND(100.0 * SUM(CASE WHEN calor + chuva + rajada > 0 THEN 1 ELSE 0 END) / COUNT(*), 2)
        AS percentual_dias_evento,
    MAX(temperatura_max_c) AS temperatura_max_c,
    ROUND(SUM(precipitacao_mm), 2) AS precipitacao_total_mm,
    MAX(rajada_max_kmh) AS rajada_max_kmh,
    :calor AS corte_calor_c,
    :chuva AS corte_chuva_mm,
    :rajada AS corte_rajada_kmh
FROM flags
GROUP BY ano_mes, municipio_id, municipio
