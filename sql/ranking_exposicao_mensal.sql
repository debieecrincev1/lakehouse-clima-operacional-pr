SELECT
    ano_mes,
    DENSE_RANK() OVER (
        PARTITION BY ano_mes
        ORDER BY 1.0 * dias_evento / dias_na_base DESC, dias_evento DESC
    ) AS posicao,
    municipio_id,
    municipio,
    dias_na_base,
    dias_evento,
    percentual_dias_evento
FROM {mensal}
