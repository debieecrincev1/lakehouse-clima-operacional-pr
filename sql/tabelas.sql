CREATE TABLE IF NOT EXISTS {catalogo}.bronze.open_meteo_diario_bruto (
  execucao_id STRING COMMENT 'Identificador da execução do job',
  municipio_id STRING COMMENT 'Código do ponto consultado',
  data_original STRING COMMENT 'Data diária no formato da API',
  registro_json STRING COMMENT 'Medidas e data de um registro diário da resposta',
  url_fonte STRING COMMENT 'URL pública e parâmetros da chamada',
  arquivo_landing STRING COMMENT 'Arquivo original no volume gerenciado',
  sha256_arquivo STRING COMMENT 'SHA-256 do arquivo original',
  modo_fonte STRING COMMENT 'api ou snapshot',
  ingestao_utc TIMESTAMP COMMENT 'Instante da ingestão em UTC'
) USING DELTA COMMENT 'Registros diários brutos por execução e arquivo';

CREATE TABLE IF NOT EXISTS {catalogo}.silver.clima_diario (
  municipio_id STRING NOT NULL COMMENT 'Identificador estável do município',
  municipio STRING NOT NULL COMMENT 'Nome do município consultado',
  data_local DATE NOT NULL COMMENT 'Data local no fuso America/Sao_Paulo',
  ano_mes STRING NOT NULL COMMENT 'Mês de referência em formato AAAA-MM',
  temperatura_max_c DOUBLE NOT NULL COMMENT 'Temperatura máxima diária a 2 metros em °C',
  precipitacao_mm DOUBLE NOT NULL COMMENT 'Precipitação acumulada diária em milímetros',
  rajada_max_kmh DOUBLE NOT NULL COMMENT 'Rajada máxima diária a 10 metros em km/h',
  ingestao_utc TIMESTAMP NOT NULL COMMENT 'Instante da ingestão em UTC',
  execucao_id STRING NOT NULL COMMENT 'Execução que gravou ou atualizou o registro'
) USING DELTA COMMENT 'Série diária tipada e validada com chave lógica municipio_id e data_local';

CREATE TABLE IF NOT EXISTS {catalogo}.silver.auditoria_qualidade (
  execucao_id STRING NOT NULL COMMENT 'Identificador do job',
  regra STRING NOT NULL COMMENT 'Regra de qualidade aplicada ao lote',
  violacoes BIGINT NOT NULL COMMENT 'Total de falhas observadas pela regra',
  linhas_esperadas BIGINT NOT NULL COMMENT 'Contagem prevista de município e dia para a janela',
  linhas_observadas BIGINT NOT NULL COMMENT 'Contagem do lote lido na Bronze',
  resultado STRING NOT NULL COMMENT 'APROVADO quando não há falhas ou REPROVADO quando há falhas',
  verificado_utc TIMESTAMP NOT NULL COMMENT 'Instante em UTC da avaliação'
) USING DELTA COMMENT 'Evidências de qualidade da Silver por execução e regra';

CREATE TABLE IF NOT EXISTS {catalogo}.gold.clima_municipio_mes (
  ano_mes STRING NOT NULL COMMENT 'Mês de referência em formato AAAA-MM',
  municipio_id STRING NOT NULL COMMENT 'Identificador do município',
  municipio STRING NOT NULL COMMENT 'Nome do município',
  dias_na_base BIGINT NOT NULL COMMENT 'Total de dias presentes na Silver para o mês e município',
  dias_calor BIGINT NOT NULL COMMENT 'Dias com temperatura máxima no patamar do projeto',
  dias_chuva_intensa BIGINT NOT NULL COMMENT 'Dias com precipitação no patamar do projeto',
  dias_rajada BIGINT NOT NULL COMMENT 'Dias com rajada máxima no patamar do projeto',
  dias_evento BIGINT NOT NULL COMMENT 'Dias únicos com pelo menos um dos três critérios',
  percentual_dias_evento DOUBLE NOT NULL COMMENT 'Dias com evento divididos pelos dias na base em porcentagem',
  temperatura_max_c DOUBLE NOT NULL COMMENT 'Máxima temperatura observada no mês em °C',
  precipitacao_total_mm DOUBLE NOT NULL COMMENT 'Soma da precipitação dos dias na base em milímetros',
  rajada_max_kmh DOUBLE NOT NULL COMMENT 'Maior rajada diária do período em km/h',
  corte_calor_c DOUBLE NOT NULL COMMENT 'Limiar de temperatura máxima usado no cálculo',
  corte_chuva_mm DOUBLE NOT NULL COMMENT 'Limiar de precipitação diária usado no cálculo',
  corte_rajada_kmh DOUBLE NOT NULL COMMENT 'Limiar de rajada máxima usado no cálculo'
) USING DELTA COMMENT 'Exposição climática mensal por município com cobertura e limiares explícitos';

CREATE TABLE IF NOT EXISTS {catalogo}.gold.ranking_exposicao_mensal (
  ano_mes STRING NOT NULL COMMENT 'Mês de referência em formato AAAA-MM',
  posicao INT NOT NULL COMMENT 'Ranking mensal pela proporção de dias com evento e número de dias com evento',
  municipio_id STRING NOT NULL COMMENT 'Identificador do município',
  municipio STRING NOT NULL COMMENT 'Nome do município',
  dias_na_base BIGINT NOT NULL COMMENT 'Denominador da proporção',
  dias_evento BIGINT NOT NULL COMMENT 'Dias únicos que atenderam a pelo menos um dos critérios',
  percentual_dias_evento DOUBLE NOT NULL COMMENT 'Percentual de dias com evento numérico entre zero e cem'
) USING DELTA COMMENT 'Comparação de exposição climática entre municípios no mesmo mês';
