# Validação local

Execução reprodutível com Python e SQLite a partir das quatro respostas históricas da Open-Meteo.

| Verificação | Resultado |
|---|---|
| Respostas JSON conferidas por SHA-256 | 4 |
| Registros da extração e da Bronze local | 1460 |
| Registros diários válidos na Silver local | 1460 |
| Linhas de clima por município e mês | 48 |
| Linhas do ranking mensal | 48 |

| Regra Silver | Violações |
|---|---|
| campos_obrigatorios | 0 |
| chave_unica_municipio_dia | 0 |
| faixas_plausiveis | 0 |
| contagem_landing_silver | 0 |

Com os limiares do projeto, Cascavel em 2025-06 teve 6 dias com pelo menos um critério atendido entre 30 dias analisados (20.00%).

Os CSVs reproduzem as duas consultas Gold. A execução no Databricks gera os registros do job e as tabelas Delta.
