# Lakehouse de clima operacional no Paraná

Projeto 1 da trilha Engenheiro de Dados Pleno. O pipeline consulta a API pública Open-Meteo, arquiva as respostas no Unity Catalog, valida os registros diários e publica duas tabelas Delta para análise.

**Pergunta de negócio.** Em quais municípios e meses se concentram os dias com calor, precipitação intensa ou rajadas, para orientar a revisão do planejamento de atividades externas?

O recorte inicial cobre Curitiba, Londrina, Maringá e Cascavel de janeiro a dezembro de 2025. Cada ponto representa uma coordenada de referência do município. A série histórica da Open-Meteo usa dados em grade e as comparações são entre esses pontos de referência.

## Arquitetura

```mermaid
flowchart TD
    A["API histórica Open-Meteo"] --> L["Volume Landing com JSON e manifesto"]
    L --> B["Bronze com registros brutos"]
    B --> S["Silver com dados tipados e auditoria"]
    S --> G["Gold com resumo mensal e ranking"]
```

O Unity Catalog recebe o catálogo `clima_operacional_pr` por padrão, os schemas `bronze`, `silver` e `gold` e o volume gerenciado `bronze.landing`. Cada extração registra a URL consultada, o município, as datas, a contagem, o tamanho e o SHA-256. A Bronze relê o arquivo do volume e verifica o manifesto antes de gravar.

| Objeto | Grão e finalidade |
|---|---|
| `bronze.landing` | JSON original por município e execução. O caminho contém o início, o fim e o ID da execução. |
| `bronze.open_meteo_diario_bruto` | Uma observação bruta por município, data e execução, ligada ao arquivo e ao SHA-256. |
| `silver.clima_diario` | Uma linha tipada por município e dia. O `MERGE` usa `municipio_id` e `data_local`. |
| `silver.auditoria_qualidade` | Uma linha por regra e execução, com contagens, violações e resultado. |
| `gold.clima_municipio_mes` | Uma linha por município e mês, com cobertura, intensidade e frequência das condições analisadas. |
| `gold.ranking_exposicao_mensal` | Uma linha por município e mês, ordenada pela proporção de dias com evento e pelo total de dias com evento. Empates mantêm a mesma posição. |

As tabelas Silver e Gold são criadas com tipos explícitos e comentários nas colunas. O job aplica permissões de uso e leitura apenas ao principal configurado em `grupo_leitura`. Quando o parâmetro fica vazio, o principal é o executor. Os dados brutos ficam no schema Bronze com as permissões do workspace.

## Qualidade e regras analíticas

| Regra Silver | Critério |
|---|---|
| Campos obrigatórios | Município, data e três medidas meteorológicas preenchidos. |
| Chave única | Uma linha por `municipio_id` e `data_local` no lote. |
| Faixas plausíveis | Valores finitos dentro de −30 a 60 °C, 0 a 500 mm por dia e 0 a 300 km/h. |
| Reconciliação de contagem | Um registro por cidade e dia solicitado, da Landing até a Silver. |

O job registra as regras e interrompe o processamento quando um lote reprova. A Gold valida a contagem de linhas e a cobertura antes de atualizar as tabelas. O mesmo ID de execução pode ser reprocessado sem duplicar as chaves de Bronze e Silver. A Gold é recalculada sobre os registros disponíveis na Silver.

Para a análise, o padrão considera máximas de pelo menos **35 °C**, precipitação diária de pelo menos **30 mm** ou rajadas máximas de pelo menos **60 km/h**. São critérios analíticos configuráveis. Um dia com mais de um evento entra uma única vez em `dias_evento`. O percentual usa o número de dias presentes na base como denominador.

## Rodar no Databricks

Use um workspace com Unity Catalog, computação serverless e permissão para criar schemas, volume e tabelas no catálogo escolhido. Use o catálogo padrão do projeto se puder criá-lo. Se já tiver um catálogo com as permissões necessárias, passe seu nome em `catalogo`.

1. Clone este repositório ou extraia o ZIP e abra o terminal na pasta com `databricks.yml`.
2. No CLI do Databricks, autentique-se com o endereço do workspace e execute os comandos abaixo.
3. Abra o job **Lakehouse de Clima Operacional PR** e confira o resultado de Landing, Bronze, Silver e Gold. As contagens e resultados de qualidade aparecem nos logs das tarefas.

```bash
databricks auth login --host <URL_DO_WORKSPACE> --profile CLIMA-PR
databricks bundle validate -t dev --profile CLIMA-PR
databricks bundle deploy -t dev --profile CLIMA-PR
databricks bundle run -t dev --profile CLIMA-PR pipeline_clima_pr
```

Onde o editor de bundles estiver disponível, também é possível clonar o repositório como pasta Git do workspace, abrir o bundle, selecionar o destino `dev`, implantar e iniciar o job na própria interface.

| Parâmetro | Padrão | Uso |
|---|---|---|
| `catalogo` | `clima_operacional_pr` | Catálogo criado ou reutilizado no Unity Catalog. |
| `inicio` e `fim` | `2025-01-01` e `2025-12-31` | Período inclusivo, com até 366 dias por execução. |
| `modo_fonte` | `api` | Consulta a Open-Meteo. Use `snapshot` para ler as quatro respostas de 2025 incluídas no repositório. |
| `grupo_leitura` | Executor do job | Grupo ou principal com acesso autorizado às tabelas Silver e Gold. |
| `corte_calor_c` | `35` | Limiar da temperatura máxima diária em °C. |
| `corte_chuva_mm` | `30` | Limiar da precipitação acumulada diária em milímetros. |
| `corte_rajada_kmh` | `60` | Limiar da rajada máxima diária em km/h. |

Para usar um catálogo existente e o snapshot de 2025 em um workspace com acesso externo restrito, passe os parâmetros do job.

```bash
databricks bundle run -t dev --profile CLIMA-PR pipeline_clima_pr \
  --params catalogo=nome_do_catalogo,modo_fonte=snapshot
```

Depois da execução, consulte a auditoria e as duas tabelas. Ajuste o nome do catálogo na consulta se tiver passado outro valor ao job.

```sql
SELECT * FROM clima_operacional_pr.silver.auditoria_qualidade
ORDER BY verificado_utc DESC, regra;

SELECT * FROM clima_operacional_pr.gold.clima_municipio_mes
ORDER BY ano_mes, municipio_id;

SELECT * FROM clima_operacional_pr.gold.ranking_exposicao_mensal
WHERE posicao = 1
ORDER BY ano_mes, municipio_id;
```

## Reproduzir a validação local

O modo local requer Python 3.10 ou superior e usa apenas a biblioteca padrão. Ele reconcilia os quatro JSONs, aplica as regras de qualidade e executa as mesmas consultas de agregação e ranking com SQLite. No recorte de 2025, o resultado foi **1.460 registros diários válidos e 48 linhas em cada saída Gold**. Cascavel registrou **6 de 30 dias com pelo menos um critério atendido em junho de 2025**.

```bash
python scripts/validar_local.py
python -m unittest discover -s tests -v
```

- [Evidência da validação local](evidencias/VALIDACAO-LOCAL.md)
- [Resumo de clima por município e mês](evidencias/clima_municipio_mes.csv)
- [Ranking mensal de exposição](evidencias/ranking_exposicao_mensal.csv)
- [Manifesto com URLs, contagens e SHA-256](evidencias/manifesto-fontes.json)

## Estrutura

| Caminho | Conteúdo |
|---|---|
| `databricks.yml` e `resources/` | Bundle, job, parâmetros e dependências. |
| `notebooks/` | Pontos de entrada para as quatro tarefas. |
| `src/clima_pr/` | Extração, contratos, reconciliação, qualidade e escrita das tabelas. |
| `sql/` | DDL Delta com documentação das colunas e consultas Gold. |
| `data/open_meteo/` | Quatro respostas históricas da API para reprodução. |
| `scripts/`, `tests/` e `evidencias/` | Validação local, testes de contrato e saídas verificadas. |

## Fontes

- Dados meteorológicos da Open-Meteo, com uso de suas variáveis históricas no fuso `America/Sao_Paulo`. [Documentação da API histórica](https://open-meteo.com/en/docs/historical-weather-api)
- Referência de comandos e implantação de jobs no Databricks. [Comandos de bundles](https://docs.databricks.com/aws/en/dev-tools/cli/bundle-commands)
