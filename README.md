# Pipeline ETL Serverless na AWS - Arquitetura Medalhão (MovieLens)

![AWS Glue](https://img.shields.io/badge/AWS-Glue%206.0-8C4FFF?style=flat-square&logo=amazonwebservices&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-ETL-E25A1C?style=flat-square&logo=apachespark&logoColor=white)
![Amazon S3](https://img.shields.io/badge/Amazon-S3-569A31?style=flat-square&logo=amazons3&logoColor=white)
![Amazon Athena](https://img.shields.io/badge/Amazon-Athena-8C4FFF?style=flat-square&logo=amazonwebservices&logoColor=white)
![Apache Parquet](https://img.shields.io/badge/Apache-Parquet%20%2B%20Snappy-50ABF1?style=flat-square)
![Python](https://img.shields.io/badge/Python-3776AB?style=flat-square&logo=python&logoColor=white)

Pipeline ETL **100% serverless na AWS (`us-east-1`)** seguindo a arquitetura Medalhão (**Bronze -> Silver**) com orquestração via **AWS Glue Workflows**, catalogação no **Glue Data Catalog** e consumo analítico no **Amazon Athena**. Os dados públicos vêm do dataset [MovieLens (`ml-latest-small`)](https://grouplens.org/datasets/movielens/), simulando a operação de um catálogo de streaming.

O foco do projeto foi resolver duas dores clássicas de ETL em múltiplas fontes (`JSON Lines` e `CSV`): evitar *fan-out* estatístico ao juntar avaliações e tags no mesmo grão, e entregar tabelas particionadas em Parquet com custo de consulta enxuto no Athena.

| Volume curado | Catálogo e tags | Execução Glue (6.0) | Custo do job | Leitura no Athena |
| :---: | :---: | :---: | :---: | :---: |
| **99.466** sessões (de 100.836) | **9.628** títulos · **3.683** tags | **4m 59s** (10x `G.1X`) | **0,8325 DPU-h** | **410 KB** a **3,39 MB** |

---

## O problema que quis resolver

Em dados de streaming, decisões de renovação de catálogo e recomendação costumam travar em dois pontos:

- **Fontes heterogêneas e sem tipagem:** títulos chegam em `JSON`, enquanto avaliações, tags e IDs externos (`IMDb`/`TMDB`) chegam em `CSV`, dificultando consultas rápidas e governança.
- **Distorção por *fan-out* e cortes arbitrários:** juntar avaliações e tags em uma única tabela multiplica linhas de títulos muito marcados e distorce notas médias; além disso, avaliar filmes com pouquíssimas notas gera ruído na tomada de decisão.

---

## Arquitetura

```mermaid
flowchart LR
    ML["MovieLens<br/>ml-latest-small"] -->|extract_movielens.py| Bronze["S3 Bronze<br/>streaming-s3-bronze<br/>JSON Lines e CSV"]

    subgraph Workflow ["Glue Workflow - wf_streaming_pipeline"]
        C1["streaming-crawler<br/>Bronze"] --> Job["job_streaming_curation<br/>Glue 6.0 - 10x G.1X"]
        Job --> C2["streaming-crawler-silver<br/>Silver"]
    end

    Bronze --> C1
    Job -->|ramo sessoes| SilverS["S3 Silver - curated_sessions<br/>Parquet Snappy year/month/day"]
    Job -->|ramo tags e DQ| SilverT["S3 Silver - curated_tags<br/>Parquet Snappy year/month/day"]
    SilverS --> LC["S3 Lifecycle<br/>365d IA / 730d Glacier<br/>acima de 128 KB"]
    C2 --> Cat["Glue Data Catalog<br/>db_streaming_catalog<br/>6 tabelas"]
    Cat --> Athena["Amazon Athena<br/>SQL analitico"]
    SilverS --> Athena
    SilverT --> Athena
```

![Fluxo visual anti-fan-out no AWS Glue Studio](docs/assets/04_glue_studio_etl_canvas.png)

### Componentes implantados (`us-east-1`)

| Camada | Serviço AWS | Recurso | Papel no pipeline |
| :--- | :--- | :--- | :--- |
| Ingestão | Python (`requests` + `boto3`) | [`src/extract_movielens.py`](src/extract_movielens.py) | Baixa o zip do MovieLens, extrai `release_year` e array de gêneros (`JSON Lines`) e envia as 4 fontes para o S3 Bronze |
| Bronze / Silver / Results | Amazon S3 | `streaming-s3-bronze`, `streaming-s3-silver`, `streaming-s3-athena` | Isolamento físico entre pouso bruto, dados curados e resultados do Athena; lifecycle `hibernar_dados_silver` no Silver ([JSON](infra/s3-lifecycle-policy.json)) |
| ETL PySpark | AWS Glue Studio | `job_streaming_curation` ([código](src/job_streaming_curation.py)) | Glue 6.0 (`10x G.1X`, *Job Bookmark* ativo), duas ramificações fato independentes, filtro `rating >= 1`, `EvaluateDataQuality` e escrita Parquet + Snappy |
| Orquestração | AWS Glue Workflows | `wf_streaming_pipeline` | Encadeia 6 nós: `trg_start_crawler -> streaming-crawler -> trg_crawler_to_etl -> job_streaming_curation -> trg_etl_to_silver_crawler -> streaming-crawler-silver` |
| Catálogo | Glue Data Catalog | `db_streaming_catalog` | 6 tabelas governadas: 4 Bronze (`catalog`, `links`, `session`, `tags`) e 2 Silver (`curated_sessions`, `curated_tags`) |
| Analytics | Amazon Athena | [`sql/`](sql/) | 4 consultas SQL cobrindo renovação de catálogo, demanda por gênero (`UNNEST`), clusters de tags e evolução temporal com *partition pruning* |

---

## Decisões técnicas e trade-offs

- **Modelagem anti-*fan-out*:** `curated_sessions` (`catalog + session + links`, com desambiguação de `links_title_id` e filtro `rating >= 1`) e `curated_tags` (`tags + catalog`, remoção de nulas/vazias e deduplicação) saem em tabelas fato separadas. Assim, filmes com dezenas de tags não multiplicam linhas de avaliação.
- **Job Bookmark e execuções incrementais:** a carga completa fechou em **`4m 59s`** (`9s` de *start-up*, `0,8325 DPU-h`), enquanto reexecuções menores ficaram entre `1m 5s` e `1m 38s`.
- **Parquet + Snappy com particionamento Hive:** ambas as tabelas Silver são gravadas por `year/month/day`, mantendo as varreduras no Athena entre **`410.34 KB`** e **`3.39 MB`**.
- **Trade-off `coalesce(1)` em `curated_sessions`:** no volume amostral, `coalesce(1)` evita vários arquivinhos por partição; em escala produtiva, o caminho certo é trocar por `repartition("year", "month", "day")` para paralelizar a escrita.
- **FinOps no S3 ([`infra/s3-lifecycle-policy.json`](infra/s3-lifecycle-policy.json)):** a regra `hibernar_dados_silver` move objetos para **Standard-IA** após `365 dias` e **Glacier Deep Archive** após `730 dias`, com filtro **`ObjectSizeGreaterThan: 131072` (128 KB)** para evitar cobrança mínima de armazenamento frio em arquivos muito pequenos.

---

## Calibração e resultados no Amazon Athena

Em vez de chutar cortes para classificar filmes, medi antes a distribuição de `curated_sessions` (`mediana = 3`, `P75 = 9`, `P90 = 27` avaliações por título e média global `3.32`) e usei esses percentis nas consultas analíticas:

### 1. Matriz de renovação de catálogo ([`sql/01_roi_renovacao_catalogo.sql`](sql/01_roi_renovacao_catalogo.sql))

Considera apenas títulos acima do `P75` (`>= 9` sessões), já com `imdb_id` e `tmdb_id` anexados para integração externa: `Renovar - Carro-Chefe` (`>= 27` sessões e nota `>= 4.0`), `Impulsionar - Joia Oculta` (`9` a `26` sessões e nota `>= 4.0`), `Manter - Catalogo Base` e `Cortar - Baixa Retencao` (`nota < 3.0`).

| Título | Ano | Sessões | Nota média | Ação |
| :--- | :---: | :---: | :---: | :--- |
| *The Shawshank Redemption* | 1994 | 317 | 4.43 | `Renovar - Carro-Chefe` |
| *Forrest Gump* | 1994 | 328 | 4.18 | `Renovar - Carro-Chefe` |
| *Pulp Fiction* | 1994 | 305 | 4.22 | `Renovar - Carro-Chefe` |
| *The Matrix* | 1999 | 273 | 4.26 | `Renovar - Carro-Chefe` |
| *Secrets & Lies* | 1996 | 11 | 4.59 | `Impulsionar - Joia Oculta` |
| *The Artist* | 2011 | 10 | 4.40 | `Impulsionar - Joia Oculta` |
| *Batman & Robin* | 1997 | 41 | 2.26 | `Cortar - Baixa Retencao` |
| *Speed 2: Cruise Control* | 1997 | 18 | 1.67 | `Cortar - Baixa Retencao` |

### 2. Demanda por gênero, descoberta temática e *partition pruning*

- **Demanda por gênero ([`sql/02`](sql/02_demanda_por_genero.sql)):** `CROSS JOIN UNNEST` direto no array de gêneros do Parquet (`3.39 MB`, `4.798 s`), ranqueando `19` gêneros (`Drama`: `4.318` títulos, `41.523` sessões, média `3.69`).
- **Clusters de tags ([`sql/03`](sql/03_motor_descoberta_tags.sql)):** aplica `COUNT(*) >= 5` e `COUNT(DISTINCT user_id) >= 3` para limpar ruído de usuário único e gerar `25` temas editoriais (`atmospheric`, `funny`, `superhero`, `thought-provoking`, `surreal`) varrendo **`410.34 KB`** em `1.473 s`.
- **Evolução temporal ([`sql/04`](sql/04_evolucao_temporal_pruning.sql)):** filtro na partição física (`WHERE year >= '2005'`) ao longo de `14` anos (`2005` a `2018`), lendo **`1.54 MB`** em `3.755 s`.

---

## Destaques visuais

![Métricas de execução do job Glue job_streaming_curation](docs/assets/06_glue_job_runs_metrics.png)

![Workflow wf_streaming_pipeline concluído no AWS Glue](docs/assets/07_glue_workflow_pipeline.png)

![Regra de ciclo de vida S3 hibernar_dados_silver](docs/assets/03_s3_lifecycle_hibernacao.png)

![Clusters temáticos em curated_tags no Amazon Athena](docs/assets/11_athena_motor_descoberta.png)

<details>
<summary><strong>Ver todas as 12 evidências do Console AWS (01 a 12)</strong></summary>

| # | Etapa | Recurso AWS | Captura |
| :---: | :--- | :--- | :---: |
| 01 | Camadas S3 | Buckets `streaming-s3-bronze`, `streaming-s3-silver` e `streaming-s3-athena` | [ver](docs/assets/01_s3_buckets_arquitetura.png) |
| 02 | Particionamento Hive | Parquet Snappy em `curated_sessions/year=2009/month=08/day=24/` | [ver](docs/assets/02_s3_silver_hive_partitions.png) |
| 03 | FinOps / Lifecycle | Regra `hibernar_dados_silver` (`>= 128 KB`, 365d IA, 730d Deep Archive) | [ver](docs/assets/03_s3_lifecycle_hibernacao.png) |
| 04 | ETL Visual | Grafo anti-fan-out de `job_streaming_curation` no AWS Glue Studio | [ver](docs/assets/04_glue_studio_etl_canvas.png) |
| 05 | Configuração do Job | Glue 6.0, `G.1X`, 10 workers e `Job bookmark: Enable` | [ver](docs/assets/05_glue_job_details.png) |
| 06 | Métricas de Execução | Execução `Succeeded` em `4m 59s` (`0,8325 DPU Hours`) | [ver](docs/assets/06_glue_job_runs_metrics.png) |
| 07 | Orquestração | Workflow `wf_streaming_pipeline` (6 nós `Completed`) | [ver](docs/assets/07_glue_workflow_pipeline.png) |
| 08 | Crawlers | `streaming-crawler` e `streaming-crawler-silver` (`Succeeded`) | [ver](docs/assets/08_glue_crawlers_status.png) |
| 09 | Data Catalog | Banco `db_streaming_catalog` com 6 tabelas governadas | [ver](docs/assets/09_glue_data_catalog_tables.png) |
| 10 | Athena - Gêneros | Demanda por gênero via `UNNEST` (`3.39 MB`, `4.798 s`) | [ver](docs/assets/10_athena_demanda_genero.png) |
| 11 | Athena - Descoberta | Clusters temáticos em `curated_tags` (`410.34 KB`, `1.473 s`) | [ver](docs/assets/11_athena_motor_descoberta.png) |
| 12 | Athena - Pruning | Evolução temporal `year >= '2005'` (`1.54 MB`, `3.755 s`) | [ver](docs/assets/12_athena_evolucao_temporal_pruning.png) |

</details>

---

## O que eu evoluiria para produção

Em um cenário produtivo com volume contínuo e mais times consumindo as tabelas:

- **Regras reais no AWS Glue Data Quality:** expandir além do `ColumnCount > 0` padrão gerado no Glue Studio (ex.: `RowCount > 0`, `IsComplete "tag"`, `ColumnValues "rating" >= 1` e unicidade em `session_id`).
- **Escrita paralela e SQL limpo:** trocar `coalesce(1)` por `repartition("year", "month", "day")` em volumes maiores e remover `SELECT DISTINCT *` redundante quando houver chave única validada na entrada.
- **Parametrização de ambiente:** receber nomes de bucket, banco e região via `getResolvedOptions` (Glue) e variáveis de ambiente (ingestão), em vez de valores fixos no código.
- **Infraestrutura como código (Terraform ou AWS CDK)** para subir buckets, lifecycle, crawlers, IAM, job e workflow de forma reproduzível entre `dev` e `prod`.
- **Testes automatizados em CI:** validar parsing do `extract_movielens.py` e transformações PySpark anti-fan-out com `pytest` antes do deploy.

---

## Estrutura do repositório

```text
aws-glue-streaming-etl-pipeline/
├── .gitignore
├── README.md
├── data/
│   ├── raw/                     # Amostras locais ignoradas no Git (.gitkeep)
│   └── processed/               # (.gitkeep)
├── docs/
│   └── assets/                  # Capturas do Console AWS (01..12)
├── infra/
│   └── s3-lifecycle-policy.json
├── sql/
│   ├── 01_roi_renovacao_catalogo.sql
│   ├── 02_demanda_por_genero.sql
│   ├── 03_motor_descoberta_tags.sql
│   └── 04_evolucao_temporal_pruning.sql
└── src/
    ├── extract_movielens.py
    └── job_streaming_curation.py
```

---

## Como reproduzir

1. **S3 (`us-east-1`):** crie os buckets `streaming-s3-bronze`, `streaming-s3-silver` e `streaming-s3-athena` e aplique [`infra/s3-lifecycle-policy.json`](infra/s3-lifecycle-policy.json) no bucket Silver.
2. **Ingestão:** baixe os dados via `python src/extract_movielens.py` (origem oficial: [MovieLens `ml-latest-small`](https://grouplens.org/datasets/movielens/)) com credenciais AWS configuradas para popular o Bronze.
3. **Catálogo e Crawlers:** crie o banco `db_streaming_catalog` no Glue Data Catalog e configure `streaming-crawler` (Bronze) e `streaming-crawler-silver` (Silver) com permissões de leitura/escrita no S3.
4. **Job e Workflow:** importe [`src/job_streaming_curation.py`](src/job_streaming_curation.py) no AWS Glue Studio (Glue 6.0, `10x G.1X`, *Job Bookmark* habilitado) e encadeie os nós no workflow `wf_streaming_pipeline`.
5. **Athena:** aponte os resultados para `s3://streaming-s3-athena/results/` e execute os scripts da pasta [`sql/`](sql/).

---

Projeto mantido por Thiago Lopes de Lacerda.
