# Pipeline ETL Serverless na AWS — Arquitetura Medalhão (MovieLens)

Pipeline de Engenharia de Dados 100% serverless na AWS (`us-east-1`) seguindo a arquitetura Medalhão (**Bronze → Silver**) e consumo analítico no **Amazon Athena**. A solução transforma dados reais do ecossistema MovieLens (`100.836` avaliações brutas → `99.466` sessões válidas após filtro de qualidade `rating >= 1`, `9.628` títulos e `3.683` marcações orgânicas) em tabelas governadas, particionadas em formato colunar e calibradas estatisticamente para decisão de negócio.

> Projeto desenvolvido na disciplina **Pipelines ETL com AWS Glue Studio** — Pós-Graduação em Engenharia de Dados (Instituto Infnet).

---

## Problema de Negócio

Plataformas de streaming enfrentam dois gargalos diretos de margem e retenção:

1. **Churn por fadiga de escolha:** dificuldade em recomendar títulos por afinidade temática real além de gêneros amplos.
2. **Ineficiência na renovação de licenças:** decisões de renovação ou descontinuação de catálogo tomadas sem visibilidade consolidada entre volume de audiência e satisfação.

Na origem, os dados chegam fragmentados em múltiplos formatos (`JSON` e `CSV`), sem tipagem forte, sem particionamento e sem governança centralizada — tornando consultas exploratórias lentas, caras e sujeitas a distorções estatísticas.

---

## Arquitetura e Fluxo de Dados

O pipeline opera de ponta a ponta em seis pilares desacoplados:

1. **Ingestão Automatizada para a Camada Bronze ([`src/extract_movielens.py`](src/extract_movielens.py)):**
   - Script Python (`requests` + `boto3`) que baixa o dataset oficial MovieLens, extrai `release_year` dos títulos, converte gêneros em arrays estruturados (`catalog/catalogo_titulos.json` em JSON Lines) e deposita `session/sessions.csv`, `tags/tags.csv` e `links/links.csv` no bucket imutável `streaming-s3-bronze`.
2. **Isolamento Físico de Camadas (Amazon S3):**
   - Três buckets dedicados na região `us-east-1`: `streaming-s3-bronze` (pouso bruto), `streaming-s3-silver` (dados curados) e `streaming-s3-athena` (`s3://streaming-s3-athena/results/`), evitando que crawlers da camada Silver cataloguem arquivos temporários de consulta.
3. **Modelagem Anti-Fan-Out no AWS Glue Studio ([`src/job_streaming_curation.py`](src/job_streaming_curation.py)):**
   - O job PySpark `job_streaming_curation` (AWS Glue 6.0, Spark 4.1, 10 workers `G.1X`, *Job Bookmark* habilitado) integra as 4 fontes em **duas ramificações fato independentes** para evitar produto cartesiano (*fan-out*) entre avaliações e tags:
     - **`curated_sessions`:** integra `catalog + session + links`, desambigua chaves (`links_title_id`), tipa timestamps e aplica filtro de qualidade (`rating >= 1`), preservando `99.466` sessões válidas.
     - **`curated_tags`:** integra `tags + catalog`, remove marcações nulas/vazias, aplica deduplicação e valida integridade via **AWS Glue Data Quality** (`EvaluateDataQuality`), gravando `3.683` tags curadas.
   - A carga completa executou em **`4m 59s`** consumindo **`0,8325 DPU Hours`**.
4. **Armazenamento Colunar e Particionamento Hive:**
   - Ambas as tabelas Silver são gravadas em **Apache Parquet** com compressão **Snappy** e particionamento físico `year/month/day`, habilitando *partition pruning* e leitura seletiva de colunas no Amazon Athena.
5. **Orquestração Ponta a Ponta (AWS Glue Workflows):**
   - O workflow `wf_streaming_pipeline` encadeia 6 nós automatizados: `trg_start_crawler` → `streaming-crawler` → `trg_crawler_to_etl` → `job_streaming_curation` → `trg_etl_to_silver_crawler` → `streaming-crawler-silver`.
6. **Governança Centralizada (AWS Glue Data Catalog):**
   - O banco `db_streaming_catalog` reúne as 6 tabelas governadas: 4 brutas na camada Bronze (`catalog`, `links`, `session`, `tags`) e 2 analíticas em Parquet na camada Silver (`curated_sessions`, `curated_tags`).

![Fluxo Visual do ETL no AWS Glue Studio](docs/assets/04_glue_studio_etl_canvas.png)

> 📄 **Código-fonte do pipeline:** [`src/extract_movielens.py`](src/extract_movielens.py) | [`src/job_streaming_curation.py`](src/job_streaming_curation.py)

---

## Decisões de Engenharia, FinOps e Trade-offs

- **Prevenção contra *Fan-Out* Estatístico:** separar `curated_sessions` e `curated_tags` em tabelas fato independentes impede que filmes com múltiplas tags multipliquem artificialmente suas linhas de avaliação e distorçam médias e contagens.
- **FinOps no Amazon S3 — Regra `hibernar_dados_silver` ([`infra/s3-lifecycle-policy.json`](infra/s3-lifecycle-policy.json)):**
  - Transiciona objetos da camada Silver após **365 dias** para **S3 Standard-IA** e após **730 dias** para **S3 Glacier Deep Archive**.
  - Aplica o filtro mínimo **`ObjectSizeGreaterThan: 131.072 bytes` (128 KB)**, protegendo partições pequenas do dataset amostral (como arquivos diários de poucos KB) contra cobranças mínimas de armazenamento frio e ativando a hibernação automática em escala produtiva.
- **Trade-off de Consolidação (`coalesce(1)` vs. `repartition`):** no volume amostral, `coalesce(1)` antes da escrita garante 1 único arquivo `.snappy.parquet` por partição visitada; em escala produtiva de alto volume, o padrão recomendado é substituir por `repartition("year", "month", "day")` para paralelizar a escrita entre múltiplos executores.
- **Consultas Enxutas no Athena:** graças ao formato Parquet + Snappy e ao particionamento Hive, as consultas analíticas leram entre **`410.34 KB`** e **`3.39 MB`** por execução.

![Regra de Ciclo de Vida no Amazon S3](docs/assets/03_s3_lifecycle_hibernacao.png)

---

## Valor Analítico Entregue e Calibração Estatística

Em vez de adotar cortes arbitrários, a distribuição real de `curated_sessions` foi medida previamente (`mediana = 3`, `P75 = 9` e `P90 = 27` avaliações por título; média global `3.32`), fundamentando quatro frentes analíticas no Amazon Athena:

### 1. Matriz de Renovação de Licenças ([`sql/01_roi_renovacao_catalogo.sql`](sql/01_roi_renovacao_catalogo.sql))
Segmenta títulos acima do `P75` (`>= 9` avaliações) em **Renovar - Carro-Chefe** (`>= 27` sessões e nota `>= 4.0`), **Impulsionar - Joia Oculta** (`9–26` sessões e nota `>= 4.0`), **Manter - Catalogo Base** e **Cortar - Baixa Retencao** (`nota < 3.0`), já integrados a `imdb_id` e `tmdb_id`.

| Título | Ano | Sessões | Nota Média | Ação de Negócio |
| :--- | :---: | :---: | :---: | :--- |
| *The Shawshank Redemption* | 1994 | 317 | 4.43 | `Renovar - Carro-Chefe` |
| *Forrest Gump* | 1994 | 328 | 4.18 | `Renovar - Carro-Chefe` |
| *Pulp Fiction* | 1994 | 305 | 4.22 | `Renovar - Carro-Chefe` |
| *The Matrix* | 1999 | 273 | 4.26 | `Renovar - Carro-Chefe` |
| *Secrets & Lies* | 1996 | 11 | 4.59 | `Impulsionar - Joia Oculta` |
| *The Artist* | 2011 | 10 | 4.40 | `Impulsionar - Joia Oculta` |
| *Batman & Robin* | 1997 | 41 | 2.26 | `Cortar - Baixa Retencao` |
| *Speed 2: Cruise Control* | 1997 | 18 | 1.67 | `Cortar - Baixa Retencao` |

### 2. Demanda Real por Gênero ([`sql/02_demanda_por_genero.sql`](sql/02_demanda_por_genero.sql))
Explode arrays nativos (`CROSS JOIN UNNEST`) diretamente sobre o Parquet, escaneando **`3.39 MB`** para ranquear `19` gêneros (`Drama` lidera com `4.318` títulos, `41.523` sessões e nota média `3.69`).

### 3. Motor de Descoberta Temática ([`sql/03_motor_descoberta_tags.sql`](sql/03_motor_descoberta_tags.sql))
Agrega `curated_tags` filtrando `COUNT(*) >= 5` e `COUNT(DISTINCT user_id) >= 3` para eliminar ruído de usuário único e gerar `25` clusters temáticos editoriais (`atmospheric`, `funny`, `superhero`, `thought-provoking`, `twist ending`) lendo apenas **`410.34 KB`**.

![Motor de Descoberta Temática no Amazon Athena](docs/assets/11_athena_motor_descoberta.png)

### 4. Evolução Temporal com *Partition Pruning* ([`sql/04_evolucao_temporal_pruning.sql`](sql/04_evolucao_temporal_pruning.sql))
Aplica filtro direto na partição física (`WHERE year >= '2005'`) para acompanhar usuários ativos, volume de sessões e nota média anual ao longo de `14` anos (`2005–2018`), varrendo apenas **`1.54 MB`**.

![Evolução Temporal com Partition Pruning no Amazon Athena](docs/assets/12_athena_evolucao_temporal_pruning.png)

---

## Evidências de Execução (`docs/assets/`)

| # | Etapa | Recurso AWS | Evidência Visual |
| :---: | :--- | :--- | :--- |
| 01 | **Camadas S3** | Buckets `streaming-s3-bronze`, `streaming-s3-silver` e `streaming-s3-athena` | [Ver captura](docs/assets/01_s3_buckets_arquitetura.png) |
| 02 | **Particionamento Hive** | Parquet Snappy em `curated_sessions/year=2009/month=08/day=24/` | [Ver captura](docs/assets/02_s3_silver_hive_partitions.png) |
| 03 | **FinOps / Lifecycle** | Regra `hibernar_dados_silver` (`>= 128 KB`, 365d IA, 730d Deep Archive) | [Ver captura](docs/assets/03_s3_lifecycle_hibernacao.png) |
| 04 | **ETL Visual** | Grafo anti-fan-out de `job_streaming_curation` no AWS Glue Studio | [Ver captura](docs/assets/04_glue_studio_etl_canvas.png) |
| 05 | **Configuração do Job** | Glue 6.0, `G.1X`, 10 workers e `Job bookmark: Enable` | [Ver captura](docs/assets/05_glue_job_details.png) |
| 06 | **Métricas de Execução** | Execução `Succeeded` em `4m 59s` (`0,8325 DPU Hours`) | [Ver captura](docs/assets/06_glue_job_runs_metrics.png) |
| 07 | **Orquestração** | Workflow `wf_streaming_pipeline` (6 nós `Completed`) | [Ver captura](docs/assets/07_glue_workflow_pipeline.png) |
| 08 | **Crawlers** | `streaming-crawler` e `streaming-crawler-silver` (`Succeeded`) | [Ver captura](docs/assets/08_glue_crawlers_status.png) |
| 09 | **Data Catalog** | Banco `db_streaming_catalog` com 6 tabelas governadas | [Ver captura](docs/assets/09_glue_data_catalog_tables.png) |
| 10 | **Athena — Gêneros** | Demanda por gênero via `UNNEST` (`3.39 MB` verificados) | [Ver captura](docs/assets/10_athena_demanda_genero.png) |
| 11 | **Athena — Descoberta** | Clusters temáticos em `curated_tags` (`410.34 KB` verificados) | [Ver captura](docs/assets/11_athena_motor_descoberta.png) |
| 12 | **Athena — Pruning** | Evolução temporal `year >= '2005'` (`1.54 MB` verificados) | [Ver captura](docs/assets/12_athena_evolucao_temporal_pruning.png) |

---

## Estrutura do Repositório

```text
aws-glue-streaming-etl-pipeline/
├── .gitignore
├── README.md
├── data/
│   ├── raw/
│   └── processed/
├── docs/
│   └── assets/
│       ├── 01_s3_buckets_arquitetura.png
│       ├── 02_s3_silver_hive_partitions.png
│       ├── 03_s3_lifecycle_hibernacao.png
│       ├── 04_glue_studio_etl_canvas.png
│       ├── 05_glue_job_details.png
│       ├── 06_glue_job_runs_metrics.png
│       ├── 07_glue_workflow_pipeline.png
│       ├── 08_glue_crawlers_status.png
│       ├── 09_glue_data_catalog_tables.png
│       ├── 10_athena_demanda_genero.png
│       ├── 11_athena_motor_descoberta.png
│       └── 12_athena_evolucao_temporal_pruning.png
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

## Como Reproduzir

1. **Provisionar os buckets no Amazon S3 (`us-east-1`):** crie `streaming-s3-bronze`, `streaming-s3-silver` e `streaming-s3-athena` e aplique [`infra/s3-lifecycle-policy.json`](infra/s3-lifecycle-policy.json) ao bucket Silver.
2. **Ingerir o dataset MovieLens:** execute `python src/extract_movielens.py` com credenciais AWS configuradas para popular a camada Bronze.
3. **Configurar IAM e Catálogo:** crie o banco `db_streaming_catalog` no AWS Glue Data Catalog e configure os crawlers `streaming-crawler` (Bronze) e `streaming-crawler-silver` (Silver) com permissão de leitura/escrita no S3.
4. **Implantar Job e Workflow:** importe [`src/job_streaming_curation.py`](src/job_streaming_curation.py) no AWS Glue Studio (Glue 6.0, 10 workers `G.1X`, *Job Bookmark* habilitado) e encadeie o fluxo completo no workflow `wf_streaming_pipeline`.
5. **Executar Análises no Amazon Athena:** configure o destino de resultados para `s3://streaming-s3-athena/results/` e execute os scripts da pasta [`sql/`](sql/).
