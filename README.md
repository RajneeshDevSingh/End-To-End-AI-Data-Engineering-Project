# Zomato End-to-End AI Data Engineering Pipeline

A batch data pipeline for food-delivery data, modelled on Zomato. Raw CSV files are stored in **AWS S3** and loaded into **Snowflake** through a storage integration and an external stage. **dbt** transforms the data into a star schema and business marts. **Apache Airflow** (Docker) runs everything on a daily schedule.

On top of the warehouse sits an **AI layer** that turns raw data into answers:
- an LLM reads every customer review and labels its sentiment, topic and key issue
- business users can ask questions in plain English and get SQL results back
- a RAG chatbot answers questions using real customer reviews

## Architecture

```
┌──────────┐   storage     ┌──────────────────────── Snowflake (ZOMATO) ─────────────────────────┐
│  AWS S3  │  integration  │                                                                     │
│  bucket  │ ────────────► │  External stage ──COPY INTO──► RAW ──dbt──► STAGING ──dbt──► MARTS  │
│ (CSVs)   │   (IAM role)  │  ZOMATO_RAW_STAGE              tables       (views)         (tables)│
└──────────┘               │                                 │                             │    │
                           │                                 ▼                             │    │
                           │                        AI.REVIEW_ENRICHED ◄── OpenAI LLM      │    │
                           └─────────────────────────────────────────────────────────────────┼───┘
                                                                                             ▼
                                                     Streamlit apps: Text-to-SQL · RAG review chat

              Orchestrated daily by Apache Airflow (zomato_batch DAG, running in Docker)
```

## Tech stack

| Layer          | Tools                                                     |
|----------------|-----------------------------------------------------------|
| Data lake      | AWS S3 (raw CSV landing zone)                             |
| Ingestion      | Snowflake storage integration + external stage, `COPY INTO` |
| Warehouse      | Snowflake                                                 |
| Transformation | dbt-core + dbt-snowflake                                  |
| Orchestration  | Apache Airflow 3 (Docker Compose, Postgres metadata DB)   |
| AI / LLM       | OpenAI `gpt-4o-mini` (chat), `text-embedding-3-small` (embeddings) |
| Apps           | Streamlit                                                 |
| Python tooling | uv, Python 3.14                                           |

## Project structure

```
project1/
├── data/                  # Local copies of the source CSVs (git-ignored: >2 GB, stored in S3)
├── zomato_dbt/            # dbt project
│   ├── models/staging/    # stg_* views: cleaning & typing of RAW tables
│   ├── models/marts/      # dims, facts and business marts
│   ├── macros/            # generate_schema_name override
│   └── profiles.yaml      # Snowflake connection (reads env vars)
├── airflow/               # Airflow in Docker
│   ├── dags/zomato_batch.py
│   ├── Dockerfile         # Airflow + Snowflake provider + dbt venv + openai
│   ├── docker-compose.yaml
│   └── .env.example
├── ai/                    # AI layer
│   ├── enrich_reviews.py  # LLM sentiment/topic labelling of reviews
│   ├── text_to_sql.py     # Streamlit: ask questions in English → SQL → results
│   ├── rag_chat.py        # Streamlit: chat with customer reviews (embeddings + RAG)
│   └── .env.example
└── pyproject.toml
```

## Ingestion: AWS S3 → Snowflake

The source CSVs live in an S3 bucket with one folder per table:

```
s3://<your-bucket>/zomato/
├── restaurants/   ├── users/    ├── food/    ├── menu/
├── orders/        ├── order_items/          └── reviews/
```

Snowflake reads the bucket through a **storage integration**. The integration uses an AWS IAM role, so no AWS access keys are stored in Snowflake or in this repo. An **external stage** (`ZOMATO.RAW.ZOMATO_RAW_STAGE`) points at the bucket, and Airflow runs `COPY INTO` from each folder into the matching RAW table. `COPY INTO` remembers which files it has already loaded, so each daily run picks up only new files.

Example setup (replace the placeholders with your own values):

```sql
-- 1. Storage integration (trusts an IAM role that can read the bucket)
CREATE STORAGE INTEGRATION zomato_s3_int
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = 'S3'
  ENABLED = TRUE
  STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::<account-id>:role/<snowflake-s3-role>'
  STORAGE_ALLOWED_LOCATIONS = ('s3://<your-bucket>/zomato/');

-- Copy STORAGE_AWS_IAM_USER_ARN and STORAGE_AWS_EXTERNAL_ID from the output
-- into the IAM role's trust policy in AWS.
DESC INTEGRATION zomato_s3_int;

-- 2. File format + external stage
CREATE FILE FORMAT ZOMATO.RAW.CSV_FORMAT
  TYPE = CSV SKIP_HEADER = 1 FIELD_OPTIONALLY_ENCLOSED_BY = '"';

CREATE STAGE ZOMATO.RAW.ZOMATO_RAW_STAGE
  URL = 's3://<your-bucket>/zomato/'
  STORAGE_INTEGRATION = zomato_s3_int
  FILE_FORMAT = ZOMATO.RAW.CSV_FORMAT;

-- 3. Check that Snowflake can see the files
LIST @ZOMATO.RAW.ZOMATO_RAW_STAGE;
```

## Data model (dbt)

**Staging** (`ZOMATO.STAGING`, views): `stg_restaurants`, `stg_users`, `stg_food`, `stg_menu`, `stg_orders`, `stg_order_items`, `stg_reviews`

**Marts** (`ZOMATO.MARTS`, tables):

| Model                          | Description                                          |
|--------------------------------|------------------------------------------------------|
| `dim_customer`                 | Customers with age segment, gender, city             |
| `dim_restaurants`              | Restaurants with city, cuisine, rating, cost for two |
| `dim_food`                     | Food items                                           |
| `dim_date`                     | Calendar dimension                                   |
| `fct_orders`                   | One row per order: amounts, status, delivery time    |
| `fact_order_items`             | One row per order line item                          |
| `mart_daily_city_revenune`     | Daily orders, GMV, AOV, cancel rate by city          |
| `mart_restaurant_performance`  | Orders, revenue, rating, cancel rate per restaurant  |
| `mart_delivery_sla`            | p50 delivery time and late rate by city and hour     |

Data quality tests are defined in `_staging.yaml` and `_marts.yaml` and run with `dbt build`.

## Airflow DAG: `zomato_batch` (daily)

1. **reload_raw**: `COPY INTO` from the S3 external stage into the RAW tables. Dimension tables (restaurants, users, food, menu) skip bad rows (`ON_ERROR = 'CONTINUE'`). Fact tables (orders, order_items, reviews) fail on any bad row, so broken data never reaches the marts.
2. **dbt_build_core**: builds and tests the staging and mart models.
3. **enrich_reviews**: classifies new reviews with the LLM and writes the results to `ZOMATO.AI.REVIEW_ENRICHED`.
4. **dbt_build_ai**: builds and tests dbt models tagged `ai`. No models carry this tag yet, so this step is a placeholder for AI-based models built on the enriched reviews.

## AI layer

A food-delivery platform collects thousands of free-text reviews and plenty of numbers, but most people can't read every review or write SQL. The AI layer covers three common needs:

| Need | Feature | AI technique |
|------|---------|--------------|
| "What are customers complaining about?" (structured, at scale) | Review enrichment | LLM classification with JSON output |
| "Show me the top cities by GMV" (no SQL knowledge) | Text-to-SQL | LLM code generation over a known schema |
| "Why are people unhappy with delivery in Pune?" (open questions) | RAG review chat | Embeddings + semantic search + grounded answering |

### 1. Review enrichment: turning free text into data (`ai/enrich_reviews.py`)

Runs inside the Airflow DAG after the core dbt models are built.

- **Input:** reviews from `ZOMATO.RAW.REVIEWS` that have not been enriched yet (`REVIEW_ID NOT IN ZOMATO.AI.REVIEW_ENRICHED`). Each run is **incremental**, so no review is sent to the LLM twice and no money is spent twice.
- **Prompt:** a system prompt tells `gpt-4o-mini` to return, for each review:
  - `sentiment_label`: positive, negative or neutral
  - `sentiment_score`: a number from -1.0 to 1.0
  - `topic`: one of food quality, delivery, pricing, service, packaging, other
  - `key_issue`: the main problem in 6 words or fewer, or null
- **Reliable output:** `temperature=0` and `response_format={"type": "json_object"}` make the answers consistent and machine-readable. A review that fails to parse is logged and skipped, so one bad answer doesn't stop the run.
- **Output:** rows are bulk-inserted into `ZOMATO.AI.REVIEW_ENRICHED` along with the model name and a timestamp, so you can audit which model labelled which review.
- **Cost control:** `SAMPLE_N` limits how many reviews are processed per run (5 by default for demos). Raise it for full backfills.

The result is a structured table you can join to `fct_orders` and `dim_restaurants` for analysis such as "negative delivery reviews by city" or "restaurants with the most packaging complaints".

### 2. Text-to-SQL: ask the warehouse in English (`ai/text_to_sql.py`)

A Streamlit app for non-technical users.

1. The user types a question, e.g. *"Cancel rate by payment method"*.
2. The LLM gets a **schema description** of the mart tables, plus a hint to prefer the pre-aggregated `MART_*` tables. It returns one Snowflake `SELECT` as JSON.
3. **Guardrails** run before anything executes:
   - the query must start with `SELECT` or `WITH`
   - it is rejected if it contains `drop`, `delete`, `truncate`, `alter`, `update`, `insert`, `create`, `replace`, `grant` or `revoke`
   - the prompt asks for a `LIMIT` of 100 or less
4. The SQL runs against `ZOMATO.MARTS`. The app shows the generated SQL (for transparency), the result table, and a bar chart when the result has one label column and one numeric column.

### 3. RAG review chat: answers grounded in real reviews (`ai/rag_chat.py`)

A Retrieval-Augmented Generation (RAG) chatbot over customer reviews.

1. **Load:** samples 500 reviews (with city and rating) from `ZOMATO.STAGING.STG_REVIEWS`.
2. **Embed:** each review is turned into a vector with `text-embedding-3-small`. The vectors are cached in a local parquet file, so later runs don't pay for embeddings again.
3. **Retrieve:** the user's question is embedded the same way, and the 5 most similar reviews are found with **cosine similarity**.
4. **Generate:** `gpt-4o-mini` answers using **only** those reviews. The system prompt tells it to say so when the reviews don't cover the question, which reduces made-up answers.
5. **Explain:** the reviews used for each answer are shown in an expandable table, so users can check the source.

### AI design choices
- **Small, cheap model** (`gpt-4o-mini`) for classification and SQL. These tasks are narrow and well-prompted, so a large model isn't needed.
- **Structured outputs** (JSON mode) wherever the result goes into code or a database.
- **Incremental processing and caching** to keep API costs predictable.
- **Humans can check the results:** the generated SQL, the source reviews and the model name are always visible or stored.
- **AI results live in the warehouse** (`ZOMATO.AI` schema), so they can be modelled, tested and joined like any other data.

### Limitations and next steps
- The Text-to-SQL keyword filter is a simple substring check: it can block valid queries (e.g. a column named `created_at`) and is not a full security boundary. Use a **read-only Snowflake role** for the app.
- The RAG embeddings are stored in memory and in a local parquet file. For larger data, store them in Snowflake (`VECTOR` type with `VECTOR_COSINE_SIMILARITY`) or a vector database.
- Planned: dbt models tagged `ai` (e.g. a restaurant sentiment mart) on top of `REVIEW_ENRICHED`, plus tests on the label values.
- Possible upgrade: switch from external API calls to Snowflake Cortex functions so data never leaves the warehouse.

## Getting started

### 1. Prerequisites
- An AWS account with an S3 bucket holding the CSVs in per-table folders (see [Ingestion](#ingestion-aws-s3--snowflake))
- A Snowflake account with a `ZOMATO` database, a `ZOMATO_WH` warehouse, a `DBT_ROLE` role, the RAW tables, and the storage integration and external stage described above
- An OpenAI API key
- Docker Desktop (for Airflow), Python 3.14 and [uv](https://docs.astral.sh/uv/)

### 2. Configure credentials
Credentials are read from environment variables and are **never committed**:

```bash
cp ai/.env.example ai/.env
cp airflow/.env.example airflow/.env
# then edit both files with your own Snowflake and OpenAI values
```

dbt's `profiles.yaml` reads `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER` and `SNOWFLAKE_PASSWORD` from the environment. To run dbt locally, export these variables in your shell first.

### 3. Run dbt locally
```bash
uv sync
cd zomato_dbt
uv run dbt build --profiles-dir .
```

### 4. Run Airflow
```bash
cd airflow
docker compose up -d --build
```
Open http://localhost:8080 (local default login `admin` / `admin`) and trigger the `zomato_batch` DAG.

### 5. Run the AI apps
```bash
pip install streamlit openai "snowflake-connector-python[pandas]" python-dotenv pandas numpy pyarrow
cd ai
streamlit run text_to_sql.py   # Ask questions in English
streamlit run rag_chat.py      # Chat with reviews
```

## Security notes
- `.env` files, logs and local caches are git-ignored. Only `.env.example` templates are committed.
- S3 access uses a Snowflake storage integration with an IAM role. No AWS access keys are stored anywhere in the project.
- The Text-to-SQL app runs only `SELECT`/`WITH` queries and rejects modifying keywords. For production, also give the app a read-only Snowflake role.
- The Airflow `admin/admin` and Postgres `airflow/airflow` credentials in `docker-compose.yaml` are local development defaults. Change them before any shared deployment.
