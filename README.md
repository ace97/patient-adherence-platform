# Real-Time Patient Adherence & Engagement Platform

A production-grade pharma data lakehouse that ingests pharmacy refill events in real time, computes industry-standard adherence metrics (PDC), and surfaces patient risk segments to commercial and medical-affairs teams.

Built on Azure Databricks with the Medallion Architecture, governed by Unity Catalog, provisioned end-to-end with Terraform, and deployed via Databricks Asset Bundles.

> This project simulates the data plumbing behind a typical pharma commercial-analytics use case: identifying patients at risk of non-adherence so the right intervention (HCP outreach, copay support, adherence program enrollment) can happen before the patient drops off therapy.

---

## Architecture

The platform implements a Medallion Architecture with both streaming and batch ingestion paths:

```
[Synthetic Generator]
        │  kafka-python → pharmacy.refills topic
        ▼
[Azure Event Hubs]  ←— Kafka-compatible endpoint (port 9093, SASL_SSL)
        │              Local Docker Kafka used in development (port 9092, PLAINTEXT)
        ▼
[Bronze]  raw, append-only Delta tables
  • pharmacy_refills — full Kafka envelope + parsed JSON payload
  • Explicit schema contract; schema_version field for evolution
  • Partitioned by event_date
        │
        ▼
[Silver]  deduplicated, quality-checked, dimension-enriched
  • fact_refills — watermarked (15 min), deduped on event_id
  • Broadcast joins to dim_patient (SCD-2) and dim_drug
  • refill_status derived: on_time | late_refill | new_rx
  • Failed DQ rows quarantined (not dropped from Bronze)
        │
        ▼
[Gold]  analytics-ready outputs
  • patient_adherence_scores — rolling 90-day PDC per patient/therapy area
    Segments: adherent (≥0.80) | at_risk (0.60–0.79) | non_adherent (<0.60)
  • patient_features_60d — feature table for ML training
        │
        ▼
[ML]  logistic regression risk model
  • Predicts 30-day non-adherence risk
  • Tracked in MLflow, registered to Unity Catalog as adherence_{env}.ml.adherence_risk_model
        │
        ▼
[Power BI / Genie AI/BI dashboards]
```

**Batch path (reference data).** Azure Data Factory orchestrates scheduled loads of patient demographics, drug catalog, and HCP master into Silver as SCD Type 2 dimension tables. A `seed_dim_tables` notebook seeds these dimensions in dev when ADF is not running.

---

## Tech Stack

| Layer | Technology |
|---|---|
| **Streaming ingestion** | Apache Kafka (local Docker) / Azure Event Hubs (cloud, Kafka-compatible) |
| **Batch ingestion** | Azure Data Factory (ARM templates in `pipelines/adf/`) |
| **Compute & processing** | Databricks (PySpark Structured Streaming, Spark SQL) |
| **Storage** | Azure Data Lake Storage Gen2 + Delta Lake |
| **Governance** | Unity Catalog (lineage, row-level security, column masking) |
| **Orchestration** | Databricks Asset Bundles (`databricks.yml`) + Azure Data Factory |
| **ML / MLOps** | MLflow, Databricks Model Serving |
| **Data quality** | Structured Streaming filter-to-quarantine pattern |
| **Serving** | Databricks SQL Serverless |
| **BI** | Power BI, Genie AI/BI (roadmap) |
| **Infrastructure as Code** | Terraform 1.5+ (`azurerm ~3.90`, `databricks ~1.36`) |
| **CI/CD** | GitHub Actions |
| **Secrets** | Azure Key Vault + Databricks secret scope `adherence-{env}` |

---

## Repository Structure

```
patient-adherence-platform/
├── .github/
│   └── workflows/
│       └── ci.yml                          # Lint → test → Terraform validate → Databricks deploy
├── config/
│   └── pipeline_config.yaml                # Per-env settings (dev/prod)
├── data_generator/
│   ├── Dockerfile
│   ├── generate_events.py                  # Faker + kafka-python publisher (5 000 patients, 3 topics)
│   └── requirements.txt
├── docker/
│   └── docker-compose.yml                  # Zookeeper + Kafka + Kafka UI + event-generator
├── docs/
│   └── architecture/
│       └── architecture.svg
├── infrastructure/
│   └── terraform/
│       ├── modules/
│       │   ├── storage/                    # ADLS Gen2 account + containers (bronze/silver/gold/checkpoints/landing/unity-catalog)
│       │   ├── event_hubs/                 # Standard namespace + 3 Event Hubs + send/listen SAS rule
│       │   └── databricks/                 # Premium workspace
│       └── environments/
│           ├── dev/
│           │   ├── main.tf                 # Resource group, modules, Key Vault, outputs
│           │   ├── terraform.tfvars        # Subscription/tenant/env/location/project values
│           │   └── backend.conf            # Azure Storage backend config (gitignored in practice)
│           └── prod/                       # Placeholder — mirrors dev structure
├── notebooks/
│   ├── bronze/
│   │   └── 01_pharmacy_refills_streaming.py  # Reads pharmacy.refills → bronze.pharmacy_refills
│   ├── silver/
│   │   └── 02_fact_refills.py              # Dedup + watermark + DQ + dim joins → silver.fact_refills
│   ├── gold/
│   │   └── 03_patient_adherence_scores.py  # PDC + features_60d → gold.*
│   ├── ml/
│   │   └── 04_train_adherence_risk_model.py # Logistic regression → Unity Catalog model registry
│   └── utils/
│       └── unity_catalog_setup.py          # One-time admin setup: catalog + schemas + grants
├── pipelines/
│   └── adf/                                # ARM templates for ADF reference-data pipelines
├── src/
│   ├── transformations/
│   │   └── refills.py                      # Pure functions: classify_refill_status, compute_pdc
│   ├── quality/
│   │   └── __init__.py
│   └── utils/
│       └── __init__.py
├── tests/
│   └── unit/
│       └── test_refill_transformations.py  # pytest against local SparkSession (no Databricks needed)
├── databricks.yml                          # Databricks Asset Bundle: dev + prod targets, 2 job clusters, 5 tasks
├── requirements-dev.txt                    # pytest, pyspark, delta-spark, ruff, mypy, PyYAML
└── README.md
```

---

## Quick Start (Local Development)

### Prerequisites

| Tool | Version | Purpose |
|------|---------|---------|
| Docker Desktop | Latest | Runs Kafka + Kafka UI |
| Python | 3.10+ | Data generator + tests |
| Databricks workspace | Community Edition OK | Runs the notebooks |

### 1 — Start the local Kafka stack

```bash
cd docker
docker compose up -d zookeeper kafka kafka-ui
```

Kafka UI is available at <http://localhost:8080>. Wait ~15 seconds for the broker to be healthy before publishing.

### 2 — Run the synthetic event generator

```bash
cd data_generator
pip install -r requirements.txt
python generate_events.py --rate 50 --duration 600
```

The generator publishes ~50 events/sec to three topics:

| Topic | Share | Key fields |
|-------|-------|-----------|
| `pharmacy.refills` | 50 % | `event_id`, `patient_id`, `ndc`, `days_supply`, `copay_usd` |
| `patient.app_events` | 35 % | `event_type` (login/dose_logged/missed_dose/…) |
| `hcp.engagements` | 15 % | `hcp_id`, `interaction_type` (call/sample_drop/email_open/…) |

75 % of refills are on-time; 25 % carry a 3–30 day gap to seed the at-risk cohort. 5 % of events arrive up to 30 minutes late to exercise Silver watermarking.

Alternatively, run the whole stack containerised:

```bash
docker compose up -d   # starts all four services including the generator
```

### 3 — Run the unit tests

```bash
pip install -r requirements-dev.txt
pytest tests/unit -v
```

Expected output (no Databricks connection required — uses a local SparkSession):

```
test_classify_refill_status_on_time     PASSED
test_classify_refill_status_late        PASSED
test_classify_refill_status_new_rx      PASSED
test_compute_pdc_perfect_adherence      PASSED
test_compute_pdc_non_adherent           PASSED
5 passed
```

### 4 — Run notebooks in Databricks

**Option A — Databricks Community Edition**

1. Import notebooks via **Workspace → Import**.
2. Create a cluster running **Databricks Runtime 13.3 LTS** (Spark 3.4, Python 3.10).
3. Install the Kafka connector on the cluster: `com.microsoft.azure:azure-eventhubs-spark_2.12:2.3.22`.
4. Run `notebooks/utils/unity_catalog_setup.py` once as admin to create the catalog and schemas.
5. Set the `kafka_bootstrap` widget to `host.docker.internal:9092` and run notebooks in order:
   ```
   01_pharmacy_refills_streaming.py  →  adherence_dev.bronze.pharmacy_refills
   02_fact_refills.py                →  adherence_dev.silver.fact_refills
   03_patient_adherence_scores.py    →  adherence_dev.gold.patient_adherence_scores
                                        adherence_dev.gold.patient_features_60d
   04_train_adherence_risk_model.py  →  adherence_dev.ml.adherence_risk_model
   ```

**Option B — Full Azure deployment** — see the section below.

---

## Deploying to Azure

### Prerequisites

* Azure subscription with Contributor access
* [Terraform](https://developer.hashicorp.com/terraform/install) >= 1.5
* [Azure CLI](https://learn.microsoft.com/en-us/cli/azure/install-azure-cli) logged in (`az login`)
* [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html) (`pip install databricks-cli`)

### Step 1 — Service principal for Terraform

```bash
az ad sp create-for-rbac \
  --name "sp-terraform-adherence" \
  --role "Contributor" \
  --scopes "/subscriptions/<SUBSCRIPTION_ID>"
```

Export the output as environment variables (PowerShell):

```powershell
$env:ARM_CLIENT_ID       = "<appId>"
$env:ARM_CLIENT_SECRET   = "<password>"
$env:ARM_TENANT_ID       = "<tenant>"
$env:ARM_SUBSCRIPTION_ID = "<subscriptionId>"
```

### Step 2 — Terraform state backend

```bash
az group create --name rg-terraform-state --location canadacentral
az storage account create --name tfstateadherence --resource-group rg-terraform-state \
  --location canadacentral --sku Standard_LRS --kind StorageV2
az storage container create --name tfstate --account-name tfstateadherence
```

### Step 3 — Provision infrastructure

```bash
cd infrastructure/terraform/environments/dev
terraform init -backend-config="backend.conf"
terraform plan -out=tfplan
terraform apply tfplan
```

Note the outputs — you'll need them in the next steps:

```bash
terraform output databricks_workspace_url   # → DATABRICKS_HOST
terraform output event_hubs_namespace       # → <namespace>.servicebus.windows.net:9093
terraform output storage_account            # → storage account name for Unity Catalog setup
```

This creates:

| Resource | Name |
|---|---|
| Resource group | `rg-adherence-dev` |
| ADLS Gen2 storage | `adherencedev` (containers: bronze, silver, gold, checkpoints, landing, unity-catalog) |
| Event Hubs namespace | `adherence-dev-ns` (Standard tier, 3 Event Hubs, send+listen SAS rule) |
| Databricks workspace | `dbw-adherence-dev` (Premium SKU — required for Unity Catalog) |
| Key Vault | `kv-adherence-dev` |

### Step 4 — Store secrets in Key Vault

```bash
# Event Hubs connection string
EH_CONN=$(az eventhubs namespace authorization-rule keys list \
  --resource-group rg-adherence-dev \
  --namespace-name adherence-dev-ns \
  --name send-listen \
  --query primaryConnectionString -o tsv)

# ADLS storage account key
ADLS_KEY=$(az storage account keys list \
  --resource-group rg-adherence-dev \
  --account-name adherencedev \
  --query "[0].value" -o tsv)

az keyvault secret set --vault-name kv-adherence-dev --name eventhubs-connection-string --value "$EH_CONN"
az keyvault secret set --vault-name kv-adherence-dev --name storage-account-key --value "$ADLS_KEY"
```

Create a Key Vault-backed Databricks secret scope (secrets are referenced in notebooks as `{{secrets/adherence-dev/<key>}}`):

```bash
databricks secrets create-scope \
  --scope adherence-dev \
  --scope-backend-type AZURE_KEYVAULT \
  --resource-id "$(az keyvault show --name kv-adherence-dev --query id -o tsv)" \
  --dns-name "https://kv-adherence-dev.vault.azure.net/"
```

### Step 5 — Unity Catalog setup

In your Databricks workspace, import and run `notebooks/utils/unity_catalog_setup.py` as an account admin. Supply:

- `env` = `dev`
- `storage_account` = value from `terraform output storage_account`
- `catalog` = your catalog name (e.g. the workspace-prefixed name shown in Catalog Explorer)

This creates the `bronze`, `silver`, `gold`, and `ml` schemas and grants read/write permissions to the `data_engineers` and `data_scientists` groups.

### Step 6 — Deploy notebooks and run the pipeline

```powershell
# From the project root (where databricks.yml lives)
$env:DATABRICKS_HOST  = $(terraform -chdir=infrastructure/terraform/environments/dev output -raw databricks_workspace_url)
$env:DATABRICKS_TOKEN = "<your-PAT>"

# Fill in the placeholder values in databricks.yml:
#   <YOUR_DEV_STORAGE_ACCOUNT>   → value from: terraform output storage_account
#   <YOUR_DEV_CATALOG_NAME>      → your Unity Catalog catalog name
#   <YOUR_EVENTHUB_NAMESPACE>    → value from: terraform output event_hubs_namespace

databricks bundle deploy --target dev
databricks bundle run patient_adherence_pipeline --target dev
```

The pipeline runs five tasks in order:

```
seed_dim_tables
    └─→ bronze_pharmacy_refills
            └─→ silver_fact_refills
                    └─→ gold_adherence_scores
                            └─→ ml_train_risk_model
```

### Step 7 — Point the generator at Event Hubs

```bash
python data_generator/generate_events.py \
    --bootstrap-servers <namespace>.servicebus.windows.net:9093 \
    --security-protocol SASL_SSL \
    --sasl-mechanism PLAIN \
    --sasl-username '$ConnectionString' \
    --sasl-password "$EH_CONN" \
    --rate 100
```

The Bronze notebook auto-detects Event Hubs vs local Kafka by checking whether the bootstrap server contains `.servicebus.windows.net`. No code change is needed.

### Step 8 — GitHub Actions CI/CD

Add these secrets to your GitHub repository (**Settings → Secrets and variables → Actions**):

| Secret | Value |
|--------|-------|
| `DATABRICKS_HOST` | Workspace URL from `terraform output` |
| `DATABRICKS_TOKEN` | Personal access token |
| `ARM_CLIENT_ID` | Service principal appId |
| `ARM_CLIENT_SECRET` | Service principal password |
| `ARM_TENANT_ID` | Tenant ID |
| `ARM_SUBSCRIPTION_ID` | Subscription ID |

On every push to `main`, CI will lint, test, validate Terraform, and run `databricks bundle deploy --target prod`.

---

## Verify End-to-End

Run these in Databricks SQL after each layer completes:

```sql
-- Bronze
SELECT COUNT(*), MAX(bronze_ingest_ts) FROM adherence_dev.bronze.pharmacy_refills;

-- Silver (check refill_status distribution)
SELECT refill_status, COUNT(*) AS n
FROM adherence_dev.silver.fact_refills
GROUP BY refill_status;

-- Gold (adherence segment breakdown)
SELECT risk_segment, COUNT(*) AS patients, ROUND(AVG(pdc_score), 3) AS avg_pdc
FROM adherence_dev.gold.patient_adherence_scores
GROUP BY risk_segment;

-- ML model registered
SELECT * FROM adherence_dev.ml.adherence_risk_model;
```

---

## Key Engineering Decisions

**Why dedup at Silver, not Bronze?** Bronze must be lossless — it's the source of truth for replay. If dedup logic has a bug, you can fix it and reprocess from Bronze. Doing it at Bronze means bad dedup logic permanently destroys events.

**Why watermarking?** `withWatermark("event_ts", "15 minutes")` tells the Spark streaming engine to drop late-arriving state after 15 minutes, keeping the dedup hash map bounded. Without it, state grows indefinitely and the job eventually OOMs.

**Why broadcast joins for dimensions?** Dimension tables (dim_patient, dim_drug) are small relative to the fact stream. Broadcasting them avoids a shuffle, which would otherwise break streaming semantics.

**Why two job clusters (`main` and `ml`)?** The ML runtime (`13.3.x-cpu-ml-scala2.12`) includes pre-installed ML libraries (scikit-learn, MLflow, XGBoost). Running ML training on it avoids installing packages at job start. The main cluster uses the leaner general-purpose runtime for streaming tasks.

**Why Unity Catalog over Hive metastore?** Lineage, fine-grained access control (row-level security, column masking), and a single namespace across workspaces. For healthcare data with multi-tenant consumption, this is non-negotiable.

**Why MLflow even for a simple model?** The MLOps discipline matters more than the algorithm. Tracked experiments, versioned artifacts, and a registered model give you a production path that scales when the model gets sophisticated. A model no one can audit is a model no one will trust.

**Why Key Vault-backed secret scope?** Secrets never appear in notebook output, logs, or git history. Azure manages rotation. The Bronze notebook fetches `eventhubs-connection-string` at runtime — the same code works locally (scope not hit if bootstrap is `kafka:29092`) and in Azure (scope hit when bootstrap contains `.servicebus.windows.net`).

---

## Roadmap

| Component | Status |
|-----------|--------|
| Bronze streaming — pharmacy refills | ✅ Done |
| Silver fact_refills + data quality | ✅ Done |
| Gold PDC scoring + patient_features_60d | ✅ Done |
| ML risk model (training + UC registration) | ✅ Done |
| Terraform modules (storage, event_hubs, databricks) | ✅ Done |
| Key Vault + secret scope wiring | ✅ Done |
| Databricks Asset Bundle (`databricks.yml`) | ✅ Done |
| Unity Catalog setup notebook | ✅ Done |
| CI/CD (GitHub Actions) | ✅ Done |
| Bronze streaming — app_events + hcp_engagements | 🔲 In scope |
| Silver dim_patient (SCD-2) + dim_drug notebooks | 🔲 In scope |
| Gold refill gap detection + patient engagement 360 | 🔲 In scope |
| Prod Terraform environment | 🔲 In scope |
| Genie AI/BI dashboard on Gold | 🔲 Roadmap |
| FastAPI scoring endpoint (Databricks Model Serving) | 🔲 Roadmap |
| Column-level encryption + dynamic data masking | 🔲 Roadmap |
| Debezium CDC stream from EHR Postgres | 🔲 Roadmap |

---

## License

MIT. This is a portfolio / learning project. Drug names and event schemas are illustrative; no real PHI is used.
