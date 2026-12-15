# AML Transaction Risk Monitoring Pipeline

An analytics engineering project that ingests a live transaction feed, models it in dbt, applies rule based AML detection logic, and **validates the detection rules against fraud labels**.

**Stack:** Python (FastAPI generator, dlt) · BigQuery · dbt Fusion · Airflow · Looker Studio · GitHub Actions (CI) · sqlfluff

## Headline result

On 2.5M labelled transactions (10,026 fraud across 5 fraud patterns), the rule set achieves:

| Metric | Value |
|---|---|
| Recall (fraud caught) | 71.5% (7,171 of 10,026) |
| Precision | 14.3% |
| False-positive rate | 1.72% (43,005 of 2.5M normal transactions) |

Precision is low because the base fraud rate is about 0.4%, so even a 1.7% false-positive rate produces many more false alerts than true ones. Alerts are therefore ranked by how many rules fire:

| Rules triggered | Transactions | Fraud share |
|---|---|---|
| 0 | 2,459,975 | 0.12% |
| 1 | 44,111 | 11.3% |
| 2 | 6,065 | 35.8% |

An analyst reviewing the 2-rule alerts first sees roughly 1 in 3 be fraud, about 300 times the rate among unflagged transactions.

## Architecture

```mermaid
flowchart LR
    subgraph SRC["Source"]
        GEN["FastAPI generator<br/>transactions, labels, accounts"]
    end

    subgraph ORCH["Airflow (hourly DAG)"]
        T1["check API"] --> T2["dlt load"] --> T3["dbt build"] --> T4["dbt test"]
    end

    subgraph ING["Ingestion"]
        DLT["dlt pipeline<br/>append + incremental (transactions, labels)<br/>replace (accounts)"]
    end

    subgraph WH["BigQuery"]
        RAW[("raw_transaction_risk")]
    end

    subgraph STG["dbt staging"]
        S1[stg_transactions]
        S2[stg_accounts]
        S3[stg_transaction_labels]
        SEED[/jurisdictions seed/]
    end

    subgraph INT["dbt intermediate (facts only)"]
        I1[int_account_activity]
        I2[int_account_velocity]
        I3[int_account_amount_stats]
        I4[int_first_time_pairs]
        I5[int_account_jurisdiction]
    end

    subgraph MART["dbt marts (rules and verdicts)"]
        M1[mart_transaction_risk]
        M2[mart_detection_by_pattern]
        M3[mart_detection_summary]
    end

    subgraph BI["Dashboard"]
        DASH["Looker Studio"]
    end

    GEN --> DLT --> RAW
    T1 -. checks .-> GEN
    T2 -. runs .-> DLT
    T3 -. runs .-> STG
    RAW --> S1 & S2 & S3
    S1 --> I1 --> I2 & I3
    S1 --> I4
    S2 --> I5
    SEED --> I5
    S1 & I2 & I3 & I5 --> M1
    M1 --> M2 & M3
    S3 -. "labels used for scoring only" .-> M2 & M3
    M1 & M2 & M3 --> DASH
```

`int_first_time_pairs` is built and tested but not used by the detection rules (see Known limitations).

- **Generator (FastAPI):** serves a live feed of synthetic transactions with fraud labels. Five fraud patterns are planted: `structuring`, `outlier`, `jurisdiction`, `new_payee_high_value`, `velocity`.
- **Ingestion (dlt):** `append` with an incremental cursor for transactions (timestamp) and labels (sequence number); `replace` for the static 100,000-account pool. I designed it this way so reruns never duplicate rows.
- **dbt layers:**
  - **Staging:** `stg_transactions`, `stg_transaction_labels`, `stg_accounts`
  - **Intermediate**: `int_account_activity`, `int_account_velocity`, `int_account_amount_stats`, `int_first_time_pairs`, `int_account_jurisdiction`
  - **Marts** : `mart_transaction_risk`, `mart_detection_by_pattern`, `mart_detection_summary`
- **Seed:** `jurisdictions.csv` maps country codes to a high-risk flag.
- **Orchestration (Airflow):** one DAG runs the whole chain in order (see Orchestration below).
- **Dashboard (Looker Studio):** reads the BigQuery marts directly (see Dashboard below).

## Orchestration (Airflow)

The DAG `transaction_risk_pipeline` (in `airflow/dags/`) runs the pipeline in order instead of by hand.

| Order | Task | What it does |
|---|---|---|
| 1 | `check_api_is_up` | Checks that the generator API is reachable. The generator is a long-running web server, not a job, so the DAG checks it rather than starting it |
| 2 | `load_with_dlt` | Runs `pipeline.py`. The incremental cursors mean each run loads only new transactions and labels |
| 3 | `dbt_build` | Builds all models and runs their tests |
| 4 | `dbt_test` | Runs the data tests again as a separate, visible gate |

Each task retries twice with a 2 minute delay, and a failed task stops everything after it, so dbt never builds on a partial load. The schedule is hourly.

**Verified end to end.** A full run with `airflow dags test transaction_risk_pipeline` finished with `state=success` in about 2 minutes 25 seconds: the API check passed, dlt loaded the new rows, and dbt built the models and passed all 67 tests.

**Limitation.** Running the DAG under the live scheduler (`airflow standalone`) was not reliable on my 8 GB development laptop. Tasks timed out contacting Airflow's internal execution API, although that server answered instantly when called by hand. I did not confirm the exact cause. A production setup would use Postgres for Airflow's metadata and run the scheduler and API server as separate services on a machine with more memory.

Airflow tasks do not see shell aliases, so the DAG calls the `dbt` binary and the project's Python by full path.

## Design decisions

- **Intermediate models compute facts; marts apply thresholds.** Velocity counts and z-scores are measurements. What counts as "suspicious" is decided once, in `mart_transaction_risk`.
- **Thresholds are dbt vars** (`dbt_project.yml`), so rules can be overridden with `--vars` without editing SQL.
- **Ground-truth labels are isolated.** They appear only in `stg_transaction_labels` and the two validation marts. The detection mart never reads them.
- **Trust rule on the z-score.** The z-score is only used when an account has at least 5 prior transactions in 30 days.  This is a design decision because a baseline built on one or two points is unreliable.
- **Tests on every layer** (unique, not_null, relationships, accepted_values), and **CI** runs sqlfluff lint and a dbt build on every pull request.

## Detection rules

| Rule | Logic | Var(s) |
|---|---|---|
| Velocity | 3 or more transactions in the last hour | `velocity_1h_threshold` = 3 |
| Amount outlier | amount z-score >= 10, with at least 5 prior transactions | `amount_z_threshold` = 10, `min_prior_txns` = 5 |
| High-risk jurisdiction + amount | sender or receiver in a high-risk country and z-score >= 3 | `jurisdiction_z_threshold` = 3 |

A transaction is flagged if any rule fires. `rules_triggered` (0 to 3) is the triage score.

### How the thresholds were chosen

Thresholds were picked from measured flag rates on normal versus fraudulent traffic:

| Candidate rule | Flagged among normal | Notes |
|---|---|---|
| velocity >= 3 per hour | 0.01% | catches about 79% of velocity fraud |
| z-score >= 5 | 2.79% | about 80% catch rate on the three amount-driven patterns |
| **z-score >= 10** | **0.84%** | same catch rate, one third of the false positives |
| z-score >= 20 | 0.19% | jurisdiction catch rate falls from 74% to 65% |
| high-risk country + z >= 3 | 1.03% | lifts jurisdiction catch rate from 74% to 80% |


### Results by fraud pattern

| Pattern | Catch rate |
|---|---|
| velocity | 80.4% |
| outlier | 82.3% |
| jurisdiction | 80.0% |
| new_payee_high_value | 79.9% |
| structuring | 35.3% |

## Dashboard

A Looker Studio dashboard reads the BigQuery marts live and answers one question: how well do the fraud rules work?

![Dashboard](docs/dashboard.png)

[Open the live dashboard](https://datastudio.google.com/s/vsfGc1feo-A)

| Panel | Source |
|---|---|
| Recall, precision and false positive rate | `mart_detection_summary` |
| Which fraud patterns the rules flag | `mart_detection_by_pattern` |
| Share of transactions that are fraud, by rules triggered | `marts_detection_by_tier` |
| How each rule performs on its own (alerts, precision, recall) | custom SQL joining `mart_transaction_risk` to `stg_transaction_labels` |
| Flagged transactions per day, accounts with the most alerts | `mart_transaction_risk` |
| Flagged against actual (the four outcomes) | `mart_detection_summary`, reshaped into rows by custom SQL |

Per rule results on labelled transactions:

| Rule | Alerts | Precision | Recall |
|---|---|---|---|
| Velocity | 2,017 | 91.5% | 18.4% |
| High risk country | 28,051 | 8.3% | 23.3% |
| Amount outlier | 26,173 | 19.7% | 51.4% |

Velocity is the most precise rule but catches little on its own. Amount outlier catches the most fraud, and high risk country mostly adds noise unless it fires together with another rule.

**Data basis.** Every validation figure (scorecards, patterns, tiers, rules, outcomes) uses the 2.5M transactions that have fraud labels. The mart currently holds about 3.7M transactions, so the time series and the accounts table, which do not need labels, count all loaded transactions and are titled that way.

**Limitation.** The per rule table is custom SQL inside Looker Studio, not a dbt model, so it is not tested or version controlled with the rest of the project (see Improvements).

## Known limitations

These zre mostly due to design decisions and are the main avenues for improvement:

1. **First-time sender/receiver pair is not a useful signal on this data.** The generator picks counterparties at random, so about 99.99% of both fraud and normal transactions are first-time pairs. The model (`int_first_time_pairs`) is correct and kept, but it is not used in the detection rules.
2. **Structuring is only partially caught (35%).** These transactions sit in a tight band just under 10,000 (9,000 to 9,950), but no dedicated signal exists. The coverage that exists comes from incidental velocity and z-score hits. Adding a dedicated signal would improve the model.
3. **Cold-start accounts cause about 90% of the missed fraud.** Of the 1,157 missed outlier, jurisdiction and new-payee frauds, 1,042 were on accounts with fewer than 5 prior transactions, where the z-score is deliberately not used. Using the 5-prior transaction rule was a design decision. To improve this, I'll add a fallback rule using absolute amounts for accounts which do not have a long history.
4. **Low precision rate on a whole (14%).** This is driven by the 0.4% base rate and is handled by ranking on `rules_triggered`, not by tightening the thresholds.
5. **Jurisdiction is a weak signal alone.** About 19% of normal transactions involve a high-risk account, so it only works as a modifier alongside an amount signal.
6. **Counts drift.** The generator is a live feed, so re-running the pipeline pulls new transactions and row counts grow. The detection mart now holds about 3.7M transactions, but only 2.5M have labels, so validation figures use the labelled set and will stay a snapshot until more labels are loaded.

## Improvements

- Structuring signal: amount as a fraction of the reporting threshold (a dbt var), combined with repeat behaviour in a time window
- Cold-start fallback rule for accounts with thin history
- Time-based train/validation split for threshold tuning
- Run Airflow on Postgres with the scheduler and API server as separate services, so the hourly schedule runs unattended
- Move the per rule precision and recall query from Looker Studio into a tested dbt mart, so the dashboard reads only from version controlled models

## Running it

Prerequisites: Python 3.x, a BigQuery project, a service-account key, and dbt Fusion (`dbtf`).

```bash
# 1. Environment
python -m venv venv
source venv/bin/activate
pip install -r requirements.txt
export GOOGLE_APPLICATION_CREDENTIALS=/path/to/service-account-key.json

# 2. Start the transaction generator (keep this running)
uvicorn main:app

# 3. In another terminal: ingest into BigQuery (dataset raw_transaction_risk)
python pipeline.py

# 4. Build the dbt project
cd dbt_transaction_risk_monitoring
dbtf seed
dbtf build

# 5. Lint
sqlfluff lint models
```

After the build, query `mart_detection_summary` and `mart_detection_by_pattern` for the validation results.

### Orchestrating with Airflow

Airflow needs its own environment and Python 3.10 or newer. Use the current stable version from the Airflow installation page.

```bash
python3.12 -m venv .airflow-venv
source .airflow-venv/bin/activate
export AIRFLOW_HOME="$(pwd)/airflow"

AIRFLOW_VERSION=3.4.0
PYTHON_VERSION="$(python --version | cut -d ' ' -f 2 | cut -d '.' -f 1-2)"
pip install "apache-airflow==${AIRFLOW_VERSION}" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

# With the generator running, run the whole DAG once
airflow dags test transaction_risk_pipeline
```

Change the paths at the top of `airflow/dags/transaction_risk_pipeline.py` (repo folder, project Python, `dbt` binary) to match your machine.
