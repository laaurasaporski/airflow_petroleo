# 🛢️ Oil Well Location Optimization Pipeline — Apache Airflow

A complete Machine Learning pipeline orchestrated with **Apache Airflow** via **Astronomer**, designed to identify the most profitable regions for new oil well drilling with a USD 100M budget.

## 🎯 Objective

Automate the full analysis workflow — from data collection across exploration points to a final ROI report by region — with weekly scheduled execution and monitoring via Airflow.

## 🔁 Pipeline (DAG: `petroleo_pipeline`)

```
collect_data → clean_data → train_model → 
select_best_wells → calculate_risk → generate_report
```

| Task | Description |
|---|---|
| `coletar_dados` | Collects data from 500 exploration points (depth, pressure, volume, cost) |
| `limpar_dados` | Removes nulls and invalid values — ensures data quality |
| `treinar_modelo` | Trains a regression model (Scikit-learn) to estimate reserve volumes |
| `selecionar_melhores_pocos` | Selects the top 200 wells by predicted volume and calculates ROI |
| `calcular_risco` | Risk analysis via bootstrap simulation (1,000 iterations) — approves regions with < 2.5% probability of loss |
| `gerar_relatorio` | Generates final report with average ROI per region |

## 📊 Results

- **200 wells selected** out of 500 analyzed
- **Average ROI: ~165%** per region
- **Probability of loss: 0.00%** — investment approved ✅
- **ROI by region:**
  - Region A: 166.5%
  - Region B: 164.6%
  - Region C: 166.7%

## 🛠️ Stack

`Apache Airflow` · `Astronomer` · `Python` · `Scikit-learn` · `Pandas` · `NumPy` · `Docker`

## 🗂️ Project Structure

```
dags/
  dag_petroleo.py     # Main DAG with 6 tasks
tests/
  dags/               # DAG tests
requirements.txt      # scikit-learn, pandas, numpy
Dockerfile            # Astro Runtime
```

## ▶️ How to Run

**Via Astronomer (recommended):**
1. Go to [astronomer.io](https://astronomer.io) and create a free account
2. Create a new project and upload this repository
3. Click "Start Test Deployment" and run each task

**Schedule:** `@weekly` — runs automatically every week

## 🔗 Related Projects

- [churn](https://github.com/laaurasaporski/churn) — Churn Prediction with MLflow, Random Forest, XGBoost and Prophet
- [seguro_sql](https://github.com/laaurasaporski/seguro_sql) — SQL Analytics Pipeline for the insurance sector using DuckDB
