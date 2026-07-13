# Walmart Lakehouse Pipeline — Agentic DB → Databricks → dbt → Airflow

Pipeline de données de bout en bout qui réplique une base opérationnelle (OLTP) de type retail
vers un **lakehouse Databricks**, la transforme avec **dbt** selon une architecture **médaillon
(bronze → silver → gold)**, et orchestre l'ensemble avec **Apache Airflow**.

Projet portfolio — démontre la conception d'un pipeline CDC → ELT → orchestration de production,
avec tests de données, SCD Type 2, et exécution conteneurisée (Docker Compose).

## Sommaire

- [Vue d'ensemble de l'architecture](#vue-densemble-de-larchitecture)
- [1. Source — la base "agentic"](#1-source--la-base-agentic)
- [2. Ingestion CDC vers le bronze](#2-ingestion-cdc-vers-le-bronze)
- [3. Transformation avec dbt](#3-transformation-avec-dbt)
- [4. Orchestration avec Airflow](#4-orchestration-avec-airflow)
- [Structure du repo](#structure-du-repo)
- [Lancer le projet en local](#lancer-le-projet-en-local)
- [Tests & qualité de données](#tests--qualité-de-données)
- [Pistes d'amélioration](#pistes-damélioration)

## Vue d'ensemble de l'architecture

```
┌──────────────────┐      CDC      ┌───────────────────────────── Databricks Lakehouse ─────────────────────────────┐
│  Base OLTP        │  (Lakeflow   │                                                                                  │
│  (Postgres/MySQL)  │───Connect)──▶│  bronze/*  ──▶  silver_t/*  ──▶  silver_b.obt_b  ──▶  gold/ephemeral/*  ──▶  gold  │
│  orders, customers,│              │  (raw CDC)     (technique,        (One Big Table       (staging DISTINCT)   .dim_*  │
│  products, stores,  │              │                incrémental,       business, dénorm.)                       (SCD2) │
│  employees,          │              │                déduppliqué)                            └──▶ gold.fact_orders    │
│  order_items         │              │                                                                                  │
└──────────────────┘              └──────────────────────────────────────────────────────────────────────────────────┘
                                                          ▲
                                                          │  déclenche le job CDC, exécute dbt run/test/snapshot
                                                   ┌──────┴──────┐
                                                   │   Airflow   │  DAG "orchestrate" — quotidien à 11h (Europe/Paris)
                                                   │ (TaskFlow)  │
                                                   └─────────────┘
```

Le catalogue Databricks utilisé s'appelle **`walmart`**, avec un schéma par couche
(`bronze`, `silver_t`, `silver_b`, `gold`).

## 1. Source — la base "agentic"

La source du pipeline est une base **transactionnelle OLTP (Postgres/MySQL)** qui simule le
système d'information retail d'un réseau de magasins Walmart-like : `customers`, `employees`,
`orders`, `order_items`, `products`, `stores`. C'est la base "agentic" du nom du projet — le
schéma applicatif type qu'un backend/agent applicatif ferait évoluer en continu (inserts,
updates) pendant que les magasins vendent.

Cette base vit **en dehors de ce repo** (elle appartient à la couche applicative amont) :
le repo ne contient que la partie ingestion → transformation → orchestration en aval.

## 2. Ingestion CDC vers le bronze

Le changement de données (CDC) est capturé et répliqué vers Databricks via un pipeline
**Databricks Lakeflow Connect**, exécuté comme un **Databricks Job** (`DATABRICKS_CDC_JOB_ID`)
côté workspace Databricks. Ce job :

- lit les changements (inserts/updates) sur la base source,
- les atterrit tels quels dans le schéma `walmart.bronze` (une table Delta par entité source :
  `orders`, `customers`, `products`, `order_items`, `stores`, `employees`),
- ne fait aucune transformation — c'est une copie brute append/merge, fidèle à la source.

Ce job est déclenché et supervisé **depuis Airflow**, pas exécuté dans ce repo : la tâche
`ingest_cdc` du DAG (voir [orchestrate.py](airflow/dags/orchestrate.py)) utilise le
`databricks-sdk` pour lancer le job et attendre sa fin :

```python
@task
def ingest_cdc():
    ws = WorkspaceClient()  # DATABRICKS_HOST / DATABRICKS_TOKEN depuis l'environnement
    job_trigger = ws.jobs.run_now(job_id=int(os.environ["DATABRICKS_CDC_JOB_ID"]))

    while True:
        job_run = ws.jobs.get_run(job_trigger.run_id)
        if job_run.state.life_cycle_state in [TERMINATED, SKIPPED, INTERNAL_ERROR]:
            if job_run.state.result_state == RunResultState.SUCCESS:
                break
            raise Exception(f"Job failed with state: {job_run.state.result_state}")
        time.sleep(5)
```

Le reste du DAG (dbt) n'est déclenché **qu'après le succès confirmé** de l'ingestion CDC —
garantissant que la transformation ne tourne jamais sur du bronze partiellement chargé.

## 3. Transformation avec dbt

Le projet dbt [`walmart_project`](walmart_project) (adapter `dbt-databricks`, catalogue `walmart`)
implémente une architecture médaillon en 3 couches au-dessus du bronze.

### Bronze (source déclarée)

[`models/source/sources.yml`](walmart_project/models/source/sources.yml) déclare les 6 tables
brutes du schéma `walmart.bronze` comme source dbt (`walmart_databricks`), point d'entrée de tous
les modèles en aval et cible des tests de fraîcheur (`dbt source freshness`).

### Silver technique (`silver_t`) — nettoyage & incrémentalité

Un modèle par entité (`customers_t`, `employees_t`, `order_t`, `order_items_t`, `products_t`,
`stores_t`), tous construits sur le même pattern :

```sql
{{ config(materialized='incremental', unique_key='customer_id') }}

SELECT *, current_timestamp() AS processed_at
FROM {{ source('walmart_databricks', 'customers') }}
WHERE customer_id IS NOT NULL
{% if is_incremental() %}
  AND updated_timestamp > (SELECT COALESCE(MAX(updated_timestamp), '1900-01-01') FROM {{ this }})
{% endif %}
```

- **Matérialisation incrémentale** : seules les lignes modifiées depuis le dernier run
  (`updated_timestamp` > max déjà chargé) sont retraitées — le volume traité décroît à chaque run.
- **Filtrage des clés nulles** : rejette les lignes CDC incomplètes avant qu'elles ne polluent
  les couches suivantes.
- **Tests de schéma** ([`properties.yml`](walmart_project/models/silver_t/properties.yml)) :
  `not_null` + `unique` sur les clés primaires.

### Silver business (`silver_b`) — One Big Table

[`obt_b.sql`](walmart_project/models/silver_b/obt_b.sql) dénormalise les 6 tables `silver_t` en
une **table large unique** (grain = ligne de commande), générée par une boucle Jinja qui
paramètre colonnes, alias et jointures :

```
order_t  LEFT JOIN customers_t   ON order.customer_id = customer.customer_id
         LEFT JOIN order_items_t ON order.order_id     = order_item.order_id
         LEFT JOIN products_t    ON order_item.product_id = product.product_id
         LEFT JOIN employees_t   ON order.store_id     = employee.store_id
         LEFT JOIN stores_t      ON order.store_id     = store.store_id
```

C'est la table pivot : toutes les tables `gold` sont construites en lisant `obt_b`, jamais
directement `silver_t` — un seul endroit centralise la logique de jointure métier.

### Gold — data marts consommables

- **[`gold/ephemeral/*`](walmart_project/models/gold/ephemeral)** : `eph_customers`,
  `eph_employees`, `eph_orders`, `eph_products`, `eph_stores` — `SELECT DISTINCT` des colonnes
  pertinentes par entité depuis `obt_b`. Matérialisés `ephemeral` (CTE inline, jamais persistés) :
  ils servent uniquement de **staging propre et déduppliqué** pour l'étape suivante.
- **Dimensions SCD Type 2** ([`snapshots/`](walmart_project/snapshots)) : `dbt snapshot` sur
  chaque modèle éphémère (stratégie `timestamp`, `updated_at`), produit `gold.dim_customers`,
  `dim_employees`, `dim_orders`, `dim_products`, `dim_stores` avec `dbt_valid_from` /
  `dbt_valid_to` — historisation complète des changements d'attributs (ex. changement d'adresse
  client, de prix produit) sans perte d'information.
- **Fait** : [`gold/fact/fact_orders.sql`](walmart_project/models/gold/fact/fact_orders.sql)
  extrait les clés étrangères et mesures (quantité, prix unitaire, montants) au grain
  ligne-de-commande, prêt pour un modèle en étoile (`fact_orders` + `dim_*`).

### Tests de données

- **Schéma** : `not_null` / `unique` sur les clés primaires `silver_t` (cf. ci-dessus).
- **Singulier** ([`tests/test_obt.sql`](walmart_project/tests/test_obt.sql)) : détecte toute
  ligne de l'OBT dont une clé métier serait `NULL` après les jointures (jointure manquante),
  configuré en `severity=warn` pour ne pas bloquer le run tant que la donnée source est incomplète.
- **Fraîcheur** : `dbt source freshness` avant chaque run, pour détecter un retard CDC.

## 4. Orchestration avec Airflow

Le DAG [`orchestrate`](airflow/dags/orchestrate.py) (TaskFlow API, Airflow 3.3) tourne
quotidiennement à 11h (Europe/Paris) et enchaîne linéairement :

```
ingest_cdc → clean_target → source_freshness
  → silver_technical → silver_technical_tests
  → silver_business  → silver_business_tests
  → gold_ephermeral → gold_dimensions (dbt snapshot) → gold_facts
```

| Tâche | Type | Rôle |
|---|---|---|
| `ingest_cdc` | `@task` Python | Déclenche le job Databricks Lakeflow Connect et attend sa fin (poll toutes les 5s) |
| `clean_target` | `@task.bash` | Purge `target/` et `logs/` dbt pour repartir d'une compilation propre |
| `source_freshness` | `@task.bash` | `dbt source freshness` sur le bronze |
| `silver_technical` / `_tests` | `BashOperator` | `dbt run` / `dbt test --select silver_t` |
| `silver_business` / `_tests` | `BashOperator` | `dbt run` / `dbt test --select silver_b` (l'OBT) |
| `gold_ephermeral` | `BashOperator` | `dbt run --select gold/ephemeral` |
| `gold_dimensions` | `BashOperator` | `dbt snapshot` (SCD2 sur les `dim_*`) |
| `gold_facts` | `BashOperator` | `dbt run --select gold/fact` |

La dépendance est **strictement séquentielle** : chaque couche ne se construit que si la
précédente (build + tests) a réussi, ce qui empêche de propager une donnée invalide de la
silver vers la gold.

L'environnement Airflow tourne en **Docker Compose** (`CeleryExecutor`), avec 6 services :
`postgres` (métadonnées Airflow), `redis` (broker Celery), `airflow-apiserver`, `airflow-scheduler`,
`airflow-dag-processor`, `airflow-worker`, `airflow-triggerer`. L'image est construite depuis
[`airflow/Dockerfile`](airflow/Dockerfile) (`apache/airflow:3.3.0` + `dbt-core`, `dbt-databricks`,
`databricks-sdk`).

## Structure du repo

```
.
├── airflow/
│   ├── dags/orchestrate.py       # DAG principal (CDC → dbt run/test/snapshot)
│   ├── docker-compose.yaml       # Stack Airflow locale (Celery + Postgres + Redis)
│   ├── Dockerfile                # Image Airflow custom (+ dbt, databricks-sdk)
│   ├── requirements.txt
│   ├── .env.example              # Variables attendues (voir "Lancer le projet")
│   └── walmart_project/          # Copie du projet dbt montée dans le conteneur Airflow
├── walmart_project/              # Projet dbt (source de vérité)
│   ├── models/
│   │   ├── source/sources.yml    # Déclaration du bronze
│   │   ├── silver_t/             # Nettoyage technique, incrémental, 1 modèle/entité
│   │   ├── silver_b/obt_b.sql    # One Big Table business
│   │   └── gold/
│   │       ├── ephemeral/        # Staging DISTINCT par entité (source des snapshots)
│   │       └── fact/fact_orders.sql
│   ├── snapshots/                # dim_* — SCD Type 2 (dbt snapshot)
│   ├── macros/custom_schema.sql  # Schéma cible = nom littéral (pas de préfixe target)
│   ├── tests/test_obt.sql        # Test singulier sur l'OBT
│   └── profiles.yml              # Connexion Databricks (via env_var, cf. sécurité)
└── pyproject.toml                # Dépendances Python (uv) : dbt-core, dbt-databricks, databricks-sdk, apache-airflow
```

## Lancer le projet en local

**Prérequis** : Docker Desktop, un workspace Databricks avec un catalogue `walmart` (schémas
`bronze`/`silver_t`/`silver_b`/`gold`), un SQL Warehouse, et un job Lakeflow Connect qui alimente
le bronze.

1. Copier le fichier d'exemple et renseigner les secrets (jamais commités, voir `.gitignore`) :
   ```bash
   cp airflow/.env.example airflow/.env
   # éditer airflow/.env : DATABRICKS_HOST, DATABRICKS_TOKEN, DATABRICKS_CDC_JOB_ID,
   #                        DBT_DATABRICKS_HOST, DBT_DATABRICKS_HTTP_PATH, DBT_DATABRICKS_TOKEN
   ```
2. Démarrer la stack Airflow :
   ```bash
   cd airflow
   docker compose up airflow-init   # première fois : migration DB + user admin
   docker compose up -d
   ```
3. Ouvrir [http://localhost:8080](http://localhost:8080) (`airflow` / `airflow`), déclencher le
   DAG `orchestrate`.

En local sans Airflow, le projet dbt seul se pilote depuis `walmart_project/` :
```bash
dbt source freshness
dbt run --select silver_t && dbt test --select silver_t
dbt run --select silver_b && dbt test --select silver_b
dbt run --select gold/ephemeral
dbt snapshot
dbt run --select gold/fact
```

## Tests & qualité de données

- Tests de schéma dbt (`not_null`, `unique`) sur les clés primaires silver.
- Test singulier de cohérence des jointures sur l'OBT.
- `dbt source freshness` avant chaque run pour détecter un retard du CDC.
- Le DAG s'arrête (fail) si le job CDC échoue ou si une étape `dbt test` échoue, empêchant toute
  propagation de données invalides vers le gold.

## Pistes d'amélioration

- Historiser `fact_orders` en incrémental plutôt qu'en full-refresh table.
- Ajouter des tests `relationships` entre `fact_orders` et les `dim_*`.
- Remplacer les `BashOperator` dbt par le `Cosmos` provider ou l'opérateur `dbt Cloud` pour un
  suivi tâche-par-modèle plus fin dans l'UI Airflow.
- Notifications d'échec (Slack/email) sur le DAG.
