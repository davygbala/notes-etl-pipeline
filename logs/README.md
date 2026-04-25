# 🏗️ Projet ETL - Système de Gestion des Notes des Étudiants

## Pipeline de données : PostgreSQL → PySpark → SQL Server (Data Warehouse)

---

## 📁 Structure du Projet

```
projet_etl/
├── dags/                          # DAGs Apache Airflow
│   └── dag_etl_notes.py           # DAG principal d'orchestration
├── scripts/                       # Scripts PySpark
│   ├── etl_dimensions.py          # ETL pour les tables de dimensions
│   ├── etl_faits.py               # ETL pour les tables de faits
│   └── etl_complet.py             # Script ETL complet (autonome)
├── config/
│   └── config.py                  # Configuration des connexions
├── sql/
│   ├── create_postgres_oltp.sql   # Script création base OLTP
│   ├── create_sqlserver_dw.sql    # Script création Data Warehouse
│   └── insert_sample_data.sql     # Données de test PostgreSQL
├── tests/
│   └── test_qualite_donnees.py    # Tests de qualité des données
├── jars/                          # Drivers JDBC (à télécharger)
│   ├── postgresql-42.7.3.jar
│   └── mssql-jdbc-12.4.2.jre11.jar
├── logs/                          # Logs d'exécution
└── README.md                      # Ce fichier
```

---

## 🚀 Prérequis

- Python 3.8+
- Apache Spark 3.x
- Apache Airflow 2.x
- PostgreSQL 13+
- SQL Server 2019+
- Drivers JDBC (PostgreSQL + SQL Server)

## ⚡ Installation rapide

```bash
pip install pyspark apache-airflow
```

## 📖 Documentation complète

Voir le document Word joint : `Guide_Complet_ETL_Notes.docx`
