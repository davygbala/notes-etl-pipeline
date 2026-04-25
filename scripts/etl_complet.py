# ============================================================
# etl_complet.py
# ============================================================
# Script ETL AUTONOME qui exécute le pipeline complet :
# 1. Dimensions d'abord
# 2. Tables de faits ensuite
#
# Ce script peut être lancé indépendamment d'Airflow :
#   spark-submit --jars jars/postgresql-42.7.3.jar,jars/mssql-jdbc-12.4.2.jre11.jar scripts/etl_complet.py
# ============================================================

import sys
import os
import time

sys.path.append(os.path.join(os.path.dirname(__file__), ".."))

from scripts.etl_dimensions import executer_etl_dimensions
from scripts.etl_faits import executer_etl_faits


def executer_pipeline_complet():
    """
    Orchestre l'exécution complète du pipeline ETL.
    
    Ordre obligatoire :
    1. Dimensions (car les faits y font référence)
    2. Faits
    """
    debut = time.time()
    
    print("╔" + "═" * 58 + "╗")
    print("║   🏗️  PIPELINE ETL COMPLET - NOTES ÉTUDIANTS         ║")
    print("║   PostgreSQL → PySpark → SQL Server                  ║")
    print("╚" + "═" * 58 + "╝")
    print()
    
    # ---- PHASE 1 : DIMENSIONS ----
    print("📦 PHASE 1/2 : Chargement des Dimensions")
    print("-" * 50)
    executer_etl_dimensions()
    print()
    
    # ---- PHASE 2 : FAITS ----
    print("📦 PHASE 2/2 : Chargement des Tables de Faits")
    print("-" * 50)
    executer_etl_faits()
    print()
    
    # ---- RÉSUMÉ ----
    duree = round(time.time() - debut, 2)
    print("╔" + "═" * 58 + "╗")
    print(f"║   ✅ PIPELINE TERMINÉ EN {duree}s" + " " * (33 - len(str(duree))) + "║")
    print("╚" + "═" * 58 + "╝")


if __name__ == "__main__":
    executer_pipeline_complet()
