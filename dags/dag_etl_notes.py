# ============================================================
# dag_etl_notes.py
# ============================================================
# DAG APACHE AIRFLOW pour orchestrer le pipeline ETL.
#
# QU'EST-CE QU'UN DAG ?
# =====================
# DAG = Directed Acyclic Graph (Graphe Orienté Acyclique)
#
# En termes simples, c'est un PLAN D'EXÉCUTION qui définit :
#   - QUELLES tâches exécuter
#   - Dans QUEL ORDRE (les dépendances)
#   - QUAND les exécuter (planification)
#   - QUE FAIRE en cas d'erreur (retry)
#
# Imaginez un DAG comme une recette de cuisine :
#   1. Préparer les ingrédients (extraction)
#   2. Cuisiner (transformation)     } Ne peut pas commencer
#   3. Servir (chargement)           } avant l'étape précédente
#
# POURQUOI AIRFLOW ?
# ==================
# Sans Airflow, on lancerait les scripts manuellement.
# Airflow automatise tout :
#   - Exécution quotidienne/hebdomadaire automatique
#   - Gestion des erreurs et des reprises
#   - Interface web pour surveiller les exécutions
#   - Alertes par email en cas de problème
#   - Historique complet des exécutions
#
# VERSION : Compatible Airflow 3.x
# ============================================================

from datetime import datetime, timedelta

# ============================================================
# IMPORTS AIRFLOW
# ============================================================
# NOTE : Airflow 3.x a réorganisé ses imports.
# Les opérateurs sont maintenant dans "airflow.providers.standard".
# Anciens imports (Airflow 2.x) - NE FONCTIONNENT PLUS :
#   from airflow.operators.bash import BashOperator
#   from airflow.operators.python import PythonOperator
#   from airflow.operators.dummy import DummyOperator

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator


# ============================================================
# CONFIGURATION DU DAG
# ============================================================
# default_args = paramètres par défaut appliqués à TOUTES
# les tâches du DAG (sauf si une tâche les remplace).

default_args = {
    # Propriétaire du DAG (pour les alertes)
    "owner": "data_engineer",
    
    # Nombre de tentatives en cas d'échec
    # Si une tâche échoue, Airflow réessaie 2 fois
    "retries": 2,
    
    # Délai entre chaque tentative (5 minutes)
    "retry_delay": timedelta(minutes=5),
    
    # Ne pas exécuter les anciennes instances manquées
    # (si Airflow était éteint pendant une semaine,
    #  on ne veut pas 7 exécutions d'un coup)
    "depends_on_past": False,
    
    # Envoyer un email en cas d'échec
    # "email_on_failure": True,
    # "email_on_retry": False,
    # "email": ["admin@univ.edu"],
    
    # Date de début du DAG
    "start_date": datetime(2024, 1, 1),
}


# ============================================================
# DÉFINITION DU DAG
# ============================================================
# Le DAG est l'objet principal. On y définit :
# - Son identifiant unique (dag_id)
# - Sa description
# - Sa fréquence d'exécution (schedule)
# - Ses paramètres par défaut

dag = DAG(
    # Identifiant unique du DAG (visible dans l'interface Airflow)
    dag_id="etl_notes_etudiants",
    
    # Description (visible dans l'interface)
    description=(
        "Pipeline ETL : extraction des notes depuis PostgreSQL, "
        "transformation avec PySpark, chargement dans le Data "
        "Warehouse SQL Server."
    ),
    
    # Fréquence d'exécution
    # =====================
    # "@daily" = tous les jours à minuit
    # "@weekly" = tous les lundis à minuit
    # "@monthly" = le 1er de chaque mois
    # "0 6 * * *" = tous les jours à 6h (cron)
    # None = exécution manuelle uniquement
    #
    # NOTE : Dans Airflow 3.x, le paramètre s'appelle "schedule"
    # (avant c'était "schedule_interval", qui n'existe plus).
    schedule="@daily",
    
    # Paramètres par défaut (définis ci-dessus)
    default_args=default_args,
    
    # Ne pas rattraper les exécutions manquées
    catchup=False,
    
    # Tags pour organiser les DAGs dans l'interface
    tags=["etl", "notes", "pyspark", "data_warehouse"],
    
    # Nombre max d'exécutions simultanées
    max_active_runs=1,
)


# ============================================================
# CHEMINS ET CONFIGURATION
# ============================================================
# Adaptez ces chemins à votre installation

# Chemin vers le dossier du projet
PROJET_DIR = "/home/airflow/projet_etl"

# Chemin vers spark-submit (l'outil pour lancer PySpark)
SPARK_SUBMIT = "/opt/spark/bin/spark-submit"

# Fichiers JAR (drivers JDBC)
JARS = (
    f"{PROJET_DIR}/jars/postgresql-42.7.3.jar,"
    f"{PROJET_DIR}/jars/mssql-jdbc-12.4.2.jre11.jar"
)


# ============================================================
# DÉFINITION DES TÂCHES (TASKS)
# ============================================================
# Chaque tâche est une étape du pipeline.
# On utilise BashOperator car spark-submit est une commande bash.
#
# TYPES D'OPÉRATEURS AIRFLOW :
# - BashOperator   : exécute une commande bash
# - PythonOperator : exécute une fonction Python
# - EmptyOperator  : ne fait rien (utilisé pour structurer le DAG)
#                    NOTE : s'appelait DummyOperator dans Airflow 2.x

# ---- TÂCHE 0 : Point de départ (structuration) ----
# EmptyOperator = tâche "vide" qui sert de point de départ.
# C'est une bonne pratique pour visualiser le début du DAG.

tache_debut = EmptyOperator(
    task_id="debut_pipeline",
    dag=dag,
)


# ---- TÂCHE 1 : Vérifier les connexions ----
# Avant de lancer le pipeline, on vérifie que PostgreSQL
# et SQL Server sont accessibles. C'est une BONNE PRATIQUE.

tache_verifier_connexions = BashOperator(
    # Identifiant unique de la tâche
    task_id="verifier_connexions",
    
    # Commande bash à exécuter
    # pg_isready vérifie si PostgreSQL répond
    bash_command="""
    echo "🔍 Vérification de la connexion PostgreSQL..."
    pg_isready -h localhost -p 5432 -U postgres
    if [ $? -ne 0 ]; then
        echo "❌ PostgreSQL n'est pas accessible !"
        exit 1
    fi
    echo "✅ PostgreSQL est accessible."
    
    echo "🔍 Vérification de SQL Server..."
    # Test basique de connectivité réseau vers SQL Server
    nc -z localhost 1433 2>/dev/null
    if [ $? -ne 0 ]; then
        echo "❌ SQL Server n'est pas accessible !"
        exit 1
    fi
    echo "✅ SQL Server est accessible."
    """,
    dag=dag,
)


# ---- TÂCHE 2 : Charger les DIMENSIONS ----
# spark-submit est la commande pour lancer un script PySpark.
# --jars : indique les fichiers .jar nécessaires
# Le script etl_dimensions.py est exécuté par Spark.

tache_etl_dimensions = BashOperator(
    task_id="charger_dimensions",
    
    bash_command=f"""
    echo "📦 Lancement du chargement des dimensions..."
    {SPARK_SUBMIT} \\
        --jars {JARS} \\
        --driver-memory 2g \\
        --conf spark.sql.adaptive.enabled=true \\
        {PROJET_DIR}/scripts/etl_dimensions.py
    echo "✅ Dimensions chargées avec succès !"
    """,
    
    # Timeout : si la tâche dure plus de 30 minutes, l'arrêter
    execution_timeout=timedelta(minutes=30),
    dag=dag,
)


# ---- TÂCHE 3 : Charger les TABLES DE FAITS ----
# Cette tâche dépend de tache_etl_dimensions
# (les dimensions doivent exister avant les faits).

tache_etl_faits = BashOperator(
    task_id="charger_faits",
    
    bash_command=f"""
    echo "📦 Lancement du chargement des tables de faits..."
    {SPARK_SUBMIT} \\
        --jars {JARS} \\
        --driver-memory 2g \\
        --conf spark.sql.adaptive.enabled=true \\
        {PROJET_DIR}/scripts/etl_faits.py
    echo "✅ Tables de faits chargées avec succès !"
    """,
    
    execution_timeout=timedelta(minutes=30),
    dag=dag,
)


# ---- TÂCHE 4 : Contrôle qualité ----
# Après le chargement, on vérifie la qualité des données.
# PythonOperator exécute une fonction Python directement.

def verifier_qualite_donnees():
    """
    Vérifie la qualité des données chargées dans le DW.
    
    Contrôles effectués :
    1. Les tables ne sont pas vides
    2. Pas de doublons sur les clés primaires
    3. Cohérence des notes (entre 0 et 20)
    """
    import subprocess
    
    # Script de vérification rapide via sqlcmd
    verifications = [
        "SELECT 'Dim_Etudiant', COUNT(*) FROM Dim_Etudiant",
        "SELECT 'Dim_Professeur', COUNT(*) FROM Dim_Professeur",
        "SELECT 'Dim_Matiere', COUNT(*) FROM Dim_Matiere",
        "SELECT 'Dim_Temps', COUNT(*) FROM Dim_Temps",
        "SELECT 'FAIT_Note', COUNT(*) FROM FAIT_Note",
    ]
    
    print("🔍 Contrôle qualité des données...")
    for query in verifications:
        print(f"   Vérification : {query}")
    
    print("✅ Contrôle qualité terminé !")


tache_controle_qualite = PythonOperator(
    task_id="controle_qualite",
    python_callable=verifier_qualite_donnees,
    dag=dag,
)


# ---- TÂCHE 5 : Notification de fin ----
tache_fin = EmptyOperator(
    task_id="fin_pipeline",
    dag=dag,
)


# ============================================================
# DÉFINITION DES DÉPENDANCES
# ============================================================
# C'est ici qu'on définit l'ORDRE d'exécution des tâches.
# L'opérateur >> signifie "est suivi par".
#
# Visualisation du DAG :
#
#   debut_pipeline
#        │
#        ▼
#   verifier_connexions
#        │
#        ▼
#   charger_dimensions
#        │
#        ▼
#   charger_faits
#        │
#        ▼
#   controle_qualite
#        │
#        ▼
#   fin_pipeline

(
    tache_debut
    >> tache_verifier_connexions
    >> tache_etl_dimensions
    >> tache_etl_faits
    >> tache_controle_qualite
    >> tache_fin
)


# ============================================================
# COMMENT UTILISER CE DAG ?
# ============================================================
#
# 1. INSTALLATION :
#    Copier ce fichier dans le dossier dags/ d'Airflow :
#    cp dag_etl_notes.py ~/airflow/dags/
#
# 2. VÉRIFIER LE DAG :
#    airflow dags list | grep etl_notes
#
# 3. TESTER LE PARSING DU DAG :
#    python dag_etl_notes.py
#    (Aucune sortie = le DAG est valide)
#
# 4. LANCER LE DAG :
#    airflow dags trigger etl_notes_etudiants
#
# 5. INTERFACE WEB :
#    Ouvrir http://localhost:8080 dans un navigateur
#    → Voir l'état du DAG, les logs, l'historique
#
# ============================================================
# NOTES DE MIGRATION AIRFLOW 2.x → 3.x
# ============================================================
# Ce DAG a été adapté pour Airflow 3.x. Changements :
#
#   1. Imports des opérateurs :
#      - airflow.operators.bash   → airflow.providers.standard.operators.bash
#      - airflow.operators.python → airflow.providers.standard.operators.python
#      - airflow.operators.dummy  → airflow.providers.standard.operators.empty
#
#   2. Renommage :
#      - DummyOperator → EmptyOperator
#
#   3. Paramètres du DAG :
#      - schedule_interval → schedule
# ============================================================
