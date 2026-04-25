# ============================================================
# etl_faits.py
# ============================================================
# RÔLE : Extraire, transformer et charger les TABLES DE FAITS
#         dans le Data Warehouse SQL Server.
#
# QU'EST-CE QU'UNE TABLE DE FAITS ?
# ----------------------------------
# Une table de faits contient les MESURES (les chiffres) :
#   - notes, moyennes, taux de réussite, etc.
# Elle est reliée aux dimensions par des clés étrangères.
#
# Exemple : FAIT_Note contient la note (mesure), et référence
# quel étudiant (Dim_Etudiant), quelle matière (Dim_Matiere),
# quel professeur (Dim_Professeur), et quand (Dim_Temps).
#
# POURQUOI PLUSIEURS TABLES DE FAITS ?
# ------------------------------------
# Chaque table a un "grain" (niveau de détail) différent :
#   - FAIT_Note → 1 ligne = 1 note individuelle (grain fin)
#   - FAIT_Performance_Etudiant_Matiere → agrégé par étudiant+matière
#   - FAIT_Bilan_Semestriel → agrégé par étudiant+semestre
#   - FAIT_Performance_Matiere → agrégé par matière+professeur
# ============================================================

import sys
import os

sys.path.append(os.path.join(os.path.dirname(__file__), ".."))

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, avg, count, max as spark_max, min as spark_min,
    sum as spark_sum, round as spark_round,
    when, lit, coalesce
)
from config.config import (
    POSTGRES_JDBC_URL, POSTGRES_PROPERTIES,
    SQLSERVER_JDBC_URL, SQLSERVER_PROPERTIES,
    POSTGRES_JAR, SQLSERVER_JAR,
    SPARK_CONFIG
)


def creer_session_spark():
    """Crée la session Spark (identique à etl_dimensions.py)."""
    spark = (
        SparkSession.builder
        .appName(SPARK_CONFIG["app_name"] + "_Faits")
        .master(SPARK_CONFIG["master"])
        .config("spark.jars", f"{POSTGRES_JAR},{SQLSERVER_JAR}")
        .config("spark.driver.memory", "2g")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    print("✅ Session Spark créée avec succès !")
    return spark


def extraire_table_postgres(spark, nom_table):
    """Extrait une table depuis PostgreSQL via JDBC."""
    print(f"📥 Extraction de '{nom_table}'...")
    df = (
        spark.read.format("jdbc")
        .option("url", POSTGRES_JDBC_URL)
        .option("dbtable", nom_table)
        .options(**POSTGRES_PROPERTIES)
        .load()
    )
    print(f"   → {df.count()} lignes extraites")
    return df


def charger_dans_sqlserver(df, nom_table, mode="overwrite"):
    """Écrit un DataFrame dans SQL Server via JDBC."""
    print(f"📤 Chargement de '{nom_table}'...")
    (
        df.write.format("jdbc")
        .option("url", SQLSERVER_JDBC_URL)
        .option("dbtable", nom_table)
        .options(**SQLSERVER_PROPERTIES)
        .mode(mode)
        .save()
    )
    print(f"   ✅ '{nom_table}' chargée !")


# ============================================================
# TRANSFORMATIONS DES TABLES DE FAITS
# ============================================================

def transformer_fait_note(df_note, df_matiere):
    """
    Crée la table FAIT_Note : le grain le plus fin.
    
    Chaque ligne = une note individuelle d'un étudiant.
    
    JOINTURE NÉCESSAIRE :
    La table Note dans PostgreSQL contient id_matiere mais pas
    matricule_prof ni credit. On doit donc JOINDRE avec Matiere
    pour récupérer ces informations.
    
    C'est comme une correspondance :
    Note.id_matiere → Matiere.id_matiere → on récupère
    le professeur et les crédits de cette matière.
    
    Args:
        df_note : DataFrame des notes depuis PostgreSQL
        df_matiere : DataFrame des matières depuis PostgreSQL
        
    Returns:
        DataFrame FAIT_Note prêt pour SQL Server
    """
    print("🔄 Transformation de FAIT_Note...")
    
    # JOINTURE entre Note et Matiere
    # ================================
    # join() en PySpark fonctionne comme un JOIN en SQL.
    # "inner" = ne garder que les lignes qui ont une correspondance.
    #
    # Avant jointure :
    #   Note: [id_note, note, date_evaluation, matricule_etu, id_matiere]
    #   Matiere: [id_matiere, nom_matiere, credit, semestre, matricule_prof]
    #
    # Après jointure :
    #   [id_note, note, date_evaluation, matricule_etu, id_matiere,
    #    nom_matiere, credit, semestre, matricule_prof]
    
    df_fait = (
        df_note
        # Joindre Note avec Matiere sur id_matiere
        .join(
            df_matiere,                              # Table à joindre
            df_note["id_matiere"] == df_matiere["id_matiere"],  # Condition
            "inner"                                   # Type de jointure
        )
        # Sélectionner les colonnes du DW
        .select(
            df_note["id_note"],
            df_note["date_evaluation"],
            df_note["matricule_etu"],
            df_note["id_matiere"],
            df_matiere["matricule_prof"],    # Récupéré via la jointure
            df_matiere["semestre"],          # Récupéré via la jointure
            df_note["note"],
            df_matiere["credit"]            # Récupéré via la jointure
        )
        # Filtrer les notes nulles (données invalides)
        .filter(col("note").isNotNull())
    )
    
    print(f"   → {df_fait.count()} notes dans FAIT_Note")
    return df_fait


def transformer_fait_performance_etudiant_matiere(df_note, df_matiere):
    """
    Crée FAIT_Performance_Etudiant_Matiere : agrégation par
    étudiant + matière + semestre.
    
    AGRÉGATION = regrouper des lignes et calculer des statistiques.
    
    Exemple : Si l'étudiant 1 a eu 3 notes en SQL (matière 1),
    on calcule : moyenne, nombre d'évaluations, note max, note min.
    
    En PySpark :
    - groupBy() = GROUP BY en SQL (regrouper par colonnes)
    - agg() = calculer des agrégats (avg, count, max, min)
    
    Args:
        df_note : DataFrame des notes
        df_matiere : DataFrame des matières
        
    Returns:
        DataFrame FAIT_Performance_Etudiant_Matiere
    """
    print("🔄 Transformation de FAIT_Performance_Etudiant_Matiere...")
    
    df_fait = (
        df_note
        # 1. Joindre avec Matiere pour avoir le semestre et credit
        .join(
            df_matiere,
            df_note["id_matiere"] == df_matiere["id_matiere"],
            "inner"
        )
        # 2. Filtrer les notes nulles
        .filter(df_note["note"].isNotNull())
        # 3. Regrouper par étudiant + matière + semestre
        .groupBy(
            df_note["matricule_etu"],
            df_note["id_matiere"],
            df_matiere["semestre"]
        )
        # 4. Calculer les agrégats
        .agg(
            # Moyenne des notes, arrondie à 2 décimales
            spark_round(avg(df_note["note"]), 2).alias("moyenne_note"),
            # Nombre d'évaluations
            count(df_note["note"]).alias("nb_evaluations"),
            # Note maximale
            spark_max(df_note["note"]).alias("note_max"),
            # Note minimale
            spark_min(df_note["note"]).alias("note_min"),
            # Crédit (on prend le max car c'est le même pour tous)
            spark_max(df_matiere["credit"]).alias("credit")
        )
    )
    
    print(f"   → {df_fait.count()} lignes dans FAIT_Performance_Etudiant_Matiere")
    return df_fait


def transformer_fait_bilan_semestriel(df_note, df_matiere):
    """
    Crée FAIT_Bilan_Semestriel : vue d'ensemble par étudiant
    et par semestre.
    
    CALCULS EFFECTUÉS :
    - Moyenne générale du semestre
    - Total des crédits inscrits
    - Total des crédits validés (note >= 10)
    - Nombre de matières inscrites
    - Nombre de matières validées (note >= 10)
    - Taux de réussite = matières validées / matières totales × 100
    
    Note >= 10 = matière validée (convention française)
    """
    print("🔄 Transformation de FAIT_Bilan_Semestriel...")
    
    # D'abord, calculer la moyenne par étudiant et matière
    df_moy_par_matiere = (
        df_note
        .join(
            df_matiere,
            df_note["id_matiere"] == df_matiere["id_matiere"],
            "inner"
        )
        .filter(df_note["note"].isNotNull())
        .groupBy(
            df_note["matricule_etu"],
            df_note["id_matiere"],
            df_matiere["semestre"],
            df_matiere["credit"]
        )
        .agg(
            avg(df_note["note"]).alias("moyenne_matiere")
        )
        # Ajouter une colonne : matière validée si moyenne >= 10
        .withColumn(
            "est_validee",
            when(col("moyenne_matiere") >= 10, lit(1)).otherwise(lit(0))
        )
        # Ajouter les crédits validés (credit si validé, 0 sinon)
        .withColumn(
            "credits_valides",
            when(col("est_validee") == 1, col("credit")).otherwise(lit(0))
        )
    )
    
    # Puis agréger au niveau semestre
    df_fait = (
        df_moy_par_matiere
        .groupBy("matricule_etu", "semestre")
        .agg(
            spark_round(avg("moyenne_matiere"), 2).alias("moyenne_generale"),
            spark_sum("credit").cast("int").alias("total_credits_inscrits"),
            spark_sum("credits_valides").cast("int").alias("total_credits_valides"),
            count("id_matiere").cast("int").alias("nb_matieres"),
            spark_sum("est_validee").cast("int").alias("nb_matieres_validees"),
        )
        # Calculer le taux de réussite
        .withColumn(
            "taux_reussite",
            spark_round(
                (col("nb_matieres_validees") / col("nb_matieres")) * 100,
                2
            )
        )
    )
    
    print(f"   → {df_fait.count()} lignes dans FAIT_Bilan_Semestriel")
    return df_fait


def transformer_fait_performance_matiere(df_note, df_matiere):
    """
    Crée FAIT_Performance_Matiere : analyse par matière + professeur.
    
    Permet de répondre à :
    - Quelle est la moyenne de la classe par matière ?
    - Quel professeur a le meilleur taux de réussite ?
    - Quelle matière est la plus difficile ?
    """
    print("🔄 Transformation de FAIT_Performance_Matiere...")
    
    df_fait = (
        df_note
        .join(
            df_matiere,
            df_note["id_matiere"] == df_matiere["id_matiere"],
            "inner"
        )
        .filter(df_note["note"].isNotNull())
        .groupBy(
            df_note["id_matiere"],
            df_matiere["matricule_prof"],
            df_matiere["semestre"]
        )
        .agg(
            # Moyenne de la classe
            spark_round(avg(df_note["note"]), 2).alias("moyenne_classe"),
            # Nombre d'étudiants évalués
            count(df_note["matricule_etu"]).alias("nb_etudiants_evalues"),
            # Nombre d'étudiants ayant validé (note >= 10)
            spark_sum(
                when(df_note["note"] >= 10, lit(1)).otherwise(lit(0))
            ).alias("nb_etudiants_ayant_valide"),
            # Note max et min de la classe
            spark_max(df_note["note"]).alias("note_max_classe"),
            spark_min(df_note["note"]).alias("note_min_classe"),
        )
        # Taux de réussite de la classe
        .withColumn(
            "taux_reussite_classe",
            spark_round(
                (col("nb_etudiants_ayant_valide") / col("nb_etudiants_evalues")) * 100,
                2
            )
        )
    )
    
    print(f"   → {df_fait.count()} lignes dans FAIT_Performance_Matiere")
    return df_fait


# ============================================================
# FONCTION PRINCIPALE
# ============================================================

def executer_etl_faits():
    """
    Exécute le pipeline ETL complet pour les tables de faits.
    
    PRÉREQUIS : Les dimensions doivent être chargées AVANT !
    (etl_dimensions.py doit avoir été exécuté en premier)
    """
    print("=" * 60)
    print("🚀 DÉBUT DU PIPELINE ETL - TABLES DE FAITS")
    print("=" * 60)
    
    spark = creer_session_spark()
    
    try:
        # ------- EXTRACTION -------
        df_note = extraire_table_postgres(spark, "note")
        df_matiere = extraire_table_postgres(spark, "matiere")
        
        # ------- TRANSFORMATION -------
        fait_note = transformer_fait_note(df_note, df_matiere)
        fait_perf_etu_mat = transformer_fait_performance_etudiant_matiere(
            df_note, df_matiere
        )
        fait_bilan = transformer_fait_bilan_semestriel(df_note, df_matiere)
        fait_perf_mat = transformer_fait_performance_matiere(df_note, df_matiere)
        
        # Aperçu pour vérification
        print("\n📋 Aperçu de FAIT_Note :")
        fait_note.show(5, truncate=False)
        
        print("📋 Aperçu de FAIT_Bilan_Semestriel :")
        fait_bilan.show(5, truncate=False)
        
        # ------- CHARGEMENT -------
        charger_dans_sqlserver(fait_note, "FAIT_Note")
        charger_dans_sqlserver(fait_perf_etu_mat, "FAIT_Performance_Etudiant_Matiere")
        charger_dans_sqlserver(fait_bilan, "FAIT_Bilan_Semestriel")
        charger_dans_sqlserver(fait_perf_mat, "FAIT_Performance_Matiere")
        
        print("\n" + "=" * 60)
        print("✅ PIPELINE FAITS TERMINÉ AVEC SUCCÈS !")
        print("=" * 60)
        
    except Exception as e:
        print(f"\n❌ ERREUR dans le pipeline : {str(e)}")
        raise
        
    finally:
        spark.stop()
        print("🔒 Session Spark fermée.")


if __name__ == "__main__":
    executer_etl_faits()
