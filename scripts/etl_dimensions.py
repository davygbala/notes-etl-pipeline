# ============================================================
# etl_dimensions.py
# ============================================================
# RÔLE : Extraire les données de PostgreSQL, les transformer,
#         et charger les TABLES DE DIMENSIONS dans SQL Server.
#
# QU'EST-CE QU'UNE DIMENSION ?
# ----------------------------
# Une dimension est une table qui décrit un axe d'analyse.
# Exemples : "Qui ?" → Dim_Etudiant, "Quoi ?" → Dim_Matiere,
#            "Quand ?" → Dim_Temps.
# Les dimensions ne contiennent PAS de mesures chiffrées,
# mais des attributs descriptifs (nom, email, spécialité...).
#
# POURQUOI CHARGER LES DIMENSIONS EN PREMIER ?
# --------------------------------------------
# Les tables de faits contiennent des clés étrangères vers
# les dimensions. Il faut donc que les dimensions existent
# AVANT de charger les faits.
# ============================================================

import sys
import os

# Ajouter le dossier parent au path pour importer la config
sys.path.append(os.path.join(os.path.dirname(__file__), ".."))

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, year, month, dayofmonth,
    when, trim, upper, lower,
    lit, coalesce
)
from config.config import (
    POSTGRES_JDBC_URL, POSTGRES_PROPERTIES,
    SQLSERVER_JDBC_URL, SQLSERVER_PROPERTIES,
    POSTGRES_JAR, SQLSERVER_JAR,
    SPARK_CONFIG
)


# ============================================================
# ÉTAPE 1 : CRÉER LA SESSION SPARK
# ============================================================
# SparkSession est le point d'entrée de PySpark.
# C'est comme "ouvrir" PySpark pour pouvoir travailler.
# On doit lui donner les fichiers .jar (drivers JDBC)
# pour qu'il puisse parler à PostgreSQL et SQL Server.

def creer_session_spark():
    """
    Crée et configure une session Spark avec les drivers JDBC.
    
    Returns:
        SparkSession : session Spark prête à l'emploi
    """
    spark = (
        SparkSession.builder
        # Nom de l'application (visible dans l'interface Spark)
        .appName(SPARK_CONFIG["app_name"] + "_Dimensions")
        # Mode d'exécution : local[*] = tous les cœurs CPU
        .master(SPARK_CONFIG["master"])
        # Ajouter les drivers JDBC pour PostgreSQL et SQL Server
        # Sans ces .jar, Spark ne peut pas se connecter aux BDD
        .config(
            "spark.jars",
            f"{POSTGRES_JAR},{SQLSERVER_JAR}"
        )
        # Augmenter la mémoire allouée au driver Spark
        .config("spark.driver.memory", "2g")
        .getOrCreate()
    )
    
    # Réduire la verbosité des logs (WARN au lieu de INFO)
    spark.sparkContext.setLogLevel("WARN")
    
    print("✅ Session Spark créée avec succès !")
    return spark


# ============================================================
# ÉTAPE 2 : FONCTIONS D'EXTRACTION (le "E" de ETL)
# ============================================================
# Extraction = lire les données depuis la SOURCE (PostgreSQL).
# On utilise JDBC : un protocole standard Java pour parler
# aux bases de données. PySpark utilise JDBC en interne.

def extraire_table_postgres(spark, nom_table):
    """
    Lit une table entière depuis PostgreSQL via JDBC.
    
    Comment ça marche ?
    1. spark.read → on prépare une lecture
    2. .format("jdbc") → on dit à Spark d'utiliser JDBC
    3. .option("url", ...) → l'adresse de la base
    4. .option("dbtable", ...) → le nom de la table à lire
    5. .options(**props) → user, password, driver
    6. .load() → on lance la lecture !
    
    Args:
        spark : session Spark active
        nom_table : nom de la table PostgreSQL à lire
        
    Returns:
        DataFrame Spark contenant les données de la table
    """
    print(f"📥 Extraction de la table '{nom_table}' depuis PostgreSQL...")
    
    df = (
        spark.read
        .format("jdbc")                          # Protocole JDBC
        .option("url", POSTGRES_JDBC_URL)        # URL de la BDD
        .option("dbtable", nom_table)            # Nom de la table
        .options(**POSTGRES_PROPERTIES)           # User + password + driver
        .load()                                  # Exécuter la lecture
    )
    
    # Afficher combien de lignes on a récupéré
    nb_lignes = df.count()
    print(f"   → {nb_lignes} lignes extraites de '{nom_table}'")
    
    return df


# ============================================================
# ÉTAPE 3 : FONCTIONS DE TRANSFORMATION (le "T" de ETL)
# ============================================================
# Transformation = nettoyer et restructurer les données
# pour qu'elles correspondent au format du Data Warehouse.

def transformer_dim_etudiant(df_etudiant):
    """
    Transforme les données brutes des étudiants en Dim_Etudiant.
    
    Transformations appliquées :
    1. Sélectionner uniquement les colonnes utiles pour le DW
       (on ne garde pas 'telephone' car pas utile pour l'analyse)
    2. Nettoyer les noms : supprimer les espaces inutiles
    3. Normaliser : mettre les noms en MAJUSCULES pour cohérence
    4. Gérer les valeurs nulles : remplacer par une valeur par défaut
    
    Args:
        df_etudiant : DataFrame brut depuis PostgreSQL
        
    Returns:
        DataFrame transformé, prêt pour Dim_Etudiant
    """
    print("🔄 Transformation de Dim_Etudiant...")
    
    df_dim = (
        df_etudiant
        # 1. Sélectionner les colonnes nécessaires
        .select(
            col("matricule_etu"),           # Clé primaire
            col("nom"),                      # Nom de famille
            col("prenom"),                   # Prénom
            col("email"),                    # Email
            col("adresse")                   # Adresse
        )
        # 2. Nettoyer les espaces inutiles (avant/après le texte)
        # trim(" Jean ") → "Jean"
        .withColumn("nom", trim(col("nom")))
        .withColumn("prenom", trim(col("prenom")))
        # 3. Mettre les noms en majuscules pour uniformiser
        # upper("diallo") → "DIALLO"
        .withColumn("nom", upper(col("nom")))
        # 4. Gérer les valeurs nulles
        # coalesce prend la première valeur non-nulle
        # Si adresse est NULL → remplacer par "Non renseignée"
        .withColumn(
            "adresse",
            coalesce(col("adresse"), lit("Non renseignée"))
        )
        .withColumn(
            "email",
            coalesce(col("email"), lit("non.renseigne@univ.edu"))
        )
    )
    
    print(f"   → {df_dim.count()} étudiants transformés")
    return df_dim


def transformer_dim_professeur(df_professeur):
    """
    Transforme les données brutes des professeurs en Dim_Professeur.
    
    On ne garde que 4 colonnes : matricule, nom, prenom, specialite.
    Le Data Warehouse n'a pas besoin de l'email du professeur
    car ce n'est pas un axe d'analyse pertinent.
    
    Args:
        df_professeur : DataFrame brut depuis PostgreSQL
        
    Returns:
        DataFrame transformé, prêt pour Dim_Professeur
    """
    print("🔄 Transformation de Dim_Professeur...")
    
    df_dim = (
        df_professeur
        .select(
            col("matricule_prof"),
            col("nom"),
            col("prenom"),
            col("specialite")
        )
        # Nettoyer et normaliser les noms
        .withColumn("nom", upper(trim(col("nom"))))
        .withColumn("prenom", trim(col("prenom")))
        # Si spécialité non renseignée → "Non spécifiée"
        .withColumn(
            "specialite",
            coalesce(col("specialite"), lit("Non spécifiée"))
        )
    )
    
    print(f"   → {df_dim.count()} professeurs transformés")
    return df_dim


def transformer_dim_matiere(df_matiere):
    """
    Transforme les données brutes des matières en Dim_Matiere.
    
    ATTENTION : Dans le Data Warehouse, la table Dim_Matiere
    a des noms de colonnes différents de la source !
    - 'credit' → 'credit_unite'
    - 'semestre' → 'semestre_par_defaut'
    
    C'est normal : le DW a son propre schéma, adapté à l'analyse.
    
    Args:
        df_matiere : DataFrame brut depuis PostgreSQL
        
    Returns:
        DataFrame transformé, prêt pour Dim_Matiere
    """
    print("🔄 Transformation de Dim_Matiere...")
    
    df_dim = (
        df_matiere
        .select(
            col("id_matiere"),
            col("nom_matiere"),
            # Renommer 'credit' → 'credit_unite' (nom dans le DW)
            col("credit").alias("credit_unite"),
            # Renommer 'semestre' → 'semestre_par_defaut'
            col("semestre").alias("semestre_par_defaut")
        )
        # Nettoyer le nom de la matière
        .withColumn("nom_matiere", trim(col("nom_matiere")))
    )
    
    print(f"   → {df_dim.count()} matières transformées")
    return df_dim


def transformer_dim_temps(df_note):
    """
    Crée la dimension Temps à partir des dates d'évaluation.
    
    QU'EST-CE QUE LA DIMENSION TEMPS ?
    -----------------------------------
    C'est une table spéciale qui décompose chaque date en
    composants analysables : jour, mois, année, semestre.
    
    Pourquoi ? Parce qu'en analyse décisionnelle, on veut
    pouvoir dire : "Quelle est la moyenne au semestre 1 ?"
    ou "Comment évoluent les notes par année ?"
    
    La dimension temps est CALCULÉE, pas extraite directement.
    On la génère à partir des dates existantes dans les notes.
    
    Args:
        df_note : DataFrame des notes (contient date_evaluation)
        
    Returns:
        DataFrame Dim_Temps avec colonnes : date_key, jour, mois,
        annee, semestre_annee
    """
    print("🔄 Génération de Dim_Temps...")
    
    df_dim = (
        df_note
        # 1. Extraire les dates uniques (pas de doublons)
        .select(col("date_evaluation")).distinct()
        # 2. Supprimer les lignes où la date est NULL
        .filter(col("date_evaluation").isNotNull())
        # 3. Renommer en 'date_key' (nom dans le DW)
        .withColumnRenamed("date_evaluation", "date_key")
        # 4. Décomposer la date en composants
        # dayofmonth('2024-01-15') → 15
        .withColumn("jour", dayofmonth(col("date_key")))
        # month('2024-01-15') → 1
        .withColumn("mois", month(col("date_key")))
        # year('2024-01-15') → 2024
        .withColumn("annee", year(col("date_key")))
        # 5. Calculer le semestre de l'année (1 ou 2)
        # Janvier-Juin → Semestre 1 | Juillet-Décembre → Semestre 2
        # when() est l'équivalent d'un IF/ELSE en SQL
        .withColumn(
            "semestre_annee",
            when(col("mois") <= 6, lit(1))  # Mois 1-6 → Sem. 1
            .otherwise(lit(2))              # Mois 7-12 → Sem. 2
        )
    )
    
    print(f"   → {df_dim.count()} dates uniques dans Dim_Temps")
    return df_dim


# ============================================================
# ÉTAPE 4 : FONCTIONS DE CHARGEMENT (le "L" de ETL)
# ============================================================
# Chargement = écrire les données transformées dans la CIBLE
# (SQL Server Data Warehouse).

def charger_dans_sqlserver(df, nom_table, mode="overwrite"):
    """
    Écrit un DataFrame Spark dans une table SQL Server via JDBC.
    
    Modes d'écriture :
    - "overwrite" : supprime l'ancienne table et recrée
      → Utilisé pour les dimensions (rechargement complet)
    - "append" : ajoute les données à la table existante
      → Utilisé quand on veut garder l'historique
    - "ignore" : ne fait rien si la table existe déjà
    - "error" : erreur si la table existe (par défaut)
    
    Args:
        df : DataFrame Spark à écrire
        nom_table : nom de la table cible dans SQL Server
        mode : mode d'écriture (overwrite/append/ignore/error)
    """
    print(f"📤 Chargement de '{nom_table}' dans SQL Server ({mode})...")
    
    (
        df.write
        .format("jdbc")                          # Protocole JDBC
        .option("url", SQLSERVER_JDBC_URL)        # URL SQL Server
        .option("dbtable", nom_table)             # Table cible
        .options(**SQLSERVER_PROPERTIES)           # User + password + driver
        .mode(mode)                               # Mode d'écriture
        .save()                                   # Exécuter l'écriture
    )
    
    print(f"   ✅ '{nom_table}' chargée avec succès !")


# ============================================================
# ÉTAPE 5 : ORCHESTRATION (fonction principale)
# ============================================================
# Cette fonction coordonne tout le processus ETL
# pour les tables de dimensions.

def executer_etl_dimensions():
    """
    Fonction principale qui exécute le pipeline ETL complet
    pour les tables de dimensions.
    
    Ordre d'exécution :
    1. Créer la session Spark
    2. Extraire les données depuis PostgreSQL
    3. Transformer les données
    4. Charger dans SQL Server
    5. Fermer la session Spark
    """
    print("=" * 60)
    print("🚀 DÉBUT DU PIPELINE ETL - DIMENSIONS")
    print("=" * 60)
    
    # ------- INITIALISATION -------
    spark = creer_session_spark()
    
    try:
        # ------- EXTRACTION -------
        # Lire les 4 tables depuis PostgreSQL
        df_etudiant = extraire_table_postgres(spark, "etudiant")
        df_professeur = extraire_table_postgres(spark, "professeur")
        df_matiere = extraire_table_postgres(spark, "matiere")
        df_note = extraire_table_postgres(spark, "note")
        
        # ------- TRANSFORMATION -------
        # Transformer chaque table en dimension
        dim_etudiant = transformer_dim_etudiant(df_etudiant)
        dim_professeur = transformer_dim_professeur(df_professeur)
        dim_matiere = transformer_dim_matiere(df_matiere)
        dim_temps = transformer_dim_temps(df_note)
        
        # (Optionnel) Afficher un aperçu pour vérification
        print("\n📋 Aperçu de Dim_Etudiant :")
        dim_etudiant.show(5, truncate=False)
        
        print("📋 Aperçu de Dim_Temps :")
        dim_temps.show(5, truncate=False)
        
        # ------- CHARGEMENT -------
        # ⚠️ ORDRE IMPORTANT : dimensions AVANT faits !
        charger_dans_sqlserver(dim_etudiant, "Dim_Etudiant")
        charger_dans_sqlserver(dim_professeur, "Dim_Professeur")
        charger_dans_sqlserver(dim_matiere, "Dim_Matiere")
        charger_dans_sqlserver(dim_temps, "Dim_Temps")
        
        print("\n" + "=" * 60)
        print("✅ PIPELINE DIMENSIONS TERMINÉ AVEC SUCCÈS !")
        print("=" * 60)
        
    except Exception as e:
        # En cas d'erreur, afficher un message clair
        print(f"\n❌ ERREUR dans le pipeline : {str(e)}")
        raise  # Relancer l'erreur pour qu'Airflow la détecte
        
    finally:
        # TOUJOURS fermer la session Spark à la fin
        # (libère la mémoire et les connexions)
        spark.stop()
        print("🔒 Session Spark fermée.")


# ============================================================
# POINT D'ENTRÉE DU SCRIPT
# ============================================================
# Ce bloc s'exécute quand on lance le script directement :
# python etl_dimensions.py

if __name__ == "__main__":
    executer_etl_dimensions()
