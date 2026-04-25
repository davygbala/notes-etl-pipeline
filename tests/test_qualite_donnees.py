# ============================================================
# test_qualite_donnees.py
# ============================================================
# Script de tests de qualité des données.
#
# QU'EST-CE QUE LE CONTRÔLE QUALITÉ EN DATA ENGINEERING ?
# ========================================================
# Après chaque chargement ETL, on vérifie que :
#   1. Les données sont COMPLÈTES (pas de tables vides)
#   2. Les données sont UNIQUES (pas de doublons)
#   3. Les données sont COHÉRENTES (valeurs dans les bornes)
#   4. Les données sont INTÈGRES (clés étrangères valides)
#
# C'est comme un contrôle qualité en usine : on vérifie
# chaque produit avant de le livrer au client.
# ============================================================

import sys
import os

sys.path.append(os.path.join(os.path.dirname(__file__), ".."))

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, countDistinct
from config.config import (
    SQLSERVER_JDBC_URL, SQLSERVER_PROPERTIES,
    POSTGRES_JAR, SQLSERVER_JAR,
    SPARK_CONFIG
)


def creer_session_spark():
    """Crée la session Spark pour les tests."""
    spark = (
        SparkSession.builder
        .appName("Tests_Qualite_DW")
        .master("local[*]")
        .config("spark.jars", f"{POSTGRES_JAR},{SQLSERVER_JAR}")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def lire_table_dw(spark, nom_table):
    """Lit une table depuis le Data Warehouse SQL Server."""
    return (
        spark.read.format("jdbc")
        .option("url", SQLSERVER_JDBC_URL)
        .option("dbtable", nom_table)
        .options(**SQLSERVER_PROPERTIES)
        .load()
    )


# ============================================================
# TEST 1 : Vérifier que les tables ne sont pas vides
# ============================================================
def test_tables_non_vides(spark):
    """
    Vérifie que chaque table du DW contient des données.
    
    Une table vide après un ETL = problème d'extraction
    ou de transformation.
    """
    print("\n🧪 TEST 1 : Tables non vides")
    print("-" * 40)
    
    tables = [
        "Dim_Etudiant", "Dim_Professeur", "Dim_Matiere",
        "Dim_Temps", "FAIT_Note",
        "FAIT_Performance_Etudiant_Matiere",
        "FAIT_Bilan_Semestriel",
        "FAIT_Performance_Matiere"
    ]
    
    tous_ok = True
    for table in tables:
        try:
            df = lire_table_dw(spark, table)
            nb = df.count()
            if nb == 0:
                print(f"   ❌ {table} : VIDE (0 lignes)")
                tous_ok = False
            else:
                print(f"   ✅ {table} : {nb} lignes")
        except Exception as e:
            print(f"   ❌ {table} : ERREUR - {str(e)[:50]}")
            tous_ok = False
    
    return tous_ok


# ============================================================
# TEST 2 : Vérifier l'unicité des clés primaires
# ============================================================
def test_unicite_cles(spark):
    """
    Vérifie qu'il n'y a pas de doublons sur les clés primaires.
    
    Si count() != countDistinct() → il y a des doublons.
    """
    print("\n🧪 TEST 2 : Unicité des clés primaires")
    print("-" * 40)
    
    tests = [
        ("Dim_Etudiant", "matricule_etu"),
        ("Dim_Professeur", "matricule_prof"),
        ("Dim_Matiere", "id_matiere"),
        ("Dim_Temps", "date_key"),
    ]
    
    tous_ok = True
    for table, cle in tests:
        try:
            df = lire_table_dw(spark, table)
            total = df.count()
            distincts = df.select(countDistinct(col(cle))).first()[0]
            
            if total == distincts:
                print(f"   ✅ {table}.{cle} : pas de doublons")
            else:
                print(f"   ❌ {table}.{cle} : {total - distincts} doublons !")
                tous_ok = False
        except Exception as e:
            print(f"   ❌ {table} : ERREUR - {str(e)[:50]}")
            tous_ok = False
    
    return tous_ok


# ============================================================
# TEST 3 : Vérifier la cohérence des notes
# ============================================================
def test_coherence_notes(spark):
    """
    Vérifie que toutes les notes sont entre 0 et 20.
    
    Le système de notation français va de 0 à 20.
    Une note hors de cet intervalle = donnée corrompue.
    """
    print("\n🧪 TEST 3 : Cohérence des notes (0-20)")
    print("-" * 40)
    
    try:
        df = lire_table_dw(spark, "FAIT_Note")
        
        # Compter les notes hors limites
        notes_invalides = df.filter(
            (col("note") < 0) | (col("note") > 20)
        ).count()
        
        if notes_invalides == 0:
            print("   ✅ Toutes les notes sont entre 0 et 20")
            return True
        else:
            print(f"   ❌ {notes_invalides} notes hors limites !")
            return False
    except Exception as e:
        print(f"   ❌ ERREUR : {str(e)[:50]}")
        return False


# ============================================================
# TEST 4 : Vérifier l'intégrité référentielle
# ============================================================
def test_integrite_referentielle(spark):
    """
    Vérifie que chaque clé étrangère dans les faits
    correspond à une clé primaire dans les dimensions.
    
    Exemple : chaque matricule_etu dans FAIT_Note doit
    exister dans Dim_Etudiant. Sinon = donnée orpheline.
    """
    print("\n🧪 TEST 4 : Intégrité référentielle")
    print("-" * 40)
    
    tous_ok = True
    
    try:
        df_fait = lire_table_dw(spark, "FAIT_Note")
        df_dim_etu = lire_table_dw(spark, "Dim_Etudiant")
        
        # LEFT ANTI JOIN : trouver les étudiants dans FAIT_Note
        # qui n'existent PAS dans Dim_Etudiant
        orphelins = df_fait.join(
            df_dim_etu,
            df_fait["matricule_etu"] == df_dim_etu["matricule_etu"],
            "left_anti"  # Garde uniquement les non-correspondances
        )
        
        nb_orphelins = orphelins.count()
        if nb_orphelins == 0:
            print("   ✅ FAIT_Note → Dim_Etudiant : intégrité OK")
        else:
            print(f"   ❌ {nb_orphelins} notes sans étudiant correspondant !")
            tous_ok = False
            
    except Exception as e:
        print(f"   ❌ ERREUR : {str(e)[:50]}")
        tous_ok = False
    
    return tous_ok


# ============================================================
# EXÉCUTION DE TOUS LES TESTS
# ============================================================
def executer_tous_les_tests():
    """
    Lance tous les tests de qualité et affiche un résumé.
    """
    print("=" * 50)
    print("🧪 SUITE DE TESTS DE QUALITÉ DES DONNÉES")
    print("=" * 50)
    
    spark = creer_session_spark()
    
    try:
        resultats = {
            "Tables non vides": test_tables_non_vides(spark),
            "Unicité des clés": test_unicite_cles(spark),
            "Cohérence des notes": test_coherence_notes(spark),
            "Intégrité référentielle": test_integrite_referentielle(spark),
        }
        
        # Résumé
        print("\n" + "=" * 50)
        print("📊 RÉSUMÉ DES TESTS")
        print("=" * 50)
        
        nb_ok = sum(1 for v in resultats.values() if v)
        nb_total = len(resultats)
        
        for test, ok in resultats.items():
            status = "✅ PASS" if ok else "❌ FAIL"
            print(f"   {status} - {test}")
        
        print(f"\n   Résultat : {nb_ok}/{nb_total} tests réussis")
        
        if nb_ok == nb_total:
            print("   🎉 Tous les tests sont passés !")
        else:
            print("   ⚠️  Certains tests ont échoué.")
            
    finally:
        spark.stop()


if __name__ == "__main__":
    executer_tous_les_tests()
