-- ============================================================
-- create_sqlserver_dw.sql
-- Script de création du Data Warehouse sur SQL Server
-- ============================================================

CREATE DATABASE fode_bi;
GO

USE fode_bi;
GO

-- -------------------------------------------------------
-- TABLES DE DIMENSIONS
-- (Décrivent le "QUI", "QUOI", "QUAND")
-- -------------------------------------------------------

-- Dimension Etudiant : décrit chaque étudiant
CREATE TABLE Dim_Etudiant (
    matricule_etu INT PRIMARY KEY,
    nom VARCHAR(100) NOT NULL,
    prenom VARCHAR(100) NOT NULL,
    email VARCHAR(100),
    adresse VARCHAR(255)
);

-- Dimension Professeur : décrit chaque professeur
CREATE TABLE Dim_Professeur (
    matricule_prof INT PRIMARY KEY,
    nom VARCHAR(100) NOT NULL,
    prenom VARCHAR(100) NOT NULL,
    specialite VARCHAR(100)
);

-- Dimension Matiere : décrit chaque matière enseignée
CREATE TABLE Dim_Matiere (
    id_matiere INT PRIMARY KEY,
    nom_matiere VARCHAR(100) NOT NULL,
    credit_unite INT,
    semestre_par_defaut INT
);

-- Dimension Temps : permet l'analyse temporelle
CREATE TABLE Dim_Temps (
    date_key DATE PRIMARY KEY,
    jour INT NOT NULL,
    mois INT NOT NULL,
    annee INT NOT NULL,
    semestre_annee INT NOT NULL  -- 1 ou 2
);

-- -------------------------------------------------------
-- TABLES DE FAITS
-- (Contiennent les MESURES : notes, moyennes, taux)
-- -------------------------------------------------------

-- Fait Note : grain le plus fin (une ligne = une note)
CREATE TABLE FAIT_Note (
    id_note INT IDENTITY(1,1) PRIMARY KEY,
    date_evaluation DATE REFERENCES Dim_Temps(date_key),
    matricule_etu INT REFERENCES Dim_Etudiant(matricule_etu),
    id_matiere INT REFERENCES Dim_Matiere(id_matiere),
    matricule_prof INT REFERENCES Dim_Professeur(matricule_prof),
    semestre INT,
    note NUMERIC(4,2),
    credit INT
);

-- Fait Performance par étudiant et matière
CREATE TABLE FAIT_Performance_Etudiant_Matiere (
    matricule_etu INT REFERENCES Dim_Etudiant(matricule_etu),
    id_matiere INT REFERENCES Dim_Matiere(id_matiere),
    semestre INT,
    moyenne_note NUMERIC(4,2),
    nb_evaluations INT,
    note_max NUMERIC(4,2),
    note_min NUMERIC(4,2),
    credit INT,
    PRIMARY KEY (matricule_etu, id_matiere, semestre)
);

-- Fait Bilan semestriel par étudiant
CREATE TABLE FAIT_Bilan_Semestriel (
    matricule_etu INT REFERENCES Dim_Etudiant(matricule_etu),
    semestre INT,
    moyenne_generale NUMERIC(4,2),
    total_credits_inscrits INT,
    total_credits_valides INT,
    nb_matieres INT,
    nb_matieres_validees INT,
    taux_reussite NUMERIC(5,2),
    PRIMARY KEY (matricule_etu, semestre)
);

-- Fait Performance par matière et professeur
CREATE TABLE FAIT_Performance_Matiere (
    id_matiere INT REFERENCES Dim_Matiere(id_matiere),
    matricule_prof INT REFERENCES Dim_Professeur(matricule_prof),
    semestre INT,
    moyenne_classe NUMERIC(4,2),
    nb_etudiants_evalues INT,
    nb_etudiants_ayant_valide INT,
    taux_reussite_classe NUMERIC(5,2),
    note_max_classe NUMERIC(4,2),
    note_min_classe NUMERIC(4,2),
    PRIMARY KEY (id_matiere, matricule_prof, semestre)
);
