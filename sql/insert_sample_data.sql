-- ============================================================
-- insert_sample_data.sql
-- Données de test pour la base PostgreSQL (OLTP)
-- ============================================================

-- -------------------------------------------------------
-- 1. INSERTION DES ÉTUDIANTS (10 étudiants)
-- -------------------------------------------------------

INSERT INTO Etudiant (nom, prenom, email, adresse, telephone) VALUES
('DIALLO', 'Mamadou', 'mamadou.diallo@univ.edu', '12 Rue de Conakry', '+224 621 00 01'),
('BAH', 'Fatoumata', 'fatoumata.bah@univ.edu', '5 Avenue de la Liberté', '+224 621 00 02'),
('CAMARA', 'Ibrahima', 'ibrahima.camara@univ.edu', '8 Boulevard du Commerce', '+224 621 00 03'),
('SOUMAH', 'Aissatou', 'aissatou.soumah@univ.edu', '20 Rue Sandervalia', '+224 621 00 04'),
('BARRY', 'Ousmane', 'ousmane.barry@univ.edu', '3 Quartier Matam', '+224 621 00 05'),
('SYLLA', 'Mariama', 'mariama.sylla@univ.edu', '15 Rue de Donka', '+224 621 00 06'),
('CONDE', 'Alpha', 'alpha.conde@univ.edu', '7 Avenue de la République', '+224 621 00 07'),
('TOURE', 'Kadiatou', 'kadiatou.toure@univ.edu', '22 Quartier Almamya', '+224 621 00 08'),
('KEITA', 'Mohamed', 'mohamed.keita@univ.edu', '9 Rue du Port', '+224 621 00 09'),
('BANGOURA', 'Aminata', 'aminata.bangoura@univ.edu', '14 Boulevard Treich', '+224 621 00 10');


-- -------------------------------------------------------
-- 2. INSERTION DES PROFESSEURS (5 professeurs)
-- -------------------------------------------------------

INSERT INTO Professeur (nom, prenom, email, specialite) VALUES
('KABA', 'Sékou', 'sekou.kaba@univ.edu', 'Bases de données'),
('CAMARA', 'Mamby', 'mamby.camara@univ.edu', 'Programmation'),
('DIALLO', 'Thierno', 'thierno.diallo@univ.edu', 'Réseaux'),
('SOW', 'Abdoulaye', 'abdoulaye.sow@univ.edu', 'Mathématiques'),
('BAH', 'Hawa', 'hawa.bah@univ.edu', 'Statistiques');


-- -------------------------------------------------------
-- 3. INSERTION DES MATIÈRES (8 matières sur 4 semestres)
-- -------------------------------------------------------

INSERT INTO Matiere (nom_matiere, credit, semestre, matricule_prof) VALUES
('SQL et Bases de données', 4, 1, 1),
('Python', 3, 1, 2),
('Réseaux informatiques', 3, 1, 3),
('Algèbre linéaire', 4, 2, 4),
('Statistiques descriptives', 3, 2, 5),
('Java', 4, 3, 2),
('Administration BDD', 3, 3, 1),
('Probabilités', 3, 4, 5);


-- -------------------------------------------------------
-- 4. INSERTION DES NOTES (évaluations variées)
-- -------------------------------------------------------
-- Chaque étudiant a plusieurs notes dans plusieurs matières

-- Semestre 1 - SQL et BDD (matiere 1)
INSERT INTO Note (note, date_evaluation, matricule_etu, id_matiere) VALUES
(14.50, '2024-01-15', 1, 1),
(12.00, '2024-01-15', 2, 1),
(16.75, '2024-01-15', 3, 1),
(8.50,  '2024-01-15', 4, 1),
(15.00, '2024-01-15', 5, 1),
(11.25, '2024-01-15', 6, 1),
(13.00, '2024-01-15', 7, 1),
(17.50, '2024-01-15', 8, 1),
(9.75,  '2024-01-15', 9, 1),
(14.00, '2024-01-15', 10, 1);

-- Semestre 1 - Python (matiere 2)
INSERT INTO Note (note, date_evaluation, matricule_etu, id_matiere) VALUES
(16.00, '2024-02-10', 1, 2),
(13.50, '2024-02-10', 2, 2),
(15.25, '2024-02-10', 3, 2),
(10.00, '2024-02-10', 4, 2),
(17.00, '2024-02-10', 5, 2),
(12.75, '2024-02-10', 6, 2),
(14.50, '2024-02-10', 7, 2),
(18.00, '2024-02-10', 8, 2),
(7.50,  '2024-02-10', 9, 2),
(11.00, '2024-02-10', 10, 2);

-- Semestre 1 - Réseaux (matiere 3)
INSERT INTO Note (note, date_evaluation, matricule_etu, id_matiere) VALUES
(13.00, '2024-03-05', 1, 3),
(11.50, '2024-03-05', 2, 3),
(14.00, '2024-03-05', 3, 3),
(9.25,  '2024-03-05', 4, 3),
(16.50, '2024-03-05', 5, 3),
(10.75, '2024-03-05', 6, 3),
(12.25, '2024-03-05', 7, 3),
(15.75, '2024-03-05', 8, 3),
(8.00,  '2024-03-05', 9, 3),
(13.50, '2024-03-05', 10, 3);

-- Semestre 2 - Algèbre linéaire (matiere 4)
INSERT INTO Note (note, date_evaluation, matricule_etu, id_matiere) VALUES
(12.50, '2024-06-10', 1, 4),
(10.00, '2024-06-10', 2, 4),
(15.50, '2024-06-10', 3, 4),
(7.00,  '2024-06-10', 4, 4),
(14.25, '2024-06-10', 5, 4),
(9.50,  '2024-06-10', 6, 4),
(11.75, '2024-06-10', 7, 4),
(16.00, '2024-06-10', 8, 4),
(6.50,  '2024-06-10', 9, 4),
(13.00, '2024-06-10', 10, 4);

-- Semestre 2 - Statistiques (matiere 5)
INSERT INTO Note (note, date_evaluation, matricule_etu, id_matiere) VALUES
(15.00, '2024-07-01', 1, 5),
(14.00, '2024-07-01', 2, 5),
(17.25, '2024-07-01', 3, 5),
(11.50, '2024-07-01', 4, 5),
(16.00, '2024-07-01', 5, 5),
(13.25, '2024-07-01', 6, 5),
(12.50, '2024-07-01', 7, 5),
(18.50, '2024-07-01', 8, 5),
(10.00, '2024-07-01', 9, 5),
(14.75, '2024-07-01', 10, 5);

-- Semestre 3 - Java (matiere 6)
INSERT INTO Note (note, date_evaluation, matricule_etu, id_matiere) VALUES
(13.50, '2024-11-15', 1, 6),
(12.00, '2024-11-15', 2, 6),
(16.00, '2024-11-15', 3, 6),
(9.00,  '2024-11-15', 4, 6),
(15.50, '2024-11-15', 5, 6),
(11.00, '2024-11-15', 6, 6),
(14.00, '2024-11-15', 7, 6),
(17.25, '2024-11-15', 8, 6),
(8.50,  '2024-11-15', 9, 6),
(12.50, '2024-11-15', 10, 6);

-- Semestre 3 - Admin BDD (matiere 7)
INSERT INTO Note (note, date_evaluation, matricule_etu, id_matiere) VALUES
(14.00, '2024-12-01', 1, 7),
(11.50, '2024-12-01', 2, 7),
(15.75, '2024-12-01', 3, 7),
(8.25,  '2024-12-01', 4, 7),
(16.25, '2024-12-01', 5, 7),
(10.50, '2024-12-01', 6, 7),
(13.25, '2024-12-01', 7, 7),
(17.00, '2024-12-01', 8, 7),
(9.00,  '2024-12-01', 9, 7),
(14.50, '2024-12-01', 10, 7);

-- Semestre 4 - Probabilités (matiere 8)
INSERT INTO Note (note, date_evaluation, matricule_etu, id_matiere) VALUES
(13.75, '2025-03-20', 1, 8),
(12.50, '2025-03-20', 2, 8),
(16.50, '2025-03-20', 3, 8),
(10.25, '2025-03-20', 4, 8),
(15.75, '2025-03-20', 5, 8),
(11.75, '2025-03-20', 6, 8),
(13.00, '2025-03-20', 7, 8),
(18.25, '2025-03-20', 8, 8),
(7.75,  '2025-03-20', 9, 8),
(14.25, '2025-03-20', 10, 8);
