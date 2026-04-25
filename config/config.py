import os

# -------------------------------------------------------
# CONNEXION POSTGRESQL (SOURCE - Base OLTP)
# -------------------------------------------------------
# C'est la base de donnees operationnelle qui contient
# les donnees brutes des etudiants, professeurs, notes...

POSTGRES_CONFIG = {
    "host": os.getenv("PG_HOST", "localhost"),
    "port": os.getenv("PG_PORT", "5432"),
    "database": os.getenv("PG_DATABASE", "force_n"),
    "user": os.getenv("PG_USER", "postgres"),
    "password": os.getenv("PG_PASSWORD", "Admin"),
}

# URL JDBC pour PySpark - format requis pour se connecter a PostgreSQL
POSTGRES_JDBC_URL = (
    f"jdbc:postgresql://{POSTGRES_CONFIG['host']}:"
    f"{POSTGRES_CONFIG['port']}/"
    f"{POSTGRES_CONFIG['database']}"
)

# Proprietes de connexion PostgreSQL pour PySpark
# (identifiants + driver Java a utiliser)
POSTGRES_PROPERTIES = {
    "user": POSTGRES_CONFIG["user"],
    "password": POSTGRES_CONFIG["password"],
    "driver": "org.postgresql.Driver",
}


# -------------------------------------------------------
# CONNEXION SQL SERVER (CIBLE - Data Warehouse)
# -------------------------------------------------------
# C'est la base decisionnelle qui contiendra les donnees
# transformees et agregees (dimensions + tables de faits).

SQLSERVER_CONFIG = {
    "host": os.getenv("MSSQL_HOST", "localhost"),
    "port": os.getenv("MSSQL_PORT", "1433"),
    "database": os.getenv("MSSQL_DATABASE", "fode_bi"),
    "user": os.getenv("MSSQL_USER", "sa"),
    "password": os.getenv("MSSQL_PASSWORD", "Admin"),
}

# URL JDBC pour SQL Server
# encrypt=false et trustServerCertificate=true pour eviter
# les erreurs de certificat SSL en environnement local
SQLSERVER_JDBC_URL = (
    f"jdbc:sqlserver://{SQLSERVER_CONFIG['host']}:"
    f"{SQLSERVER_CONFIG['port']};"
    f"databaseName={SQLSERVER_CONFIG['database']};"
    f"encrypt=false;"
    f"trustServerCertificate=true"
)

# Proprietes de connexion SQL Server pour PySpark
SQLSERVER_PROPERTIES = {
    "user": SQLSERVER_CONFIG["user"],
    "password": SQLSERVER_CONFIG["password"],
    "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver",
}


# -------------------------------------------------------
# CHEMINS DES DRIVERS JDBC
# -------------------------------------------------------
# PySpark a besoin de fichiers .jar pour communiquer
# avec les bases de donnees via JDBC.
# Ces fichiers doivent etre places dans le dossier jars/

JDBC_JARS_DIR = os.path.join(os.path.dirname(__file__), "..", "jars")

# Driver PostgreSQL
POSTGRES_JAR = os.path.join(JDBC_JARS_DIR, "postgresql-42.7.10.jar")

# Driver SQL Server
SQLSERVER_JAR = os.path.join(JDBC_JARS_DIR, "mssql-jdbc-13.4.0.jre8.jar")


# -------------------------------------------------------
# CONFIGURATION SPARK
# -------------------------------------------------------
SPARK_CONFIG = {
    "app_name": "ETL_Notes_Etudiants",
    "master": "local[*]",   # local[*] = utilise tous les coeurs CPU
}
