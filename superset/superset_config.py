# Configuration Superset : connexion Postgres "core banking / gold"
import os

DATABASE_DIALECT = "postgresql"
DATABASE_USER = os.getenv("DATABASE_USER", "aml")
DATABASE_PASSWORD = os.getenv("DATABASE_PASSWORD", "aml")
DATABASE_HOST = os.getenv("DATABASE_HOST", "postgres")
DATABASE_DB = os.getenv("DATABASE_DB", "bank")
DATABASE_PORT = int(os.getenv("DATABASE_PORT", "5432"))

SQLALCHEMY_DATABASE_URI = (
    f"postgresql://{DATABASE_USER}:{DATABASE_PASSWORD}"
    f"@{DATABASE_HOST}:{DATABASE_PORT}/{DATABASE_DB}"
)

# Autorise la connexion aux schemas gold / public pour les datasets
FEATURE_FLAGS = {
    "ENABLE_TEMPLATE_PROCESSING": True,
}

# Desactive les verifications CSRF agressives en demo locale
WTF_CSRF_ENABLED = True
