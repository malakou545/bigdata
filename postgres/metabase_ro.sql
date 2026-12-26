-- Role PostgreSQL en lecture seule pour Metabase sur le schema gold.*
-- Idempotent : fonctionne sur une installation neuve comme existante.
-- Usage :
--   psql -U aml -d bank -v mb_pass="$METABASE_RO_PASSWORD" -f postgres/metabase_ro.sql
-- Le mot de passe vient de .env (METABASE_RO_PASSWORD), jamais commite.

-- 1. Role (creation si absent)
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'metabase_ro') THEN
        CREATE ROLE metabase_ro LOGIN;
    END IF;
END
$$;

ALTER ROLE metabase_ro WITH LOGIN PASSWORD :'mb_pass';

-- 2. Lecture seule sur le schema de restitution
GRANT USAGE ON SCHEMA gold TO metabase_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA gold TO metabase_ro;

-- 3. Les tables gold.* sont recreees a chaque resync (JDBC overwrite =
--    DROP+CREATE par l'utilisateur aml) : les grants par table sauteraient.
--    Les privileges par defaut les recreent automatiquement.
ALTER DEFAULT PRIVILEGES FOR ROLE aml IN SCHEMA gold
    GRANT SELECT ON TABLES TO metabase_ro;
