-- Base de donnees core banking (source CDC via Debezium)
-- Contient des donnees personnelles => fait l'objet de mesures RGPD (pseudonymisation en Silver).

-- Schema de restitution pour Superset (sync depuis Gold)
CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS clients (
    id            BIGSERIAL PRIMARY KEY,
    client_ref    VARCHAR(32) NOT NULL UNIQUE,   -- identifiant métier
    full_name     VARCHAR(120),                  -- DONNEE PERSONNELLE
    email         VARCHAR(160),                  -- DONNEE PERSONNELLE
    phone         VARCHAR(32),                   -- DONNEE PERSONNELLE
    birth_date    DATE,
    country       VARCHAR(2),
    risk_rating   VARCHAR(10) DEFAULT 'LOW',     -- LOW / MEDIUM / HIGH
    kyc_status    VARCHAR(10) DEFAULT 'VERIFIED',
    created_at    TIMESTAMPTZ DEFAULT now(),
    updated_at    TIMESTAMPTZ DEFAULT now()
);

CREATE TABLE IF NOT EXISTS accounts (
    id            BIGSERIAL PRIMARY KEY,
    account_ref   VARCHAR(32) NOT NULL UNIQUE,
    client_id     BIGINT REFERENCES clients(id),
    account_type  VARCHAR(20) DEFAULT 'CHECKING',-- CHECKING / SAVINGS / BUSINESS
    currency      CHAR(3) DEFAULT 'EUR',
    balance       NUMERIC(18,2) DEFAULT 0,
    status        VARCHAR(10) DEFAULT 'ACTIVE',
    opened_at     TIMESTAMPTZ DEFAULT now(),
    updated_at    TIMESTAMPTZ DEFAULT now()
);

-- Virements internationaux : evenements metier temps reel, alimente le lakehouse
CREATE TABLE IF NOT EXISTS wire_transfers (
    id              BIGSERIAL PRIMARY KEY,
    wire_ref        VARCHAR(32) NOT NULL UNIQUE,
    source_account  VARCHAR(32) NOT NULL,
    beneficiary     VARCHAR(120) NOT NULL,
    beneficiary_country VARCHAR(2) NOT NULL,
    amount          NUMERIC(18,2) NOT NULL,
    currency        CHAR(3) DEFAULT 'EUR',
    corridor_risk   VARCHAR(10) DEFAULT 'LOW',
    purpose         VARCHAR(120),
    sent_at         TIMESTAMPTZ DEFAULT now()
);

-- Donnees de reference pour la generation CDC
INSERT INTO clients (client_ref, full_name, email, phone, birth_date, country, risk_rating) VALUES
 ('CLI-0001','Amine Benali','amine.benali@example.fr','+33600000001','1985-03-12','FR','LOW'),
 ('CLI-0002','Sara Mansouri','sara.mansouri@example.fr','+33600000002','1990-07-22','FR','MEDIUM'),
 ('CLI-0003','Karim Haddad','karim.haddad@example.fr','+33600000003','1978-11-05','TN','HIGH'),
 ('CLI-0004','Lea Dubois','lea.dubois@example.fr','+33600000004','1995-01-30','FR','LOW'),
 ('CLI-0005','Yanis Kaci','yanis.kaci@example.fr','+33600000005','1988-09-14','DZ','HIGH'),
 ('CLI-0006','Ines Cherif','ines.cherif@example.fr','+33600000006','1992-05-18','FR','MEDIUM'),
 ('CLI-0007','Omar Farah','omar.farah@example.fr','+33600000007','1980-12-01','MA','MEDIUM'),
 ('CLI-0008','Nour Bensaid','nour.bensaid@example.fr','+33600000008','1998-04-25','FR','LOW')
ON CONFLICT (client_ref) DO NOTHING;

INSERT INTO accounts (account_ref, client_id, account_type, currency, balance)
SELECT 'ACC-' || lpad(gs::text, 4, '0'),
       c.id,
       (ARRAY['CHECKING','SAVINGS','BUSINESS'])[1 + (gs % 3)],
       'EUR',
       5000 + (gs * 1375) % 95000
FROM generate_series(1, 24) gs
JOIN clients c ON c.id = ((gs - 1) % 8) + 1
ON CONFLICT (account_ref) DO NOTHING;
