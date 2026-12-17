-- Run with psql as postgres on the dedicated HU cluster. Local peer authentication only.
\set ON_ERROR_STOP on
SELECT 'CREATE ROLE ' || quote_ident(r) || ' LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE'
FROM (VALUES ('bdap'),('labctl')) t(r) WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname=r) \gexec
SELECT 'CREATE DATABASE ' || quote_ident(n) || ' TEMPLATE template0 ENCODING ''UTF8'''
FROM (VALUES ('hu_business'),('hu_dw')) t(n) WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname=n) \gexec
REVOKE ALL ON DATABASE hu_business,hu_dw FROM public;
GRANT CONNECT ON DATABASE hu_business,hu_dw TO bdap,labctl;
\connect hu_business
REVOKE ALL ON SCHEMA public FROM public;
BEGIN;
CREATE SCHEMA IF NOT EXISTS lending;
CREATE TABLE IF NOT EXISTS lending.loan_contract (
    contract_id bigint PRIMARY KEY,
    org_code varchar(12) NOT NULL,
    signed_on date NOT NULL,
    currency char(3) NOT NULL CHECK(currency='CNY'),
    principal numeric(18,2) NOT NULL CHECK(principal>0),
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS lending.repayment (
    payment_id bigint PRIMARY KEY,
    contract_id bigint NOT NULL REFERENCES lending.loan_contract,
    paid_on date NOT NULL,
    amount numeric(18,2) NOT NULL CHECK(amount>0),
    status varchar(10) NOT NULL CHECK(status IN ('BOOKED','REVERSED')),
    updated_at timestamptz NOT NULL DEFAULT now()
);
COMMENT ON SCHEMA lending IS 'HU 合成信贷业务数据，仅用于隔离联调。还款金额为归还本金，冲正记录不计入已还。';
GRANT USAGE ON SCHEMA lending TO bdap;
GRANT SELECT ON lending.loan_contract,lending.repayment TO bdap;
CREATE OR REPLACE VIEW lending.source_counts AS
SELECT (SELECT count(*) FROM lending.loan_contract) contracts, (SELECT count(*) FROM lending.repayment) payments;
GRANT USAGE ON SCHEMA lending TO labctl;
GRANT SELECT ON lending.source_counts TO labctl;
COMMIT;
\connect hu_dw
REVOKE ALL ON SCHEMA public FROM public;
CREATE SCHEMA IF NOT EXISTS stg AUTHORIZATION bdap;
CREATE SCHEMA IF NOT EXISTS ods AUTHORIZATION bdap;
CREATE SCHEMA IF NOT EXISTS etl AUTHORIZATION bdap;
GRANT USAGE ON SCHEMA etl TO labctl;
ALTER DEFAULT PRIVILEGES FOR ROLE bdap IN SCHEMA etl GRANT SELECT ON TABLES TO labctl;
