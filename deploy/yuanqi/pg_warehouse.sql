-- Applied by the DSMP worker inside the batch transaction on hu_dw.
CREATE TABLE IF NOT EXISTS etl.batch (
    batch_id uuid PRIMARY KEY,
    instance_id bigint UNIQUE NOT NULL,
    loaded_at timestamptz NOT NULL DEFAULT now(),
    flow_version integer NOT NULL,
    source_system text NOT NULL DEFAULT 'hu_business.lending',
    evidence jsonb NOT NULL
);
CREATE TABLE IF NOT EXISTS stg.stg_lending_loan_contract (
    batch_id uuid NOT NULL REFERENCES etl.batch, extracted_at timestamptz NOT NULL DEFAULT now(),
    contract_id bigint NOT NULL, org_code varchar(12) NOT NULL, signed_on date NOT NULL,
    currency char(3) NOT NULL, principal numeric(18,2) NOT NULL, updated_at timestamptz NOT NULL,
    PRIMARY KEY(batch_id,contract_id)
);
CREATE TABLE IF NOT EXISTS stg.stg_lending_repayment (
    batch_id uuid NOT NULL REFERENCES etl.batch, extracted_at timestamptz NOT NULL DEFAULT now(),
    payment_id bigint NOT NULL, contract_id bigint NOT NULL, paid_on date NOT NULL,
    amount numeric(18,2) NOT NULL, status varchar(10) NOT NULL, updated_at timestamptz NOT NULL,
    PRIMARY KEY(batch_id,payment_id),
    FOREIGN KEY(batch_id,contract_id) REFERENCES stg.stg_lending_loan_contract
);
CREATE TABLE IF NOT EXISTS ods.ods_lending_loan_contract (
    contract_id bigint PRIMARY KEY, org_code varchar(12) NOT NULL CHECK(btrim(org_code)<>''),
    signed_on date NOT NULL, currency char(3) NOT NULL CHECK(currency='CNY'),
    principal numeric(18,2) NOT NULL CHECK(principal>0), updated_at timestamptz NOT NULL,
    batch_id uuid NOT NULL REFERENCES etl.batch, loaded_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS ods.ods_lending_repayment (
    payment_id bigint PRIMARY KEY, contract_id bigint NOT NULL REFERENCES ods.ods_lending_loan_contract,
    paid_on date NOT NULL, amount numeric(18,2) NOT NULL CHECK(amount>0),
    status varchar(10) NOT NULL CHECK(status IN ('BOOKED','REVERSED')), updated_at timestamptz NOT NULL,
    batch_id uuid NOT NULL REFERENCES etl.batch, loaded_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS repayment_contract_idx ON ods.ods_lending_repayment(contract_id);
-- Restrict service reads to daily aggregates and the latest verified snapshot.
CREATE OR REPLACE VIEW etl.repayment_daily AS
SELECT paid_on AS biz_date,count(*) AS n,sum(amount) AS amount
FROM ods.ods_lending_repayment WHERE status='BOOKED' GROUP BY paid_on;
CREATE OR REPLACE VIEW etl.repayment_check AS
SELECT s.paid_on AS biz_date,count(*) AS n,sum(s.amount) AS amount,b.instance_id
FROM stg.stg_lending_repayment s
JOIN (SELECT batch_id,instance_id FROM etl.batch WHERE evidence->>'verified'='true'
      ORDER BY loaded_at DESC LIMIT 1) b USING (batch_id)
WHERE s.status='BOOKED' GROUP BY s.paid_on,b.instance_id;
