-- Run as the owner of hu_dw schemas after the first successful ingestion.
-- No model can read raw contract rows or choose a SQL expression.
CREATE TABLE IF NOT EXISTS etl.semantic_version (
   version bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
   fingerprint text NOT NULL,
   definition jsonb NOT NULL, evidence jsonb NOT NULL,
   instance_id bigint NOT NULL REFERENCES etl.batch(instance_id),
   created_at timestamptz NOT NULL DEFAULT now(), actor text NOT NULL
);
GRANT SELECT,INSERT ON etl.semantic_version TO labctl;
GRANT USAGE ON SEQUENCE etl.semantic_version_version_seq TO labctl;
CREATE OR REPLACE VIEW etl.lending_evidence AS
WITH last AS (SELECT batch_id,instance_id FROM etl.batch WHERE evidence->>'verified'='true' ORDER BY loaded_at DESC LIMIT 1),
sc AS (SELECT s.* FROM stg.stg_lending_loan_contract s INNER JOIN last USING(batch_id)),
sp AS (SELECT s.* FROM stg.stg_lending_repayment s INNER JOIN last USING(batch_id)),
dc AS (SELECT * FROM ods.ods_lending_loan_contract),
dp AS (SELECT * FROM ods.ods_lending_repayment),
cm AS (SELECT count(*) AS defects FROM sc FULL JOIN dc USING(contract_id)
 WHERE sc.contract_id IS NULL OR dc.contract_id IS NULL OR
 (sc.org_code,sc.signed_on,sc.currency,sc.principal,sc.updated_at) IS DISTINCT FROM
 (dc.org_code,dc.signed_on,dc.currency,dc.principal,dc.updated_at)),
pm AS (SELECT count(*) AS defects FROM sp FULL JOIN dp USING(payment_id)
 WHERE sp.payment_id IS NULL OR dp.payment_id IS NULL OR
 (sp.contract_id,sp.paid_on,sp.amount,sp.status,sp.updated_at) IS DISTINCT FROM
 (dp.contract_id,dp.paid_on,dp.amount,dp.status,dp.updated_at))
SELECT last.instance_id,cm.defects AS contract_diff,pm.defects AS payment_diff,
 (SELECT count(*) FROM dc) contracts,(SELECT count(*) FROM dp) payments,
 (SELECT count(*) FROM dp JOIN dc USING(contract_id)) matched,
 (SELECT count(DISTINCT contract_id) FROM dp) paid_contracts,
 (SELECT count(*) FROM dc LEFT JOIN dp USING(contract_id) WHERE dp.payment_id IS NULL) without_payments,
 (SELECT max(n) FROM (SELECT count(*) n FROM dp GROUP BY contract_id) r) max_payments,
 (SELECT sum(principal) FROM dc) principal,
 (SELECT sum(amount) FROM dp WHERE status='BOOKED') paid_amount,
 (SELECT count(*) FROM dp WHERE status='BOOKED') booked_count,
 (SELECT count(*) FROM dp WHERE status='REVERSED') reversed_count,
 (SELECT array_agg(DISTINCT status ORDER BY status) FROM dp) states,
 (SELECT min(paid_on) FROM dp) start_day,(SELECT max(paid_on) FROM dp) end_day
FROM last CROSS JOIN cm CROSS JOIN pm;
CREATE OR REPLACE VIEW etl.lending_by_org AS
WITH pay AS (
 SELECT contract_id,count(*) FILTER(WHERE status='BOOKED') AS booked_count,
   sum(amount) FILTER(WHERE status='BOOKED') AS paid_amount,
   count(*) FILTER(WHERE status='REVERSED') AS reversed_count
 FROM ods.ods_lending_repayment GROUP BY contract_id
)
SELECT l.org_code AS dimension,count(*) AS contracts,sum(l.principal) AS principal,
       coalesce(sum(p.booked_count),0)::bigint AS booked_count,coalesce(sum(p.paid_amount),0) AS paid_amount,
       coalesce(sum(p.reversed_count),0)::bigint AS reversed_count
FROM ods.ods_lending_loan_contract l LEFT JOIN pay p USING(contract_id) GROUP BY l.org_code;
CREATE OR REPLACE VIEW etl.lending_by_day AS
SELECT paid_on AS dimension,count(*) FILTER(WHERE status='BOOKED') AS booked_count,
       coalesce(sum(amount) FILTER(WHERE status='BOOKED'),0) AS paid_amount,
       count(*) FILTER(WHERE status='REVERSED') AS reversed_count
FROM ods.ods_lending_repayment GROUP BY paid_on;
GRANT SELECT ON etl.lending_evidence,etl.lending_by_org,etl.lending_by_day TO labctl;
