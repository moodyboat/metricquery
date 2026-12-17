-- HU only. Synthetic, deterministic and insert-only. No customer identities.
\set ON_ERROR_STOP on
\connect hu_business
BEGIN;
INSERT INTO lending.loan_contract
SELECT 800000+i,'BR'||lpad((1+i%8)::text,3,'0'),date '2026-07-01'+i%60,'CNY',
       (50000+i*1200.25)::numeric(18,2),timestamptz '2026-09-01 09:00:00+08'
FROM generate_series(1,120) i ON CONFLICT DO NOTHING;
INSERT INTO lending.repayment
SELECT 900000+10*i+j,800000+i,date '2026-09-01'+(j-1)*30+i%14,
       (500+i*3.25+j)::numeric(18,2),CASE WHEN (i+j)%37=0 THEN 'REVERSED' ELSE 'BOOKED' END,
       timestamptz '2026-09-01 18:00:00+08'+((j-1)*30+i%14)*interval '1 day'
FROM generate_series(1,120) i CROSS JOIN LATERAL generate_series(1,1+i%4) j
ON CONFLICT DO NOTHING;
COMMIT;
TABLE lending.source_counts;
