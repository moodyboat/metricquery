USE dapdataapidb;
CREATE OR REPLACE SQL SECURITY INVOKER VIEW api_attr_max_ver AS SELECT api_id,concat('V',MAX(CAST(substr(api_version,2) AS UNSIGNED))) AS version FROM api_attr GROUP BY api_id;
CREATE OR REPLACE SQL SECURITY INVOKER VIEW api_attr_version AS SELECT id,api_id,api_version AS version FROM (SELECT a.*,row_number() over(partition by api_id order by CAST(substr(api_version,2) AS UNSIGNED) desc,id desc) AS pos FROM api_attr a WHERE api_status='1') latest WHERE pos=1;
CREATE OR REPLACE SQL SECURITY INVOKER VIEW api_audit_count AS SELECT max(id) AS id,api_id,max(update_time) AS update_time,count(*) AS count FROM api_audit WHERE status_flag='1' AND audit_type='1' GROUP BY api_id;
CREATE OR REPLACE SQL SECURITY INVOKER VIEW api_audit_count_zero AS SELECT max(id) AS id,api_id,max(update_time) AS update_time,count(*) AS count FROM api_audit WHERE status_flag='1' AND audit_type='0' GROUP BY api_id;
CREATE OR REPLACE SQL SECURITY INVOKER VIEW api_price_rule_max AS SELECT id,api_id,pro_code,audit_transid,price,end_time,flag,token_id,api_version,type,pageable_flag,template,encryption FROM api_price_rule WHERE id IN (SELECT MAX(id) FROM api_price_rule GROUP BY api_id,pro_code);
SHOW FULL TABLES WHERE table_type='VIEW';
