-- Requires the isolated portal project and local MySQL accounts described in README.md.
CREATE DATABASE IF NOT EXISTS mq_lab CHARACTER SET utf8mb4;
USE mq_lab;
CREATE TABLE IF NOT EXISTS source (
    dataset VARCHAR(16), seq INT, biz_date DATE, org VARCHAR(50), amount DECIMAL(24,4),
    PRIMARY KEY(dataset,seq)
);
CREATE TABLE IF NOT EXISTS landing LIKE source;
CREATE TABLE IF NOT EXISTS daily (
    dataset VARCHAR(16), biz_date DATE, n INT, amount DECIMAL(24,4),
    PRIMARY KEY(dataset,biz_date)
);
CREATE TABLE IF NOT EXISTS audit (
    id BIGINT PRIMARY KEY AUTO_INCREMENT, created DATETIME DEFAULT CURRENT_TIMESTAMP,
    dataset VARCHAR(16), action VARCHAR(30), before_state JSON, after_state JSON
);
CREATE TABLE IF NOT EXISTS runs (
    id BIGINT PRIMARY KEY AUTO_INCREMENT, started TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    dataset VARCHAR(16), source_rows INT, days INT, engine VARCHAR(32)
);
GRANT SELECT ON mq_lab.source TO 'mq_ctl'@'127.0.0.1','mq_runner'@'127.0.0.1';
GRANT SELECT,INSERT,UPDATE ON mq_lab.landing TO 'mq_ctl'@'127.0.0.1','mq_runner'@'127.0.0.1';
GRANT SELECT,INSERT,UPDATE ON mq_lab.daily TO 'mq_ctl'@'127.0.0.1','mq_runner'@'127.0.0.1';
GRANT SELECT,INSERT ON mq_lab.runs TO 'mq_ctl'@'127.0.0.1','mq_runner'@'127.0.0.1';
GRANT SELECT,INSERT ON mq_lab.audit TO 'mq_ctl'@'127.0.0.1';
GRANT SELECT,INSERT,UPDATE ON dapddpdb.t_algorithm_flow TO 'mq_ctl'@'127.0.0.1';
GRANT SELECT,INSERT,UPDATE ON dapddpdb.t_algorithm_flow_version TO 'mq_ctl'@'127.0.0.1';
GRANT SELECT,INSERT,UPDATE ON dapddpdb.t_algorithm_flow_node TO 'mq_ctl'@'127.0.0.1';
GRANT SELECT,INSERT,UPDATE ON dapddpdb.t_algorithm_flow_node_version TO 'mq_ctl'@'127.0.0.1';
GRANT SELECT,INSERT,UPDATE ON dapddpdb.t_algorithm_flow_node_config TO 'mq_ctl'@'127.0.0.1';
GRANT SELECT,INSERT,UPDATE ON dapddpdb.t_algorithm_flow_node_config_version TO 'mq_ctl'@'127.0.0.1';
GRANT SELECT,INSERT,UPDATE ON dapexchangedb.t_task_info TO 'mq_ctl'@'127.0.0.1';
GRANT SELECT,INSERT,UPDATE ON dapexchangedb.t_task_info_version TO 'mq_ctl'@'127.0.0.1';
GRANT SELECT,INSERT,UPDATE ON dapdsmpdb.t_ds_project TO 'mq_ctl'@'127.0.0.1';
GRANT SELECT,INSERT,UPDATE ON dapdsmpdb.t_ds_tenant TO 'mq_ctl'@'127.0.0.1';
GRANT SELECT,INSERT,UPDATE ON dapdsmpdb.t_ds_process_definition TO 'mq_ctl'@'127.0.0.1';
GRANT SELECT,INSERT,UPDATE ON dapdsmpdb.t_ds_process_definition_log TO 'mq_ctl'@'127.0.0.1';
GRANT SELECT,INSERT,UPDATE ON dapdsmpdb.t_ds_task_definition TO 'mq_ctl'@'127.0.0.1';
GRANT SELECT,INSERT,UPDATE ON dapdsmpdb.t_ds_task_definition_log TO 'mq_ctl'@'127.0.0.1';
GRANT SELECT,INSERT,UPDATE ON dapdsmpdb.t_ds_process_task_relation TO 'mq_ctl'@'127.0.0.1';
GRANT SELECT,INSERT,UPDATE ON dapdsmpdb.t_ds_process_task_relation_log TO 'mq_ctl'@'127.0.0.1';
GRANT SELECT,INSERT,UPDATE ON dapdsmpdb.t_ds_schedules TO 'mq_ctl'@'127.0.0.1';
GRANT SELECT,INSERT,UPDATE ON dapdsmpdb.t_ds_task_group TO 'mq_ctl'@'127.0.0.1';
GRANT SELECT,INSERT,UPDATE ON dapdsmpdb.t_ds_command TO 'mq_ctl'@'127.0.0.1';
GRANT SELECT,INSERT,UPDATE ON dapdataapidb.api_attr TO 'mq_ctl'@'127.0.0.1';
GRANT SELECT,INSERT,UPDATE ON dapdataapidb.api_info TO 'mq_ctl'@'127.0.0.1';
GRANT SELECT,INSERT,UPDATE ON dapdataapidb.api_attr_parameter TO 'mq_ctl'@'127.0.0.1';
GRANT SELECT,INSERT,UPDATE ON dapdataapidb.api_workflow TO 'mq_ctl'@'127.0.0.1';
GRANT SELECT,INSERT,UPDATE ON dapdataapidb.api_workflow_parse TO 'mq_ctl'@'127.0.0.1';
GRANT SELECT ON dapddpdb.t_algorithm_info TO 'mq_ctl'@'127.0.0.1';
GRANT SELECT ON dapddpdb.t_algorithm_info_input_property TO 'mq_ctl'@'127.0.0.1';
GRANT SELECT ON dapdsmpdb.t_ds_task_instance TO 'mq_ctl'@'127.0.0.1';
GRANT SELECT ON dapdsmpdb.t_ds_process_instance TO 'mq_ctl'@'127.0.0.1';
GRANT SELECT ON dapdsmpdb.t_ds_error_command TO 'mq_ctl'@'127.0.0.1';
USE mq_lab;
SET @migration=IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='mq_lab' AND table_name='runs' AND column_name='instance_id'),'SELECT 1','ALTER TABLE runs ADD instance_id BIGINT NULL, ADD flow_version INT NULL, ADD batch_ref VARCHAR(32) NULL, ADD UNIQUE KEY unique_instance (instance_id)');
PREPARE stmt FROM @migration;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

CREATE OR REPLACE DEFINER='mq_ctl'@'127.0.0.1' SQL SECURITY DEFINER VIEW mq_lab.pipeline AS
 SELECT e.id task_id,e.task_name,e.plugins,f.id flow_id,f.version,s.value sql_text,v.value saved_sql
 FROM dapexchangedb.t_task_info e
 JOIN dapddpdb.t_algorithm_flow f ON BINARY e.task_name=BINARY f.flow_name AND f.project_id='43000001'
 JOIN dapddpdb.t_algorithm_flow_node_config s ON s.flow_id=f.id AND s.name='sqlText'
 JOIN dapddpdb.t_algorithm_flow_node_config d ON d.flow_id=f.id AND d.flow_alg_node_id=s.flow_alg_node_id AND d.name='datasource' AND d.value='mq_lab_target'
 JOIN dapddpdb.t_algorithm_flow_version h ON h.flow_id=f.id AND h.version=f.version
 JOIN dapddpdb.t_algorithm_flow_node_config_version v ON v.version_id=h.id AND v.flow_alg_node_id=s.flow_alg_node_id AND v.name='sqlText'
 WHERE e.project_id='43000001' AND e.tenant_id='bdap' AND e.src_datasource_id='mq_lab_source' AND e.tar_datasource_id='mq_lab_target'
 AND e.task_name IN ('mq_deposit_daily','mq_loan_daily');
CREATE OR REPLACE DEFINER='mq_ctl'@'127.0.0.1' SQL SECURITY DEFINER VIEW mq_lab.executing AS
 SELECT id,process_definition_code,JSON_UNQUOTE(JSON_EXTRACT(command_param,'$.mqBatch')) batch_ref
 FROM dapdsmpdb.t_ds_process_instance WHERE process_definition_code IN (4300003101,4300003102) AND state=1;
GRANT SELECT ON mq_lab.pipeline TO 'mq_runner'@'127.0.0.1','mq_ctl'@'127.0.0.1';
GRANT SELECT ON mq_lab.executing TO 'mq_runner'@'127.0.0.1','mq_ctl'@'127.0.0.1';
SELECT task_name,version,sql_text=saved_sql AS synchronized FROM pipeline;
GRANT INSERT,UPDATE,DELETE ON mq_lab.source TO 'mq_ctl'@'127.0.0.1';
GRANT DELETE ON mq_lab.landing TO 'mq_ctl'@'127.0.0.1';
GRANT DELETE ON mq_lab.daily TO 'mq_ctl'@'127.0.0.1';
GRANT SELECT (id,tenant_id,state,login_name) ON dapdsmpdb.t_ds_user TO 'mq_ctl'@'127.0.0.1';
