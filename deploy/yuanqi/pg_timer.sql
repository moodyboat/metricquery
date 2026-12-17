-- Extend the original isolated adapter grants. The application cannot supply job classes or SQL.
GRANT SELECT, INSERT, UPDATE ON dapdsmpdb.t_ds_schedules_timer TO 'mq_ctl'@'127.0.0.1';
CREATE OR REPLACE DEFINER='mq_ctl'@'127.0.0.1' SQL SECURITY DEFINER VIEW mq_lab.pg_execution AS
SELECT i.id,JSON_UNQUOTE(JSON_EXTRACT(i.command_param,'$.mqBatch')) batch_ref,
       e.plugins,ev.plugins saved_mapping,f.version,s.value sql_text,v.value saved_sql
FROM dapdsmpdb.t_ds_process_instance i
JOIN dapexchangedb.t_task_info e ON e.task_name='mq_lending_daily' AND e.tenant_id='bdap'
 AND e.project_id='43000001' AND e.src_datasource_id='hu_business' AND e.tar_datasource_id='hu_dw'
JOIN dapexchangedb.t_task_info_version ev ON ev.task_id=e.id AND ev.version_sort=1
JOIN dapddpdb.t_algorithm_flow f ON BINARY e.task_name=BINARY f.flow_name AND f.project_id='43000001'
JOIN dapddpdb.t_algorithm_flow_node_config s ON s.flow_id=f.id AND s.name='sqlText'
JOIN dapddpdb.t_algorithm_flow_node_config d ON d.flow_id=f.id AND d.flow_alg_node_id=s.flow_alg_node_id AND d.name='datasource' AND d.value='hu_dw'
JOIN dapddpdb.t_algorithm_flow_version h ON h.flow_id=f.id AND h.version=f.version
JOIN dapddpdb.t_algorithm_flow_node_config_version v ON v.version_id=h.id AND v.flow_alg_node_id=s.flow_alg_node_id AND v.name='sqlText'
WHERE i.process_definition_code=4300003103 AND i.state=1;
GRANT SELECT ON mq_lab.pg_execution TO 'mq_runner'@'127.0.0.1';
