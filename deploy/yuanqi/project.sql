-- Run as the installation owner for the dedicated HU project after seeding portal accounts.
START TRANSACTION;
UPDATE dapbdapdb.bdap_sec_project_info SET project_status='0',project_member=COALESCE(project_member,'43000011')
WHERE id='43000001' AND tenant_id='bdap' AND project_name='MQ_LAB' AND del_flag='0';
UPDATE dapbdapdb.bdap_sec_staff SET project_id='43000001'
WHERE tenant_id='bdap' AND login_id='yw' AND id='43000011' AND (project_id IS NULL OR project_id='-1');
INSERT INTO dapddpdb.t_workspace (id,space_code,space_name,space_type,project_id,project_name,tenant_id,tenant_name,create_time,create_user)
SELECT 1,'MQ_LAB','信贷资产治理','1','43000001','MQ_LAB','bdap','HU 联调',now(),'1'
WHERE NOT EXISTS (SELECT 1 FROM dapddpdb.t_workspace WHERE project_id='43000001');
INSERT INTO dapddpdb.t_algorithm_flow_group (id,flow_group_name,status,workspace_id,project_id,create_user,create_time)
SELECT 'mq_asset_daily','资产日批',0,1,'43000001','1',now()
WHERE NOT EXISTS (SELECT 1 FROM dapddpdb.t_algorithm_flow_group WHERE id='mq_asset_daily');
UPDATE dapddpdb.t_algorithm_flow SET flow_group_id='mq_asset_daily' WHERE project_id='43000001' AND
  flow_group_id IS NULL AND flow_name IN ('mq_deposit_daily','mq_loan_daily','mq_lending_daily');
UPDATE dapddpdb.t_algorithm_flow_version SET flow_group_id=COALESCE(flow_group_id,'mq_asset_daily'),
  flow_version_approval_status=COALESCE(flow_version_approval_status,-1)
WHERE project_id='43000001' AND flow_name IN ('mq_deposit_daily','mq_loan_daily','mq_lending_daily');
UPDATE dapexchangedb.t_task_info SET task_type=IF(task_name='mq_lending_daily','DB2DB','TABLE2TABLE')
WHERE project_id='43000001' AND tenant_id='bdap' AND task_name IN ('mq_deposit_daily','mq_loan_daily','mq_lending_daily') AND task_type='BATCH';
UPDATE dapexchangedb.t_task_info_version SET task_type=IF(task_name='mq_lending_daily','DB2DB','TABLE2TABLE')
WHERE project_id='43000001' AND tenant_id='bdap' AND task_name IN ('mq_deposit_daily','mq_loan_daily','mq_lending_daily') AND task_type='BATCH';
COMMIT;
INSERT INTO dapbdapdb.dcs_project_person_in_charge (id,user_id,user_name,project_id,create_user,create_time,user_code)
SELECT REPLACE(UUID(),'-',''),s.id,IF(s.login_id='yw','资产运维','HU 管理员'),'43000001','1',now(),s.login_id
FROM dapbdapdb.bdap_sec_staff s
WHERE s.tenant_id='bdap' AND ((s.login_id='yw' AND s.id='43000011') OR (s.login_id='admin' AND s.id='1'))
AND NOT EXISTS (SELECT 1 FROM dapbdapdb.dcs_project_person_in_charge a WHERE a.user_id=s.id AND a.project_id='43000001');
-- Some 4.3 DDL sets still store a numeric node type. The installed catalog mapper writes CATALOG.
SET @catalog_fix=IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='dapddpdb' AND table_name='t_algorithm_flow_solution_tree' AND column_name='type' AND data_type='tinyint') AND NOT EXISTS(SELECT 1 FROM dapddpdb.t_algorithm_flow_solution_tree),
'ALTER TABLE dapddpdb.t_algorithm_flow_solution_tree MODIFY COLUMN type VARCHAR(32) NULL','SELECT 1');
PREPARE catalog_stmt FROM @catalog_fix;
EXECUTE catalog_stmt;
DEALLOCATE PREPARE catalog_stmt;
