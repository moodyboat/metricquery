-- Grant the demo application read access only. MySQL runs these files on first boot.
CREATE DATABASE IF NOT EXISTS metricquery_demo CHARACTER SET utf8mb4;
CREATE TABLE IF NOT EXISTS metricquery_demo.installation (name VARCHAR(64) PRIMARY KEY);
INSERT IGNORE INTO metricquery_demo.installation VALUES ('yuanqi-demo-v2');
GRANT SELECT, SHOW VIEW ON `dwd`.* TO 'demo'@'%';
GRANT SELECT, SHOW VIEW ON `dws`.* TO 'demo'@'%';
GRANT SELECT, SHOW VIEW ON `ods`.* TO 'demo'@'%';
GRANT SELECT, SHOW VIEW ON `dim`.* TO 'demo'@'%';
GRANT SELECT, SHOW VIEW ON `ads`.* TO 'demo'@'%';
GRANT SELECT, SHOW VIEW ON `rec`.* TO 'demo'@'%';
GRANT SELECT, SHOW VIEW ON `tmp`.* TO 'demo'@'%';
GRANT SELECT, SHOW VIEW ON `bf`.* TO 'demo'@'%';
