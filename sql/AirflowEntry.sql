USE master;
CREATE LOGIN airflow_etl WITH PASSWORD = 'ReelScope@2026!', CHECK_POLICY = OFF;
GO
USE ReelScope_DW;
CREATE USER airflow_etl FOR LOGIN airflow_etl;
ALTER ROLE db_owner ADD MEMBER airflow_etl;
GO