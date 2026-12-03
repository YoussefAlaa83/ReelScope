USE master;
GO
IF EXISTS (SELECT * FROM sys.server_principals WHERE name = N'airflow_etl')
    DROP LOGIN [airflow_etl];
GO
CREATE LOGIN [airflow_etl] WITH PASSWORD = N'ReelScope@2026!', CHECK_POLICY = OFF;
GO
ALTER LOGIN [airflow_etl] ENABLE;
GO
USE ReelScope_DW;
GO
IF EXISTS (SELECT * FROM sys.database_principals WHERE name = N'airflow_etl')
    DROP USER [airflow_etl];
GO
CREATE USER [airflow_etl] FOR LOGIN [airflow_etl];
ALTER ROLE [db_owner] ADD MEMBER [airflow_etl];
GO