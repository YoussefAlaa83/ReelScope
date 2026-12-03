USE ReelScope_DW;
GO
USE ReelScope_DW;
GO

USE ReelScope_DW;
GO

SELECT 'fact_movies' AS TableName, COUNT(*) AS TotalRows FROM dbo.fact_movies
UNION ALL
SELECT 'dim_genre', COUNT(*) FROM dbo.dim_genre
UNION ALL
SELECT 'dim_person', COUNT(*) FROM dbo.dim_person
UNION ALL
SELECT 'dim_production_company', COUNT(*) FROM dbo.dim_production_company
UNION ALL
SELECT 'dim_distributor', COUNT(*) FROM dbo.dim_distributor
UNION ALL
SELECT 'dim_date', COUNT(*) FROM dbo.dim_date
UNION ALL
SELECT 'bridge_movie_genre', COUNT(*) FROM dbo.bridge_movie_genre
UNION ALL
SELECT 'bridge_movie_cast_crew', COUNT(*) FROM dbo.bridge_movie_cast_crew
UNION ALL
SELECT 'bridge_movie_company', COUNT(*) FROM dbo.bridge_movie_company;


SELECT * FROM dbo.etl_load_audit;