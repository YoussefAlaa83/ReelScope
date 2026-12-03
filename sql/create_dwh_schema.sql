/* ReelScope local SQL Server warehouse: run from master or any database. */
IF DB_ID(N'ReelScope_DW') IS NULL
    EXEC(N'CREATE DATABASE [ReelScope_DW]');
GO

USE [ReelScope_DW];
GO

IF SCHEMA_ID(N'stg') IS NULL EXEC(N'CREATE SCHEMA [stg]');
GO

/* Constraint-free text landing tables keep fast bulk loads FK-order independent. */
IF OBJECT_ID(N'stg.dim_date', N'U') IS NULL CREATE TABLE stg.dim_date (
    date_key NVARCHAR(4000) NULL, full_date NVARCHAR(4000) NULL, [year] NVARCHAR(4000) NULL,
    quarter NVARCHAR(4000) NULL, [month] NVARCHAR(4000) NULL, month_name NVARCHAR(4000) NULL, decade NVARCHAR(4000) NULL);
GO
IF OBJECT_ID(N'stg.dim_distributor', N'U') IS NULL CREATE TABLE stg.dim_distributor (
    distributor_key NVARCHAR(4000) NULL, distributor_name NVARCHAR(4000) NULL);
GO
IF OBJECT_ID(N'stg.dim_genre', N'U') IS NULL CREATE TABLE stg.dim_genre (
    genre_id NVARCHAR(4000) NULL, genre_name NVARCHAR(4000) NULL);
GO
IF OBJECT_ID(N'stg.dim_production_company', N'U') IS NULL CREATE TABLE stg.dim_production_company (
    company_id NVARCHAR(4000) NULL, company_name NVARCHAR(4000) NULL, origin_country NVARCHAR(4000) NULL);
GO
IF OBJECT_ID(N'stg.dim_person', N'U') IS NULL CREATE TABLE stg.dim_person (
    person_id NVARCHAR(4000) NULL, person_name NVARCHAR(4000) NULL, gender NVARCHAR(4000) NULL,
    known_for_department NVARCHAR(4000) NULL, popularity NVARCHAR(4000) NULL);
GO
IF OBJECT_ID(N'stg.fact_movies', N'U') IS NULL CREATE TABLE stg.fact_movies (
    imdb_id NVARCHAR(4000) NULL, tmdb_id NVARCHAR(4000) NULL, release_date_key NVARCHAR(4000) NULL,
    distributor_key NVARCHAR(4000) NULL, title NVARCHAR(4000) NULL, original_language NVARCHAR(4000) NULL,
    mpaa_rating NVARCHAR(4000) NULL, awards_summary NVARCHAR(4000) NULL, poster_url NVARCHAR(4000) NULL,
    budget NVARCHAR(4000) NULL, domestic_revenue NVARCHAR(4000) NULL, international_revenue NVARCHAR(4000) NULL,
    worldwide_revenue NVARCHAR(4000) NULL, opening_weekend NVARCHAR(4000) NULL, oscar_wins NVARCHAR(4000) NULL,
    total_wins NVARCHAR(4000) NULL, nominations_count NVARCHAR(4000) NULL, has_oscar_win NVARCHAR(4000) NULL,
    budget_tier NVARCHAR(4000) NULL, domestic_share_pct NVARCHAR(4000) NULL, international_share_pct NVARCHAR(4000) NULL,
    consensus_rating NVARCHAR(4000) NULL, etl_loaded_at NVARCHAR(4000) NULL, profit NVARCHAR(4000) NULL,
    roi_percentage NVARCHAR(4000) NULL, runtime_minutes NVARCHAR(4000) NULL, tmdb_rating NVARCHAR(4000) NULL,
    tmdb_votes NVARCHAR(4000) NULL, imdb_rating NVARCHAR(4000) NULL, imdb_votes NVARCHAR(4000) NULL,
    metascore NVARCHAR(4000) NULL, rotten_tomatoes_score NVARCHAR(4000) NULL, popularity NVARCHAR(4000) NULL);
GO
IF OBJECT_ID(N'stg.bridge_movie_genre', N'U') IS NULL CREATE TABLE stg.bridge_movie_genre (
    imdb_id NVARCHAR(4000) NULL, genre_id NVARCHAR(4000) NULL);
GO
IF OBJECT_ID(N'stg.bridge_movie_company', N'U') IS NULL CREATE TABLE stg.bridge_movie_company (
    imdb_id NVARCHAR(4000) NULL, company_id NVARCHAR(4000) NULL);
GO
IF OBJECT_ID(N'stg.bridge_movie_cast_crew', N'U') IS NULL CREATE TABLE stg.bridge_movie_cast_crew (
    imdb_id NVARCHAR(4000) NULL, person_id NVARCHAR(4000) NULL, role NVARCHAR(4000) NULL,
    character_name NVARCHAR(4000) NULL, billing_order NVARCHAR(4000) NULL);
GO

/* Gold dimensions. */
IF OBJECT_ID(N'dbo.dim_date', N'U') IS NULL CREATE TABLE dbo.dim_date (
    date_key BIGINT NOT NULL CONSTRAINT PK_dim_date PRIMARY KEY,
    full_date DATE NULL, [year] BIGINT NULL, quarter BIGINT NULL, [month] BIGINT NULL,
    month_name NVARCHAR(30) NULL, decade NVARCHAR(20) NULL,
    dw_created_at DATETIME2(6) NOT NULL CONSTRAINT DF_dim_date_created DEFAULT SYSUTCDATETIME(),
    dw_updated_at DATETIME2(6) NOT NULL CONSTRAINT DF_dim_date_updated DEFAULT SYSUTCDATETIME());
GO
IF OBJECT_ID(N'dbo.dim_distributor', N'U') IS NULL CREATE TABLE dbo.dim_distributor (
    distributor_key BIGINT NOT NULL CONSTRAINT PK_dim_distributor PRIMARY KEY,
    distributor_name NVARCHAR(500) NULL,
    dw_created_at DATETIME2(6) NOT NULL CONSTRAINT DF_dim_distributor_created DEFAULT SYSUTCDATETIME(),
    dw_updated_at DATETIME2(6) NOT NULL CONSTRAINT DF_dim_distributor_updated DEFAULT SYSUTCDATETIME());
GO
IF OBJECT_ID(N'dbo.dim_genre', N'U') IS NULL CREATE TABLE dbo.dim_genre (
    genre_id BIGINT NOT NULL CONSTRAINT PK_dim_genre PRIMARY KEY,
    genre_name NVARCHAR(200) NULL,
    dw_created_at DATETIME2(6) NOT NULL CONSTRAINT DF_dim_genre_created DEFAULT SYSUTCDATETIME(),
    dw_updated_at DATETIME2(6) NOT NULL CONSTRAINT DF_dim_genre_updated DEFAULT SYSUTCDATETIME());
GO
IF OBJECT_ID(N'dbo.dim_production_company', N'U') IS NULL CREATE TABLE dbo.dim_production_company (
    company_id BIGINT NOT NULL CONSTRAINT PK_dim_production_company PRIMARY KEY,
    company_name NVARCHAR(1000) NULL, origin_country NVARCHAR(10) NULL,
    dw_created_at DATETIME2(6) NOT NULL CONSTRAINT DF_dim_production_company_created DEFAULT SYSUTCDATETIME(),
    dw_updated_at DATETIME2(6) NOT NULL CONSTRAINT DF_dim_production_company_updated DEFAULT SYSUTCDATETIME());
GO
IF OBJECT_ID(N'dbo.dim_person', N'U') IS NULL CREATE TABLE dbo.dim_person (
    person_id BIGINT NOT NULL CONSTRAINT PK_dim_person PRIMARY KEY,
    person_name NVARCHAR(500) NULL, gender BIGINT NULL, known_for_department NVARCHAR(200) NULL,
    popularity FLOAT NULL,
    dw_created_at DATETIME2(6) NOT NULL CONSTRAINT DF_dim_person_created DEFAULT SYSUTCDATETIME(),
    dw_updated_at DATETIME2(6) NOT NULL CONSTRAINT DF_dim_person_updated DEFAULT SYSUTCDATETIME());
GO

/* Gold movie fact and many-to-many bridge tables. */
IF OBJECT_ID(N'dbo.fact_movies', N'U') IS NULL CREATE TABLE dbo.fact_movies (
    imdb_id NVARCHAR(20) NOT NULL CONSTRAINT PK_fact_movies PRIMARY KEY,
    tmdb_id BIGINT NULL, release_date_key BIGINT NULL, distributor_key BIGINT NULL,
    title NVARCHAR(1000) NULL, original_language NVARCHAR(20) NULL, mpaa_rating NVARCHAR(50) NULL,
    awards_summary NVARCHAR(2000) NULL, poster_url NVARCHAR(2000) NULL,
    budget BIGINT NULL, domestic_revenue BIGINT NULL, international_revenue BIGINT NULL,
    worldwide_revenue BIGINT NULL, opening_weekend BIGINT NULL, oscar_wins BIGINT NULL,
    total_wins BIGINT NULL, nominations_count BIGINT NULL, has_oscar_win BIT NULL,
    budget_tier NVARCHAR(50) NULL, domestic_share_pct DECIMAL(18,2) NULL,
    international_share_pct DECIMAL(18,2) NULL, consensus_rating DECIMAL(18,2) NULL,
    etl_loaded_at DATETIME2(6) NULL, profit BIGINT NULL, roi_percentage DECIMAL(18,2) NULL,
    runtime_minutes BIGINT NULL, tmdb_rating DECIMAL(18,2) NULL, tmdb_votes BIGINT NULL,
    imdb_rating DECIMAL(18,2) NULL, imdb_votes BIGINT NULL, metascore DECIMAL(18,2) NULL,
    rotten_tomatoes_score DECIMAL(18,2) NULL, popularity FLOAT NULL,
    dw_created_at DATETIME2(6) NOT NULL CONSTRAINT DF_fact_movies_created DEFAULT SYSUTCDATETIME(),
    dw_updated_at DATETIME2(6) NOT NULL CONSTRAINT DF_fact_movies_updated DEFAULT SYSUTCDATETIME(),
    CONSTRAINT FK_fact_movies_dim_date FOREIGN KEY (release_date_key) REFERENCES dbo.dim_date(date_key),
    CONSTRAINT FK_fact_movies_dim_distributor FOREIGN KEY (distributor_key) REFERENCES dbo.dim_distributor(distributor_key));
GO
IF OBJECT_ID(N'dbo.bridge_movie_genre', N'U') IS NULL CREATE TABLE dbo.bridge_movie_genre (
    imdb_id NVARCHAR(20) NOT NULL, genre_id BIGINT NOT NULL,
    dw_created_at DATETIME2(6) NOT NULL CONSTRAINT DF_bridge_movie_genre_created DEFAULT SYSUTCDATETIME(),
    dw_updated_at DATETIME2(6) NOT NULL CONSTRAINT DF_bridge_movie_genre_updated DEFAULT SYSUTCDATETIME(),
    CONSTRAINT PK_bridge_movie_genre PRIMARY KEY (imdb_id, genre_id),
    CONSTRAINT FK_bridge_movie_genre_fact FOREIGN KEY (imdb_id) REFERENCES dbo.fact_movies(imdb_id),
    CONSTRAINT FK_bridge_movie_genre_dim FOREIGN KEY (genre_id) REFERENCES dbo.dim_genre(genre_id));
GO
IF OBJECT_ID(N'dbo.bridge_movie_company', N'U') IS NULL CREATE TABLE dbo.bridge_movie_company (
    imdb_id NVARCHAR(20) NOT NULL, company_id BIGINT NOT NULL,
    dw_created_at DATETIME2(6) NOT NULL CONSTRAINT DF_bridge_movie_company_created DEFAULT SYSUTCDATETIME(),
    dw_updated_at DATETIME2(6) NOT NULL CONSTRAINT DF_bridge_movie_company_updated DEFAULT SYSUTCDATETIME(),
    CONSTRAINT PK_bridge_movie_company PRIMARY KEY (imdb_id, company_id),
    CONSTRAINT FK_bridge_movie_company_fact FOREIGN KEY (imdb_id) REFERENCES dbo.fact_movies(imdb_id),
    CONSTRAINT FK_bridge_movie_company_dim FOREIGN KEY (company_id) REFERENCES dbo.dim_production_company(company_id));
GO
IF OBJECT_ID(N'dbo.bridge_movie_cast_crew', N'U') IS NULL CREATE TABLE dbo.bridge_movie_cast_crew (
    imdb_id NVARCHAR(20) NOT NULL, person_id BIGINT NOT NULL, role NVARCHAR(30) NOT NULL,
    character_name NVARCHAR(1000) NULL, billing_order BIGINT NULL,
    dw_created_at DATETIME2(6) NOT NULL CONSTRAINT DF_bridge_movie_cast_crew_created DEFAULT SYSUTCDATETIME(),
    dw_updated_at DATETIME2(6) NOT NULL CONSTRAINT DF_bridge_movie_cast_crew_updated DEFAULT SYSUTCDATETIME(),
    CONSTRAINT PK_bridge_movie_cast_crew PRIMARY KEY (imdb_id, person_id, role),
    CONSTRAINT FK_bridge_movie_cast_crew_fact FOREIGN KEY (imdb_id) REFERENCES dbo.fact_movies(imdb_id),
    CONSTRAINT FK_bridge_movie_cast_crew_dim FOREIGN KEY (person_id) REFERENCES dbo.dim_person(person_id));
GO

IF OBJECT_ID(N'dbo.etl_load_audit', N'U') IS NULL CREATE TABLE dbo.etl_load_audit (
    audit_id BIGINT IDENTITY(1,1) NOT NULL CONSTRAINT PK_etl_load_audit PRIMARY KEY,
    run_id UNIQUEIDENTIFIER NOT NULL, run_timestamp DATETIME2(6) NOT NULL,
    table_name SYSNAME NOT NULL, rows_staged BIGINT NOT NULL,
    rows_inserted BIGINT NOT NULL, rows_updated BIGINT NOT NULL, status NVARCHAR(20) NOT NULL);
GO

CREATE OR ALTER VIEW dbo.vw_financial_by_year AS
SELECT d.[year], COUNT_BIG(*) AS movie_count,
       SUM(CONVERT(DECIMAL(38,0), f.worldwide_revenue)) AS total_worldwide_revenue,
       SUM(CONVERT(DECIMAL(38,0), f.budget)) AS total_budget,
       SUM(CONVERT(DECIMAL(38,0), f.profit)) AS total_profit,
       AVG(f.roi_percentage) AS average_roi_percentage
FROM dbo.fact_movies AS f
LEFT JOIN dbo.dim_date AS d ON d.date_key = f.release_date_key
GROUP BY d.[year];
GO
CREATE OR ALTER VIEW dbo.vw_genre_performance AS
SELECT g.genre_id, g.genre_name, COUNT(DISTINCT f.imdb_id) AS movie_count,
       SUM(CONVERT(DECIMAL(38,0), f.worldwide_revenue)) AS total_worldwide_revenue,
       SUM(CONVERT(DECIMAL(38,0), f.profit)) AS total_profit,
       AVG(f.roi_percentage) AS average_roi_percentage
FROM dbo.dim_genre AS g
LEFT JOIN dbo.bridge_movie_genre AS b ON b.genre_id = g.genre_id
LEFT JOIN dbo.fact_movies AS f ON f.imdb_id = b.imdb_id
GROUP BY g.genre_id, g.genre_name;
GO
CREATE OR ALTER VIEW dbo.vw_distributor_summary AS
SELECT d.distributor_key, d.distributor_name, COUNT_BIG(f.imdb_id) AS movie_count,
       SUM(CONVERT(DECIMAL(38,0), f.worldwide_revenue)) AS total_worldwide_revenue,
       SUM(CONVERT(DECIMAL(38,0), f.budget)) AS total_budget,
       SUM(CONVERT(DECIMAL(38,0), f.profit)) AS total_profit,
       AVG(f.roi_percentage) AS average_roi_percentage
FROM dbo.dim_distributor AS d
LEFT JOIN dbo.fact_movies AS f ON f.distributor_key = d.distributor_key
GROUP BY d.distributor_key, d.distributor_name;
GO
CREATE OR ALTER VIEW dbo.vw_oscar_impact AS
SELECT f.has_oscar_win, COUNT_BIG(*) AS movie_count,
       SUM(CONVERT(DECIMAL(38,0), f.worldwide_revenue)) AS total_worldwide_revenue,
       AVG(CONVERT(FLOAT, f.worldwide_revenue)) AS average_worldwide_revenue,
       SUM(CONVERT(DECIMAL(38,0), f.oscar_wins)) AS total_oscar_wins,
       AVG(f.roi_percentage) AS average_roi_percentage
FROM dbo.fact_movies AS f
GROUP BY f.has_oscar_win;
GO
