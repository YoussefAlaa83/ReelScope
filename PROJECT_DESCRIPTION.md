# ReelScope — See Beyond the Screen

ReelScope is an end-to-end data engineering project that brings together movie metadata, audience and critic ratings, and box office information from multiple sources into one structured data platform.

The project collects data from TMDb, OMDb, and Box Office Mojo, where each source provides a different part of the picture. By connecting records through IMDb IDs, ReelScope combines these datasets into a consistent view of each movie, making it possible to explore the relationship between a film's financial performance, ratings, awards, genres, distributors, production companies, and cast and crew.

Behind the scenes, the pipeline follows a Medallion Architecture. Raw source data is preserved in the Bronze layer, then processed and validated with Apache Spark before being organized into Parquet datasets in the Silver layer. The final data is loaded into a SQL Server data warehouse using a Star Schema, providing a structured foundation for reporting and analysis.

Apache Airflow orchestrates the entire workflow through Docker, while incremental extraction, checkpoints, retry handling, and data quality checks help make pipeline execution more reliable and recoverable.

**The goal of ReelScope is simple:** turn scattered movie industry data into a reliable, connected dataset that can answer meaningful questions about what drives a movie's performance, both on and off the screen.
