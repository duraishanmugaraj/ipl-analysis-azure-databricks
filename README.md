# IPL Analysis on Azure Databricks

![IPL Analysis on Azure Databricks header](docs/header.svg)

An Azure data pipeline for Indian Premier League team, player, match, and ball-by-ball data. PySpark turns five raw CSVs into Delta tables and five reporting datasets.

## Architecture

![Azure Data Factory runs two Databricks notebooks in order: one reads raw CSVs from Azure Data Lake Storage and writes processed Delta tables, and the other uses those tables to write five reporting datasets.](docs/architecture.svg)

- [Data Factory pipeline](ipl-analysis-adf/pipeline/ipl-data-pipeline.json) orchestrates [processing](process_load.py) and [reporting](presentation_load.py).
- [Input schemas](ipl_schemas.py) define the source CSVs; [profiling reports](DP/) describe the inputs.

## Run the pipeline

1. Provision Azure Data Factory, Azure Databricks, and Azure Data Lake Storage Gen2. Configure the Data Factory linked service and update both notebook paths for your workspace.
2. Upload `Team.csv`, `Player.csv`, `Match.csv`, `Player_match.csv`, and `Ball_By_Ball.csv` to the raw storage location. Configure the `/mnt/ipl-data/` paths using [the mounting notebook](Mounting.py) as a reference. Keep credentials in a secret store.
3. Run `ipl-data-pipeline`. Check `processed/` for Delta tables and `presentation/` for reports. The notebooks overwrite existing outputs, so use a dedicated destination.

[Azure service icons](https://learn.microsoft.com/en-us/azure/architecture/icons/) by Microsoft.
