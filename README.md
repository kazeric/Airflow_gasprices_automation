# Airflow — Gas Prices Automation

This repository contains a small Docker Compose-based Apache Airflow setup used for learning and experimentation. It includes two demonstration DAGs:

- a simple test DAG used to verify the environment (`simple_dag.py`)
- an ETL-style DAG to extract, transform and load gas price data (`gasprices.py`)

The goal is to make it easy to boot Airflow locally with Docker, run the a simple test DAG, and inspect a more realistic ETL DAG for gas prices.

## Prerequisites

- Docker (20.x+ recommended)
- Docker Compose (v2 recommended; if you use the docker CLI plugin the `docker compose` command also works)
- A POSIX shell (instructions assume bash)

Check Docker is available:

```bash
docker --version
docker compose version  # or `docker-compose --version` depending on your setup
```

## Quickstart

1. Open a terminal at the project root (the folder that contains `docker-compose.yaml`).
2. Start the stack in detached mode:

```bash
cd docker_airflow
docker compose up -d
```

3. Watch the logs while services start:

```bash
docker compose logs -f
```

4. Open the Airflow UI in your browser (default):

- http://localhost:8080

Note: service names in the commands below assume the Compose service for the webserver is called `webserver`. If your `docker-compose.yaml` uses a different name (for example `airflow-webserver`), replace `webserver` with the correct service name.

## DAGs included

- `simple_dag.py` — a minimal DAG useful to confirm Airflow and the scheduler are running. It contains two simple tasks that print messages.
- `gasprices.py` — an ETL-style DAG that demonstrates extracting gas price data, transforming it and loading the results. Typical task ids include `extract_gasprices`, `transform_gasprices`, and `load_gasprices`.

Open the `dags/` directory to inspect the code for each DAG.

## Files of interest

- `docker-compose.yaml` — Compose configuration used to run Airflow services.
- `dags/simple_dag.py` — small test DAG used to verify the environment.
- `dags/gasprices.py` — ETL DAG for gas price data (extract/transform/load).

## Troubleshooting

- Web UI not showing DAGs: ensure the scheduler is running and the DAG files have no syntax errors. Check the scheduler logs and the DAG processor logs in `docker compose logs`.
- Permission errors for mounted volumes: if the Compose mounts host directories (for example for logs or DAGs) you may need to set the correct ownership (matching the Airflow UID). A common pattern is to set `AIRFLOW_UID=$(id -u)` before starting the stack.
- Import errors in DAGs: check the Python imports in `dags/` and verify packages used by the DAGs are installed in the image. Look at the webserver or scheduler logs for stack traces.
