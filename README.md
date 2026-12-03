# Pipeline Airflow - Calango Investimentos

Pipeline no Apache Airflow com `CeleryExecutor`, Redis, Flower e PostgreSQL para ingerir dados da FakeStore API (`users`, `products` e `carts`) em paralelo, com suporte a workers fixos, workers dinâmicos e autoscaling (1 a 5 workers).

## O que tem no projeto

- `dags/calango_marketplace_pipeline.py`: DAG usando TaskFlow API (`@dag` / `@task`), timezone `America/Sao_Paulo` (`pendulum`) e `catchup=False`. Faz a captura paralela dos 3 endpoints e grava no PostgreSQL.
- `sql/init_marketplace.sql`: criação das tabelas `raw_users`, `raw_products`, `raw_carts` e `pipeline_audit_runs`.
- `docker-compose-fixed.yaml`: configuração com 3 workers fixos.
- `docker-compose.yaml`: configuração com serviço `airflow-worker` escalável (`--scale`) e serviço `autoscaler` (profile `autoscaler`).
- `autoscaler/`: script Python que monitora a fila do Redis e sobe/remove containers de worker entre 1 e 5 usando `SIGTERM` (warm shutdown).
- `scripts/trigger_peak.ps1`: dispara 5 execuções simultâneas da DAG para simular pico.

## Como rodar

Opcionalmente copie `.env.example` para `.env` se quiser alterar algum parâmetro.

### 1. Subir com 3 workers fixos

```powershell
docker compose -f docker-compose-fixed.yaml up -d postgres postgres-marketplace redis
docker compose -f docker-compose-fixed.yaml up airflow-init
docker compose -f docker-compose-fixed.yaml up -d airflow-webserver airflow-scheduler airflow-triggerer flower
docker compose -f docker-compose-fixed.yaml up -d airflow-worker-1 airflow-worker-2 airflow-worker-3
```

- Airflow: `http://localhost:8080` (`airflow` / `airflow`)
- Flower: `http://localhost:5555`

Para parar e remover os workers fixos:

```powershell
docker compose -f docker-compose-fixed.yaml stop airflow-worker-1 airflow-worker-2 airflow-worker-3
docker compose -f docker-compose-fixed.yaml rm -f airflow-worker-1 airflow-worker-2 airflow-worker-3
docker compose -f docker-compose-fixed.yaml down
```

### 2. Workers dinâmicos (5 e depois 2 sem derrubar os serviços)

```powershell
docker compose up -d --scale airflow-worker=5
docker compose up -d --scale airflow-worker=2 --no-recreate
```

### 3. Autoscaling (1 a 5 workers) e teste de pico

```powershell
docker compose up -d --scale airflow-worker=1 --no-recreate
docker compose --profile autoscaler up -d --build autoscaler
```

Para disparar o pico (5 execuções ao mesmo tempo com 20s em cada task de captura) e acompanhar os logs:

```powershell
.\scripts\trigger_peak.ps1 -Runs 5 -ProcessingSeconds 20
docker logs -f calango-autoscaler
```

## Conferir dados no Postgres

```powershell
docker exec calango-postgres-marketplace psql -U calango -d marketplace -c "SELECT 'raw_users' AS tabela, COUNT(*) FROM raw_users UNION ALL SELECT 'raw_products', COUNT(*) FROM raw_products UNION ALL SELECT 'raw_carts', COUNT(*) FROM raw_carts UNION ALL SELECT 'pipeline_audit_runs', COUNT(*) FROM pipeline_audit_runs;"
```
