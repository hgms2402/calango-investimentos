"""
Pipeline de Ingestao do Marketplace - Calango Investimentos
Coleta paralela de Users, Products e Carts via FakeStore API (TaskFlow API)
com persistencia idempotente no PostgreSQL dedicado (marketplace).
"""

from __future__ import annotations

import json
import logging
import os
import socket
import time
from datetime import timedelta
from typing import Any

import pendulum
import psycopg2
import requests
from airflow.decorators import dag, task
from airflow.operators.python import get_current_context

logger = logging.getLogger(__name__)

SAO_PAULO_TZ = pendulum.timezone("America/Sao_Paulo")
FAKESTORE_BASE_URL = "https://fakestoreapi.com"
DEFAULT_PROCESSING_SECONDS = int(os.getenv("SIMULATE_PROCESSING_SECONDS", "20"))


def _get_marketplace_conn():
    """Abre conexao com o banco PostgreSQL dedicado do marketplace."""
    return psycopg2.connect(
        host=os.getenv("MARKETPLACE_DB_HOST", "postgres-marketplace"),
        port=int(os.getenv("MARKETPLACE_DB_PORT", "5432")),
        dbname=os.getenv("MARKETPLACE_DB_NAME", "marketplace"),
        user=os.getenv("MARKETPLACE_DB_USER", "calango"),
        password=os.getenv("MARKETPLACE_DB_PASSWORD", "calango_pass"),
    )


def _get_processing_delay() -> int:
    """Permite sobrescrever o tempo simulado via dag_run.conf['processing_seconds']."""
    context = get_current_context()
    dag_run = context.get("dag_run")
    if dag_run and dag_run.conf and "processing_seconds" in dag_run.conf:
        return int(dag_run.conf["processing_seconds"])
    return DEFAULT_PROCESSING_SECONDS


def _fetch_endpoint(endpoint: str) -> list[dict[str, Any]]:
    """Executa requisicao HTTP GET para a FakeStore API com timeout e retry leve."""
    url = f"{FAKESTORE_BASE_URL}/{endpoint}"
    logger.info("Capturando dados de %s no worker %s", url, socket.gethostname())
    response = requests.get(url, timeout=30)
    response.raise_for_status()
    data = response.json()
    if not isinstance(data, list):
        raise ValueError(f"Resposta inesperada para {endpoint}: esperado list, obtido {type(data)}")
    return data


@dag(
    dag_id="calango_marketplace_ingestion",
    description="Captura paralela de Users, Products e Carts da FakeStore API para o banco do Marketplace",
    schedule="0 * * * *",
    start_date=pendulum.datetime(2025, 1, 1, tz=SAO_PAULO_TZ),
    catchup=False,
    max_active_runs=10,
    default_args={
        "owner": "calango-data-engineering",
        "retries": 2,
        "retry_delay": timedelta(seconds=15),
    },
    tags=["calango", "marketplace", "fakestore", "celery"],
)
def calango_marketplace_ingestion():
    @task(task_id="capture_users")
    def capture_users() -> dict[str, Any]:
        started = time.monotonic()
        worker_host = socket.gethostname()
        delay = _get_processing_delay()

        users = _fetch_endpoint("users")
        if delay > 0:
            logger.info("[users] Simulando processamento de %ds no worker %s...", delay, worker_host)
            time.sleep(delay)

        with _get_marketplace_conn() as conn:
            with conn.cursor() as cur:
                for u in users:
                    name = u.get("name") or {}
                    address = u.get("address") or {}
                    cur.execute(
                        """
                        INSERT INTO raw_users (
                            id, email, username, first_name, last_name, city, phone, payload, ingested_at
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s::jsonb, NOW())
                        ON CONFLICT (id) DO UPDATE SET
                            email = EXCLUDED.email,
                            username = EXCLUDED.username,
                            first_name = EXCLUDED.first_name,
                            last_name = EXCLUDED.last_name,
                            city = EXCLUDED.city,
                            phone = EXCLUDED.phone,
                            payload = EXCLUDED.payload,
                            ingested_at = NOW();
                        """,
                        (
                            u["id"],
                            u.get("email"),
                            u.get("username"),
                            name.get("firstname"),
                            name.get("lastname"),
                            address.get("city"),
                            u.get("phone"),
                            json.dumps(u),
                        ),
                    )
            conn.commit()

        elapsed = round(time.monotonic() - started, 2)
        logger.info("[users] %d registros persistidos em %.2fs (worker=%s)", len(users), elapsed, worker_host)
        # XCom automatico: retorna apenas metadados pequenos
        return {
            "entity": "users",
            "records": len(users),
            "worker": worker_host,
            "duration_s": elapsed,
        }

    @task(task_id="capture_products")
    def capture_products() -> dict[str, Any]:
        started = time.monotonic()
        worker_host = socket.gethostname()
        delay = _get_processing_delay()

        products = _fetch_endpoint("products")
        if delay > 0:
            logger.info("[products] Simulando processamento de %ds no worker %s...", delay, worker_host)
            time.sleep(delay)

        with _get_marketplace_conn() as conn:
            with conn.cursor() as cur:
                for p in products:
                    rating = p.get("rating") or {}
                    cur.execute(
                        """
                        INSERT INTO raw_products (
                            id, title, price, category, description, image, rating_rate, rating_count, payload, ingested_at
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb, NOW())
                        ON CONFLICT (id) DO UPDATE SET
                            title = EXCLUDED.title,
                            price = EXCLUDED.price,
                            category = EXCLUDED.category,
                            description = EXCLUDED.description,
                            image = EXCLUDED.image,
                            rating_rate = EXCLUDED.rating_rate,
                            rating_count = EXCLUDED.rating_count,
                            payload = EXCLUDED.payload,
                            ingested_at = NOW();
                        """,
                        (
                            p["id"],
                            p.get("title"),
                            p.get("price"),
                            p.get("category"),
                            p.get("description"),
                            p.get("image"),
                            rating.get("rate"),
                            rating.get("count"),
                            json.dumps(p),
                        ),
                    )
            conn.commit()

        elapsed = round(time.monotonic() - started, 2)
        logger.info("[products] %d registros persistidos em %.2fs (worker=%s)", len(products), elapsed, worker_host)
        return {
            "entity": "products",
            "records": len(products),
            "worker": worker_host,
            "duration_s": elapsed,
        }

    @task(task_id="capture_carts")
    def capture_carts() -> dict[str, Any]:
        started = time.monotonic()
        worker_host = socket.gethostname()
        delay = _get_processing_delay()

        carts = _fetch_endpoint("carts")
        if delay > 0:
            logger.info("[carts] Simulando processamento de %ds no worker %s...", delay, worker_host)
            time.sleep(delay)

        with _get_marketplace_conn() as conn:
            with conn.cursor() as cur:
                for c in carts:
                    items = c.get("products") or []
                    total_items = sum(int(item.get("quantity", 0)) for item in items)
                    cur.execute(
                        """
                        INSERT INTO raw_carts (
                            id, user_id, cart_date, products_count, total_items, payload, ingested_at
                        )
                        VALUES (%s, %s, %s, %s, %s, %s::jsonb, NOW())
                        ON CONFLICT (id) DO UPDATE SET
                            user_id = EXCLUDED.user_id,
                            cart_date = EXCLUDED.cart_date,
                            products_count = EXCLUDED.products_count,
                            total_items = EXCLUDED.total_items,
                            payload = EXCLUDED.payload,
                            ingested_at = NOW();
                        """,
                        (
                            c["id"],
                            c.get("userId"),
                            c.get("date"),
                            len(items),
                            total_items,
                            json.dumps(c),
                        ),
                    )
            conn.commit()

        elapsed = round(time.monotonic() - started, 2)
        logger.info("[carts] %d registros persistidos em %.2fs (worker=%s)", len(carts), elapsed, worker_host)
        return {
            "entity": "carts",
            "records": len(carts),
            "worker": worker_host,
            "duration_s": elapsed,
        }

    @task(task_id="register_audit_summary")
    def register_audit_summary(
        users_meta: dict[str, Any],
        products_meta: dict[str, Any],
        carts_meta: dict[str, Any],
    ) -> dict[str, Any]:
        context = get_current_context()
        run_id = context["run_id"]
        dag_id = context["dag"].dag_id
        logical_date = context["logical_date"]

        total_records = users_meta["records"] + products_meta["records"] + carts_meta["records"]
        workers_used = sorted({users_meta["worker"], products_meta["worker"], carts_meta["worker"]})

        with _get_marketplace_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO pipeline_audit_runs (
                        run_id, dag_id, logical_date, users_count, products_count, carts_count,
                        total_records, workers_used, status, created_at
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'SUCCESS', NOW())
                    ON CONFLICT (run_id) DO UPDATE SET
                        users_count = EXCLUDED.users_count,
                        products_count = EXCLUDED.products_count,
                        carts_count = EXCLUDED.carts_count,
                        total_records = EXCLUDED.total_records,
                        workers_used = EXCLUDED.workers_used,
                        status = EXCLUDED.status,
                        created_at = NOW();
                    """,
                    (
                        run_id,
                        dag_id,
                        logical_date,
                        users_meta["records"],
                        products_meta["records"],
                        carts_meta["records"],
                        total_records,
                        ",".join(workers_used),
                    ),
                )
            conn.commit()

        summary = {
            "run_id": run_id,
            "users": users_meta["records"],
            "products": products_meta["records"],
            "carts": carts_meta["records"],
            "total_records": total_records,
            "workers_used": workers_used,
        }
        logger.info("Auditoria registrada com sucesso: %s", summary)
        return summary

    # Execucao paralela das 3 capturas; dependencias definidas via chamadas TaskFlow
    users_meta = capture_users()
    products_meta = capture_products()
    carts_meta = capture_carts()
    register_audit_summary(users_meta, products_meta, carts_meta)


calango_marketplace_ingestion()
