"""
Autoscaler dinamico de Celery Workers para Apache Airflow (Docker Compose).
Calango Investimentos - Escala automatica entre MIN_WORKERS (1) e MAX_WORKERS (5)
com graceful shutdown (sem perda de trabalho).

Metricas monitoradas:
  1. Profundidade da fila Celery no Redis (LLEN default)
  2. Tasks ativas e reservadas por worker via Flower REST API (/api/workers)

Garantia de zero perda de trabalho (Graceful Scale-Down):
  - Seleciona apenas workers ociosos (active == 0 e reserved == 0).
  - Cancela o consumo da fila antes de encerrar (cancel-consumer via Flower API).
  - Envia SIGTERM via docker stop com timeout longo (120s), acionando o warm shutdown
    do Celery, que conclui qualquer task em andamento antes de finalizar o processo.
"""

from __future__ import annotations

import csv
import logging
import math
import os
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import docker
import redis
import requests

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("calango-autoscaler")

REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_QUEUE = os.getenv("REDIS_QUEUE", "default")
FLOWER_URL = os.getenv("FLOWER_URL", "http://flower:5555").rstrip("/")

COMPOSE_PROJECT = os.getenv("COMPOSE_PROJECT", "orq-workflow-2")
WORKER_SERVICE = os.getenv("WORKER_SERVICE", "airflow-worker")

MIN_WORKERS = int(os.getenv("MIN_WORKERS", "1"))
MAX_WORKERS = int(os.getenv("MAX_WORKERS", "5"))
WORKER_CONCURRENCY = int(os.getenv("WORKER_CONCURRENCY", "2"))

POLL_INTERVAL = int(os.getenv("POLL_INTERVAL_SECONDS", "5"))
SCALE_UP_COOLDOWN = int(os.getenv("SCALE_UP_COOLDOWN_SECONDS", "5"))
SCALE_DOWN_COOLDOWN = int(os.getenv("SCALE_DOWN_COOLDOWN_SECONDS", "20"))
GRACEFUL_STOP_TIMEOUT = int(os.getenv("GRACEFUL_STOP_TIMEOUT_SECONDS", "120"))
METRICS_FILE = Path(os.getenv("METRICS_FILE", "/metrics/autoscaler_metrics.csv"))


def get_worker_containers(client: docker.DockerClient) -> list[Any]:
    """Lista containers ativos do servico airflow-worker no projeto Compose."""
    containers = client.containers.list(
        filters={
            "label": [
                f"com.docker.compose.project={COMPOSE_PROJECT}",
                f"com.docker.compose.service={WORKER_SERVICE}",
            ],
            "status": "running",
        }
    )
    return sorted(containers, key=lambda c: c.name)


def get_all_worker_container_numbers(client: docker.DockerClient) -> set[int]:
    """Retorna os numeros de replica ja usados (inclusive parados) para evitar colisao de nome."""
    containers = client.containers.list(
        all=True,
        filters={
            "label": [
                f"com.docker.compose.project={COMPOSE_PROJECT}",
                f"com.docker.compose.service={WORKER_SERVICE}",
            ]
        },
    )
    nums: set[int] = set()
    for c in containers:
        raw = c.labels.get("com.docker.compose.container-number", "")
        if raw.isdigit():
            nums.add(int(raw))
    return nums


def get_queue_length(r: redis.Redis) -> int:
    try:
        return int(r.llen(REDIS_QUEUE))
    except Exception as exc:
        logger.warning("Erro ao consultar Redis: %s", exc)
        return 0


def get_flower_worker_stats() -> dict[str, dict[str, int]]:
    """
    Retorna mapa {hostname: {"active": N, "reserved": M}} via Flower API.
    """
    stats: dict[str, dict[str, int]] = {}
    try:
        resp = requests.get(f"{FLOWER_URL}/api/workers", timeout=5)
        resp.raise_for_status()
        payload = resp.json()
        if not isinstance(payload, dict):
            return stats
        for worker_name, info in payload.items():
            # worker_name no formato "celery@<hostname>"
            hostname = worker_name.split("@", 1)[-1]
            active_list = info.get("active") or []
            reserved_list = info.get("reserved") or []
            stats[hostname] = {
                "worker_name": worker_name,
                "active": len(active_list),
                "reserved": len(reserved_list),
            }
    except Exception as exc:
        logger.warning("Erro ao consultar Flower API (%s): %s", FLOWER_URL, exc)
    return stats


def cancel_worker_consumer(worker_name: str) -> None:
    """Solicita ao Flower que o worker pare de consumir novas tasks da fila antes do shutdown."""
    try:
        url = f"{FLOWER_URL}/api/worker/queue/cancel-consumer/{worker_name}"
        requests.post(url, params={"queue": REDIS_QUEUE}, timeout=5)
        logger.info("Consumer cancelado para %s na fila '%s'", worker_name, REDIS_QUEUE)
    except Exception as exc:
        logger.debug("Aviso ao cancelar consumer de %s (prosseguindo com SIGTERM): %s", worker_name, exc)


def spawn_worker(client: docker.DockerClient, template: Any) -> Any:
    """Clona a configuracao do container worker template para escalar horizontalmente."""
    used_nums = get_all_worker_container_numbers(client)
    next_num = 1
    while next_num in used_nums:
        next_num += 1

    attrs = template.attrs
    cfg = attrs["Config"]
    host_cfg = attrs["HostConfig"]
    networks = list((attrs.get("NetworkSettings", {}).get("Networks") or {}).keys())
    primary_network = networks[0] if networks else "calango-net"

    labels = dict(cfg.get("Labels") or {})
    labels["com.docker.compose.container-number"] = str(next_num)
    labels["calango.autoscaler.managed"] = "true"

    new_name = f"{COMPOSE_PROJECT}-{WORKER_SERVICE}-{next_num}"
    logger.info("Criando novo worker container: %s (rede=%s)", new_name, primary_network)

    container = client.containers.run(
        image=cfg["Image"],
        command=cfg.get("Cmd"),
        environment=cfg.get("Env"),
        user=cfg.get("User"),
        volumes=host_cfg.get("Binds"),
        network=primary_network,
        labels=labels,
        name=new_name,
        detach=True,
        restart_policy=host_cfg.get("RestartPolicy") or {"Name": "always"},
        stop_signal="SIGTERM",
    )
    return container


def graceful_remove_worker(container: Any, flower_stats: dict[str, dict[str, int]]) -> bool:
    """
    Remove um worker com graceful shutdown:
      1. Cancela consumo de novas tasks no Flower (se disponivel).
      2. Envia SIGTERM com timeout de GRACEFUL_STOP_TIMEOUT segundos (warm shutdown Celery).
      3. Remove o container apos parada limpa.
    """
    hostname = container.attrs["Config"].get("Hostname", "")
    info = flower_stats.get(hostname)
    if info and info.get("worker_name"):
        cancel_worker_consumer(info["worker_name"])
        time.sleep(2)

    logger.info(
        "Encerrando worker %s (hostname=%s) com graceful shutdown (SIGTERM, timeout=%ds)...",
        container.name,
        hostname,
        GRACEFUL_STOP_TIMEOUT,
    )
    container.stop(timeout=GRACEFUL_STOP_TIMEOUT)
    container.remove()
    logger.info("Worker %s encerrado e removido com sucesso sem perda de trabalho.", container.name)
    return True


def init_metrics_file() -> None:
    METRICS_FILE.parent.mkdir(parents=True, exist_ok=True)
    if not METRICS_FILE.exists():
        with METRICS_FILE.open("w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(["timestamp", "workers", "queued_tasks", "active_tasks", "reserved_tasks", "action"])


def record_metric(workers: int, queued: int, active: int, reserved: int, action: str) -> None:
    ts = datetime.now(timezone.utc).astimezone().strftime("%Y-%m-%d %H:%M:%S")
    with METRICS_FILE.open("a", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow([ts, workers, queued, active, reserved, action])


def main() -> None:
    logger.info(
        "Iniciando Calango Autoscaler | min=%d max=%d concurrency=%d poll=%ds up_cd=%ds down_cd=%ds",
        MIN_WORKERS,
        MAX_WORKERS,
        WORKER_CONCURRENCY,
        POLL_INTERVAL,
        SCALE_UP_COOLDOWN,
        SCALE_DOWN_COOLDOWN,
    )
    init_metrics_file()

    docker_client = docker.from_env()
    redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=0, decode_responses=True)

    last_scale_up = 0.0
    idle_since: float | None = None

    while True:
        try:
            now = time.monotonic()
            workers = get_worker_containers(docker_client)
            current_count = len(workers)
            queued = get_queue_length(redis_client)
            flower_stats = get_flower_worker_stats()

            total_active = sum(v["active"] for v in flower_stats.values())
            total_reserved = sum(v["reserved"] for v in flower_stats.values())
            total_demand = queued + total_active + total_reserved

            action = "HOLD"

            if current_count == 0:
                logger.warning("Nenhum worker em execucao para usar como template. Aguardando...")
                record_metric(0, queued, total_active, total_reserved, "WAIT_TEMPLATE")
                time.sleep(POLL_INTERVAL)
                continue

            # --- LOGICA DE SCALE-UP ---
            desired_from_demand = max(MIN_WORKERS, min(MAX_WORKERS, math.ceil(total_demand / WORKER_CONCURRENCY)))
            if queued > 0 and current_count < MAX_WORKERS:
                desired = max(desired_from_demand, min(MAX_WORKERS, current_count + math.ceil(queued / WORKER_CONCURRENCY)))
            else:
                desired = desired_from_demand

            if desired > current_count:
                idle_since = None
                if (now - last_scale_up) >= SCALE_UP_COOLDOWN:
                    to_add = desired - current_count
                    logger.info(
                        "SCALE-UP acionado: %d -> %d workers (+%d) | queue=%d active=%d reserved=%d",
                        current_count,
                        desired,
                        to_add,
                        queued,
                        total_active,
                        total_reserved,
                    )
                    template = workers[0]
                    for _ in range(to_add):
                        spawn_worker(docker_client, template)
                    last_scale_up = time.monotonic()
                    action = f"SCALE_UP({current_count}->{desired})"
                    current_count = desired
                else:
                    action = "COOLDOWN_UP"

            # --- LOGICA DE SCALE-DOWN (GRACEFUL) ---
            elif queued == 0 and current_count > MIN_WORKERS and current_count > desired_from_demand:
                # Identifica workers comprovadamente ociosos (0 tasks ativas e 0 reservadas)
                idle_candidates = []
                for c in reversed(workers):
                    hostname = c.attrs["Config"].get("Hostname", "")
                    info = flower_stats.get(hostname)
                    if info is None or (info["active"] == 0 and info["reserved"] == 0):
                        idle_candidates.append(c)

                if idle_candidates:
                    if idle_since is None:
                        idle_since = now
                        logger.info(
                            "Ociosidade detectada (workers=%d, needed=%d, idle_candidates=%d). "
                            "Aguardando cooldown de %ds para scale-down...",
                            current_count,
                            desired_from_demand,
                            len(idle_candidates),
                            SCALE_DOWN_COOLDOWN,
                        )
                    elif (now - idle_since) >= SCALE_DOWN_COOLDOWN:
                        victim = idle_candidates[0]
                        logger.info(
                            "SCALE-DOWN acionado: %d -> %d workers | removendo worker ocioso %s",
                            current_count,
                            current_count - 1,
                            victim.name,
                        )
                        graceful_remove_worker(victim, flower_stats)
                        action = f"SCALE_DOWN({current_count}->{current_count - 1})"
                        current_count -= 1
                        # Reseta o timer para fazer step-down gradual e seguro
                        idle_since = time.monotonic() if current_count > MIN_WORKERS else None
                else:
                    # Todos os workers ainda possuem tasks em execucao; nao interrompe nenhum!
                    idle_since = None
                    action = "BUSY_WAIT"
            else:
                idle_since = None

            logger.info(
                "STATUS | workers=%d (min=%d, max=%d) | queue=%d | active=%d | reserved=%d | action=%s",
                current_count,
                MIN_WORKERS,
                MAX_WORKERS,
                queued,
                total_active,
                total_reserved,
                action,
            )
            record_metric(current_count, queued, total_active, total_reserved, action)

        except Exception as exc:
            logger.exception("Erro no ciclo do autoscaler: %s", exc)

        time.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    main()
