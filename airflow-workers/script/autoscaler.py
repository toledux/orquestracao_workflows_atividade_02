import fcntl
import json
import math
import os
import signal
import subprocess
import time
import redis

REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_DB = int(os.getenv("REDIS_DB", "0"))
REDIS_PASSWORD = os.getenv("REDIS_PASSWORD") or None
QUEUE_NAME = os.getenv("CELERY_QUEUE", "default")

MIN_WORKERS = 1
MAX_WORKERS = 5
WORKER_CONCURRENCY = int(os.getenv("WORKER_CONCURRENCY", "3"))

# Resolve o diretório raiz do projeto (pai de ./script)
BASE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
COMPOSE_FILE = os.getenv("COMPOSE_FILE", os.path.join(BASE_DIR, "docker-compose.yml"))
COMPOSE_PROJECT = os.getenv("COMPOSE_PROJECT", "airflow-workers")
SERVICE_NAME = os.getenv("SERVICE_NAME", "airflow-worker")

POLL_INTERVAL_SECONDS = int(os.getenv("POLL_INTERVAL_SECONDS", "5"))
COOLDOWN_CYCLES = int(os.getenv("COOLDOWN_CYCLES", "4"))  # 4 * 5s = 20s sem fila para scale down
LOCK_PATH = os.getenv("AUTOSCALER_LOCK_PATH", "/tmp/airflow_worker_autoscaler.lock")

_RUNNING = True


def _handle_stop(signum, frame):
    global _RUNNING
    _RUNNING = False
    print(f"\n[AUTOSCALER] Sinal {signum} recebido. Encerrando com segurança...")


def acquire_lock():
    lock_file = open(LOCK_PATH, "w")
    try:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        return lock_file
    except BlockingIOError:
        raise RuntimeError(f"Outra instância do autoscaler já está em execução ({LOCK_PATH}).")


def get_running_workers() -> int:
    cmd = [
        "docker", "compose",
        "-p", COMPOSE_PROJECT,
        "-f", COMPOSE_FILE,
        "ps", "--format", "json", SERVICE_NAME,
    ]
    out = subprocess.check_output(cmd, text=True).strip()
    if not out:
        return 0

    if out.startswith("["):
        containers = json.loads(out)
    else:
        containers = [json.loads(line) for line in out.splitlines() if line.strip()]

    return sum(1 for c in containers if str(c.get("State", "")).lower() == "running")


def scale_to(target: int, reason: str) -> int:
    clamped = max(MIN_WORKERS, min(MAX_WORKERS, target))
    cmd = [
        "docker", "compose",
        "-p", COMPOSE_PROJECT,
        "-f", COMPOSE_FILE,
        "up", "-d", "--no-recreate",
        "--scale", f"{SERVICE_NAME}={clamped}",
    ]
    print(f"[SCALE -> {clamped}] Motivo: {reason}")
    subprocess.run(cmd, check=True)
    return clamped


def main() -> None:
    signal.signal(signal.SIGINT, _handle_stop)
    signal.signal(signal.SIGTERM, _handle_stop)

    lock_file = acquire_lock()
    try:
        client = redis.Redis(
            host=REDIS_HOST,
            port=REDIS_PORT,
            db=REDIS_DB,
            password=REDIS_PASSWORD,
            socket_timeout=5,
        )
        client.ping()

        current = get_running_workers()
        if current < MIN_WORKERS:
            current = scale_to(MIN_WORKERS, "garantir mínimo de 1 worker")
        elif current > MAX_WORKERS:
            current = scale_to(MAX_WORKERS, "respeitar teto de 5 workers")

        idle_cycles = 0
        print(
            f"[AUTOSCALER] Ativo | limites=[{MIN_WORKERS}, {MAX_WORKERS}] | "
            f"concorrência={WORKER_CONCURRENCY} | fila={QUEUE_NAME} | atual={current}"
        )

        while _RUNNING:
            try:
                queue_len = int(client.llen(QUEUE_NAME))
                current = get_running_workers()

                if current < MIN_WORKERS:
                    current = scale_to(MIN_WORKERS, "recuperar mínimo de 1 worker")

                if queue_len > 0:
                    needed = math.ceil(queue_len / WORKER_CONCURRENCY)
                    desired = max(MIN_WORKERS, min(MAX_WORKERS, needed))

                    if desired > current:
                        current = scale_to(
                            desired,
                            f"pico detectado: fila={queue_len} tasks, concorrência={WORKER_CONCURRENCY}",
                        )
                    idle_cycles = 0
                else:
                    if current > MIN_WORKERS:
                        idle_cycles += 1
                        print(
                            f"[IDLE] Fila vazia ({QUEUE_NAME}=0) | ciclo ocioso "
                            f"{idle_cycles}/{COOLDOWN_CYCLES} | workers={current}"
                        )
                        if idle_cycles >= COOLDOWN_CYCLES:
                            next_count = max(MIN_WORKERS, current - 1)
                            current = scale_to(
                                next_count,
                                f"fila vazia por {COOLDOWN_CYCLES} ciclos; drain gracioso (120s)",
                            )
                            idle_cycles = 0
                    else:
                        idle_cycles = 0

            except Exception as exc:
                print(f"[ERROR] Falha na iteração do autoscaler: {exc}")

            time.sleep(POLL_INTERVAL_SECONDS)
    finally:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
        lock_file.close()


if __name__ == "__main__":
    main()