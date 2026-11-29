import socket
import time
from urllib.request import urlopen, Request
import json
import pendulum

from airflow.decorators import dag, task

BASE_URL = "https://fakestoreapi.com"
TZ = pendulum.timezone("America/Sao_Paulo")


def _fetch_endpoint(endpoint: str) -> list:
    url = f"{BASE_URL}/{endpoint.lstrip('/')}"
    req = Request(
        url,
        headers={
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/124.0.0.0 Safari/537.36"
            ),
            "Accept": "application/json, text/plain, */*",
        },
    )
    with urlopen(req, timeout=15) as response:
        payload = json.loads(response.read().decode("utf-8"))
    if not isinstance(payload, list):
        raise ValueError(f"Resposta inesperada em {url}: esperado list, recebido {type(payload)}")
    return payload


@dag(
    dag_id="fakestore_distributed_celery",
    description="Captura paralela de users, products e carts da Fake Store API com CeleryExecutor",
    schedule=None,
    start_date=pendulum.datetime(2025, 1, 1, 0, 0, tz=TZ),
    catchup=False,
    tags=["aula", "celery", "fakestore", "paralelo"],
)
def fakestore_distributed_celery():

    @task
    def start() -> dict:
        hostname = socket.gethostname()
        now_sp = pendulum.now(TZ).to_iso8601_string()
        print(f"[START] Worker={hostname} | Timestamp(America/Sao_Paulo)={now_sp}")
        return {"worker": hostname, "started_at": now_sp}

    @task
    def fetch_users() -> dict:
        hostname = socket.gethostname()
        print(f"[FETCH_USERS] Iniciando no worker={hostname}")
        data = _fetch_endpoint("users")
        time.sleep(20)
        summary = {
            "resource": "users",
            "count": len(data),
            "worker": hostname,
            "status": "ok",
        }
        print(f"[FETCH_USERS] Concluído no worker={hostname}: {summary}")
        return summary

    @task
    def fetch_products() -> dict:
        hostname = socket.gethostname()
        print(f"[FETCH_PRODUCTS] Iniciando no worker={hostname}")
        data = _fetch_endpoint("products")
        time.sleep(20)
        summary = {
            "resource": "products",
            "count": len(data),
            "worker": hostname,
            "status": "ok",
        }
        print(f"[FETCH_PRODUCTS] Concluído no worker={hostname}: {summary}")
        return summary

    @task
    def fetch_carts() -> dict:
        hostname = socket.gethostname()
        print(f"[FETCH_CARTS] Iniciando no worker={hostname}")
        data = _fetch_endpoint("carts")
        time.sleep(20)
        summary = {
            "resource": "carts",
            "count": len(data),
            "worker": hostname,
            "status": "ok",
        }
        print(f"[FETCH_CARTS] Concluído no worker={hostname}: {summary}")
        return summary

    @task
    def summarize(start_info: dict, results: list[dict]) -> dict:
        hostname = socket.gethostname()
        workers_used = sorted({start_info["worker"]} | {r["worker"] for r in results} | {hostname})
        total_records = sum(r["count"] for r in results)

        print(f"[SUMMARIZE] Executando no worker={hostname}")
        for r in results:
            print(f"  - {r['resource']}: {r['count']} registros (worker={r['worker']})")
        print(f"[SUMMARIZE] Total de registros={total_records} | Workers envolvidos={workers_used}")

        return {
            "total_records": total_records,
            "workers_used": workers_used,
            "finished_at": pendulum.now(TZ).to_iso8601_string(),
        }

    inicio = start()
    capturas = [fetch_users(), fetch_products(), fetch_carts()]
    inicio >> capturas
    summarize(inicio, capturas)


fakestore_distributed_celery()