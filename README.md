# Orquestração de Workflows — Apache Airflow Distribuído (`CeleryExecutor`) e Autoscaling

Este repositório contém a implementação prática da **Atividade 02** de Orquestração de Workflows, demonstrando uma arquitetura distribuída do **Apache Airflow 2.10.3** utilizando `CeleryExecutor`, **Redis** como *message broker*, **PostgreSQL** como banco de metadados, **Flower** para monitoramento de *workers* e um controlador customizado de **autoscaling** baseado na profundidade da fila.

---

## 📋 Visão Geral da Arquitetura

O ambiente foi estruturado de forma desacoplada em duas pilhas principais de serviços no Docker Compose:

1. **Stack de Controle e Orquestração (`airflow-scheduler`):**
   * `airflow-webserver`: Interface web do Airflow (`http://localhost:8080`).
   * `airflow-scheduler`: Responsável pelo *parsing* e agendamento das DAGs.
   * `airflow-triggerer`: Gerenciamento de tarefas assíncronas (*deferrable*).
   * `airflow-flower`: Monitoramento em tempo real dos *workers* Celery (`http://localhost:5555`).
   * `airflow-postgres`: Banco de dados relacional de metadados (PostgreSQL 13).
   * `airflow-redis`: *Message broker* e fila de tarefas (Redis 7.2).
   * `airflow-redis-commander`: Interface visual para inspeção das chaves e filas no Redis (`http://localhost:8081`).

2. **Stack de Execução (`airflow-workers`):**
   * `airflow-worker`: Instâncias responsáveis por consumir e executar as *tasks* da fila `default`.

### Pipeline (`DAG: fakestore_distributed_celery`)
* **`start`**: Inicialização do fluxo.
* **`fetch_users`, `fetch_products`, `fetch_carts`**: Execução paralela (*fan-out*) consumindo a Fake Store API com simulação de carga.
* **`summarize`**: Consolidação (*fan-in*) após a conclusão das três coletas paralelas.

---

## ⚙️ Pré-requisitos

* **Docker** e **Docker Compose** (v2+)
* **Python 3.10+** (para execução do script de *autoscaling*)
* Portas livres no host: `8080` (Airflow UI), `5555` (Flower), `8081` (Redis Commander), `5432` (PostgreSQL) e `6379` (Redis).

---

## 🚀 Passo a Passo de Execução

### 1. Subir a Stack de Controle e Orquestração
Acesse o diretório da stack principal (`airflow-scheduler`) e inicie os serviços base:

```bash
cd airflow-scheduler
docker compose -f docker-compose-scheduler.yaml up -d --build
```

Verifique se todos os containers de controle estão saudáveis:

```bash
docker ps --format "table {{.ID}}\t{{.Image}}\t{{.Names}}\t{{.CreatedAt}}\t{{.Status}}"
```

---

### 2. Provisionamento Estático (3 Workers Fixos)
No diretório da stack de execução (`airflow-workers`), inicie os 3 *workers* com nomes fixos:

```bash
cd ../airflow-workers
docker compose -f docker-compose-workers.yaml up -d --build
```

* Acesse o **Flower** (`http://localhost:5555`) e confirme que `celery@worker-1`, `celery@worker-2` e `celery@worker-3` estão **Online**.
* Acesse o **Airflow UI** (`http://localhost:8080`), ative e dispare a DAG `fakestore_distributed_celery` para validar a execução paralela.

#### Interromper e destruir os workers estáticos:
```bash
docker compose -f docker-compose-workers.yaml down
```

---

### 3. Escala Dinâmica Manual (5 Workers $\rightarrow$ 2 Workers)
Utilize o arquivo de configuração dinâmica (sem `container_name` fixo) para escalar horizontalmente via flag `--scale`:

#### Escalar para 5 Workers:
```bash
docker compose -f docker-compose-workers-dynamic.yaml up -d --build --scale airflow-worker=5
```
* Confira no Flower os 5 novos *workers* ativos (**Online**).

#### Reduzir para 2 Workers sem derrubar os serviços:
```bash
docker compose -f docker-compose-workers-dynamic.yaml up -d --build --scale airflow-worker=2
```
* Observe que 2 *workers* permanecem em execução (`Running`) e os 3 excedentes são removidos (`Removed`).

---

### 4. Escala Automática (*Autoscaling* Baseado na Fila Redis)

#### 4.1. Preparar estado inicial (mínimo de 1 Worker)
Deixe apenas 1 *worker* ativo antes de iniciar o controlador:

```bash
docker compose -f docker-compose-workers-dynamic.yaml up -d --scale airflow-worker=1
```

#### 4.2. Configurar o ambiente Python e iniciar o Autoscaler
Ainda dentro de `airflow-workers`, crie/ative o ambiente virtual, instale as dependências e inicie o controlador:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python autoscaler/autoscaler.py
```

> **Como funciona o Autoscaler:**
> * **Métrica:** Monitora o tamanho da fila `default` no Redis (`LLEN default`).
> * **Limites:** Mínimo de **1** e máximo de **5** *workers* (concorrência de **3** *tasks* por *worker*).
> * **Scale-up:** Imediato quando a demanda na fila excede a capacidade atual ($\lceil \text{fila} / 3 \rceil$).
> * **Scale-down:** Gradual (1 *worker* por vez) após **4 ciclos consecutivos** com a fila vazia (*cooldown* de 120s), garantindo *drain* gracioso sem interromper *tasks* em andamento.

#### 4.3. Simular pico de demanda
Em outro terminal, dispare múltiplas execuções simultâneas da DAG (ex.: 15 execuções):

```bash
for i in $(seq 1 15); do
  docker exec airflow-scheduler airflow dags trigger fakestore_distributed_celery
done
```

#### 4.4. Acompanhar o ciclo completo
1. **Redis Commander (`http://localhost:8081`):** Observe o acúmulo de tarefas na chave `default`.
2. **Terminal do Autoscaler:** Acompanhe o disparo automático de `[SCALE -> 5]` durante o pico.
3. **Flower (`http://localhost:5555`):** Verifique os 5 *workers* **Online** processando até 15 *tasks* simultaneamente.
4. **Retorno ao estado mínimo:** Após o esvaziamento da fila e o período de *cooldown*, acompanhe a redução gradual (`5 -> 4 -> 3 -> 2 -> 1`).
5. **Airflow UI (`http://localhost:8080`):** Confirme na aba **Grid / Graph** que todas as execuções finalizaram com status `success` (0 falhas).

---

## 🧹 Encerramento do Ambiente

Para finalizar toda a infraestrutura ao concluir os testes:

```bash
# No diretório airflow-workers
docker compose -f docker-compose-workers-dynamic.yaml down

# No diretório airflow-scheduler
cd ../airflow-scheduler
docker compose -f docker-compose-scheduler.yaml down -v
```