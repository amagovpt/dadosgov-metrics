# dadosgov-metrics

Airflow 2.10 (Python 3.12) com as DAGs de métricas do dados.gov.pt:

- **`metrics_etl`** (a cada 15 min): lê o `metric_event` do MongoDB (udata), grava no
  schema `metric` do Hydra CSV (PostgreSQL), refresca as materialized views e devolve
  os totais (via metrics-api) ao udata.
- **`maintenance`** (diária, 03:00): limpeza de task logs e da metadata do Airflow.

Corre com LocalExecutor: scheduler e webserver no mesmo container
(`scripts/airflow-entrypoint.sh`).

## CI/CD e deploy

O pipeline (`.gitlab/.gitlab-ci.yml`) usa o componente `devops-python-comp` do catálogo
`DevOps-Templates/ci-cd-devops-catalog`, como os restantes componentes dadosgov. No
projeto GitLab, o *CI/CD configuration file* tem de apontar para `.gitlab/.gitlab-ci.yml`.

| Ref | O que corre |
|---|---|
| Merge request, `feature/*` | secret detection, SAST, dependency scanning, testes (`tests/`), ruff |
| `develop` | + Sonar, imagem `X.Y.Z-dev`, container scanning, promote para **DEV** (automático) |
| `release-X.Y.Z` | imagens `-tst` / `-ppr` e promote para **TST** / **PPR** (manual) |
| tag `X.Y.Z` (sem `v`), em `master` | imagem `-prd`, promote para **PRD** (manual), release notes |

- **Versão:** ficheiro `VERSION`. O nome da branch `release-X.Y.Z` e a tag têm de bater certo com ele.
- **Imagem:** `docker/Dockerfile`, publicada no Nexus como `dadosgov/dadosgov-metrics:<versão>-<env>`.
- **Deploy (GitOps):** o promote reescreve a linha da imagem em
  `dadosgov-metrics-deployment.yaml` no repositório `dadosgov/dadosgov-deployment`
  (branches `DEV`/`TST`/`PPR`/`PRD`) e o ArgoCD aplica.

### Em Kubernetes

Um único pod (`replicas: 1`, `strategy: Recreate`, para nunca haver dois schedulers):

1. **initContainer** `python /opt/airflow/setup.py init`, com a mesma imagem. Valida as
   variáveis e a conectividade, corre `airflow db migrate`, cria o admin se não existir,
   aplica o schema `metric` (`scripts/apply_schema.py`, com as migrações pendentes) e
   ativa as DAGs. Se falhar, o pod não arranca.
2. **container** com scheduler + webserver (porta 8080). Os logs vão para um PVC.

Configuração, sem nada no repositório:

| Variável | Origem |
|---|---|
| `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN` | montada pelo `ExternalSecret` com as credenciais de `kubernetes/dadosgov/<env>/airflowpostgresql` (já existe) |
| `AIRFLOW_CONN_HYDRA_POSTGRES_CSV` | montada com as credenciais de `kubernetes/dadosgov/<env>/postgresql` (as do PostgREST, base `hydra_csv`) |
| `AIRFLOW__CORE__FERNET_KEY`, `AIRFLOW__WEBSERVER__SECRET_KEY`, `AIRFLOW_ADMIN_*` | `kubernetes/dadosgov/<env>/metrics` (**a criar**) |
| `AIRFLOW_CONN_MONGO_DEFAULT`, `AIRFLOW_VAR_METRICS_API_URL`, `AIRFLOW__CORE__EXECUTOR` | `env:` do manifest (serviços internos do cluster) |

Propriedades a criar em `kubernetes/dadosgov/<env>/metrics`:
- `AIRFLOW_FERNET_KEY` e `AIRFLOW_WEBSERVER_SECRET_KEY` (a forma de as gerar está no `.envExample`);
- `AIRFLOW_ADMIN_MAIL`, `AIRFLOW_ADMIN_FIRSTNAME`, `AIRFLOW_ADMIN_NAME` e `AIRFLOW_ADMIN_PASSWORD`.

As passwords entram nas URIs escapadas (`urlquery` no template do `ExternalSecret`).

Operações num pod a correr:

```
kubectl -n dev-dadosgov-be exec deploy/dev-dadosgov-be-metrics-deployment -- python /opt/airflow/setup.py check
kubectl -n dev-dadosgov-be exec deploy/dev-dadosgov-be-metrics-deployment -- python /opt/airflow/setup.py apply-schema --dry-run
kubectl -n dev-dadosgov-be port-forward svc/dev-dadosgov-be-metrics-service 8080:8080   # UI
```

### `setup.py`

Já não é o instalador interativo da VM. É o bootstrap não interativo que corre
**dentro da imagem**:

```
python setup.py [init]                # default: check + db migrate + admin + schema + DAGs
python setup.py check                 # só variáveis e conectividade (Hydra, MongoDB, metrics-api)
python setup.py apply-schema [--dry-run]
```

Todos os passos são idempotentes, por isso corre a cada arranque do pod.

## Desenvolvimento local

```
cp .envExample .env        # preencher (o ficheiro explica como gerar as chaves)
docker compose up --build  # postgres + airflow-init (setup.py init) + webserver
# UI em http://localhost:$AIRFLOW_WEBSERVER_PORT, login AIRFLOW_ADMIN_MAIL / AIRFLOW_ADMIN_PASSWORD
```

O compose monta `./dags` e `./scripts` por cima dos da imagem, para editar sem rebuild.

Testes e lint, na mesma imagem que o CI usa:

```
docker run --rm -v "$PWD":/src -w /src --entrypoint bash apache/airflow:2.10.5-python3.12 \
  -c "pip install -q -r requirements-dev.txt && python -m pytest tests/ --cov=dags && ruff check ."
```

## Scripts do Matomo (`scripts/matomo/`)

São ferramentas pontuais de importação, que não entram na imagem. O dump
`metrics-full.sql` (dados reais, ~31 MB) deixou de ser versionado. Para o usar, é
preciso colocá-lo em `scripts/matomo/` ou passá-lo como argumento ao
`import_matomo_metrics.py`.

## Manutenção: logs e metadata

Os task logs escritos em `./logs` (bind-mount de `/opt/airflow/logs`) não são cobertos
por nenhum mecanismo nativo do Airflow nem pelo Docker: o bloco `logging:` do
`docker-compose.yml` (`max-size: 50m`, `max-file: 5`) limita apenas os logs de
stdout/stderr no driver `json-file`, não ficheiros dentro do bind-mount.

A remoção é feita pela DAG **`maintenance`** (`dags/maintenance.py`), diária às 03:00,
cuja task `prune_logs` invoca `scripts/prune-logs.sh` dentro do container:

| | |
|---|---|
| Critério 1 — idade | `RETENTION_DAYS=3` (efetiva ~4 dias, ver nota abaixo) |
| Critério 2 — tamanho | `MAX_MB=1024` (rede de segurança, ver nota abaixo) |
| Proteção | ficheiros com menos de `MIN_AGE_MIN=60` minutos nunca são removidos pelo tamanho |
| Diretório | `/opt/airflow/logs` (via `AIRFLOW_LOG_DIR`) |
| Agendamento | `schedule="0 3 * * *"` |

Os dois critérios aplicam-se por esta ordem: primeiro remove-se por idade; se a
árvore continuar acima do tecto, removem-se os ficheiros mais antigos até ficar
abaixo. O tecto existe para o caso de um pico de atividade encher o disco dentro
da janela de retenção, antes de a idade chegar para limpar.

**O tecto tem de ficar bem acima do volume normal de `RETENTION_DAYS`**, senão
passa a dominar e a retenção real cai para os 60 minutos do `MIN_AGE_MIN`. O
antigo default de 250 MB vinha do cap `json-file` dos composes, o que era uma
analogia errada — esse cap é por container e só para stdout, enquanto isto é o
agregado dos task logs de todas as DAGs. A 2026-09-17 essa afinação apagou 14 GB
de logs com menos de um dia sem o critério de idade chegar a aplicar-se.

A proteção dos 60 minutos evita apagar ficheiros que possam estar a ser escritos
por tarefas em execução. Se, por causa dela, o tecto não for atingido, o script
avisa em vez de forçar — é o que acontece quando um único ficheiro recente é
maior que o tecto (p. ex. `dag_processor_manager.log`, que o Airflow escreve
continuamente).

As duas DAGs têm `is_paused_upon_creation=False` para não nascerem em pausa
(`airflow.cfg` tem `dags_are_paused_at_creation = True`), e o `setup.py init`
despausa-as se já existirem em pausa na metadata DB. As duas coisas são
necessárias: o flag cobre uma metadata DB nova (as DAGs só são registadas depois
de o scheduler arrancar), o unpause cobre o caso de a DAG já lá estar.

**Nota sobre a retenção:** `find -mtime +3` só apanha ficheiros com 4 dias completos,
por isso a retenção efetiva é ~4 dias, não 3. É normal ver ficheiros de 4 dias à
espera da passagem seguinte. Para reter mesmo 3 dias, usar `RETENTION_DAYS=2`.

### Metadata do Airflow (`./pg-airflow`)

O Airflow não apaga histórico por si, e `AIRFLOW__LOGGING__*` não tem nada a ver
com isto. As tasks `db_clean_xcom` e `db_clean_metadata` da mesma DAG correm
`airflow db clean`:

| | |
|---|---|
| `db_clean_xcom` | `XCOM_RETENTION_DAYS=2` |
| `db_clean_metadata` | `META_RETENTION_DAYS=90` (`log`, `job`, `task_instance`, `dag_run`, …) |

O XCom está separado porque é a tabela que cresce a sério: o retorno de
`metrics_etl.extract_tracking_events` é o histórico completo do `metric_event`
(~148 MB por run, 96 runs/dia), consumido pelas três tasks a jusante do mesmo
run. Sem limpeza chegou aos **12 GB em dois meses**.

Dois detalhes que não são opcionais:

- **`--skip-archive`.** Por omissão o `db clean` copia as linhas purgadas para
  tabelas `_airflow_deleted__<tabela>__<ts>` e o disco não desce.
- **O `DELETE` não devolve espaço ao SO.** O autovacuum apenas o marca como
  reutilizável, pelo que a tabela estabiliza em vez de encolher. O `VACUUM FULL
  xcom` de 2026-09-17 recuperou ~5,6 GB; ficaram ~6,3 GB de linhas vivas
  anteriores à correção do payload, que só saem pela retenção a 2026-09-19 — aí
  um segundo `VACUUM FULL` pontual recupera esse resto. Depois, em regime
  permanente, não é preciso repetir.

**Causa raiz — corrigida a 2026-09-17.** Ver a secção seguinte.

Para correr a limpeza manualmente:

```
kubectl -n dev-dadosgov-be exec deploy/dev-dadosgov-be-metrics-deployment -- airflow dags trigger maintenance
docker exec airflow-<env>-<name> airflow dags trigger maintenance   # compose local
```

### Janela das agregações diárias (`metrics_etl`)

O `extract_tracking_events` agregava o `metric_event` sem qualquer filtro de
data, por isso cada run re-extraía o histórico completo: **147,3 MB por run, 96
runs por dia**, dos quais 95% eram o mesmo bloco histórico re-enviado de cada
vez (689 184 entradas diárias, das quais só 88 nos últimos 14 dias).

As agregações são de duas classes e **só uma pode ser janelada**:

| classe | chaves | janelável? |
|---|---|---|
| Diárias | `dataset_views_daily`, `resource_downloads_daily` | **sim** |
| Totais cumulativos | `dataset_views`, `dataset_downloads`, `resource_downloads`, `org_views`, `reuse_views`, `dataservice_views`, `site_counts` | **não** |

Os totais vão para o MongoDB/udata como valores absolutos: filtrá-los por data
tornava-os "totais dos últimos N dias", ou seja valores errados. Por isso a
janela aplica-se apenas aos dois `$match` das diárias — e note-se que esses
`$match` são **strings idênticas** às das agregações cumulativas, pelo que
qualquer edição por substituição de texto tem de ser ancorada no comentário.

A janela é a `DAILY_WINDOW_DAYS` (14 dias), configurável pela Variable
`METRICS_DAILY_WINDOW_DAYS`. **`0` desliga o filtro** e corre sobre o histórico
completo, para um backfill de um ambiente novo.

Porque é seguro: os destinos fazem `INSERT ... ON CONFLICT (dataset_id,
date_metric) DO UPDATE` — UPSERT puro, sem `DELETE` nem `TRUNCATE` — pelo que
reprocessar só a janela recente é equivalente a reprocessar tudo, e as linhas
antigas ficam como estão. E têm de ficar: o `metric.visits_datasets` tinha
962 764 linhas desde **2018-07-24**, enquanto o `metric_event` no Mongo tem TTL
de **90 dias** (índice `created_at_1`, `expireAfterSeconds=7776000`). O Mongo é a
store de curto prazo, o Postgres é o armazém.

**O corte da janela é à meia-noite UTC**, nunca "agora − N dias" com hora. As
diárias agrupam por dia e o UPSERT faz `SET nb_visit = EXCLUDED.nb_visit`
(substitui). Com um corte a meio do dia, o dia da fronteira entrava só
parcialmente e o seu `nb_visit` era reescrito, a cada run de 15 min, com um
valor cada vez menor — um dia de histórico corrompido por dia, em silêncio.
Alinhado à meia-noite, cada dia está inteiro dentro ou inteiro fora da janela.
Foi um achado da auditoria de 2026-09-17: estava latente porque a fronteira caía
no intervalo sem eventos descrito abaixo.

14 dias em vez de 7 porque não custa nada — a atividade recente é pouca e as
duas janelas dão o mesmo payload — e dá margem para eventos que cheguem
atrasados.

> **Atenção ao interagir com a falha de ingestão descrita abaixo.** A janela
> tolera eventos atrasados até `DAILY_WINDOW_DAYS`. Se a ingestão for reparada e
> os eventos em falta forem reinjetados com o `created_at` original (anterior à
> janela), este ETL **não os apanha**. Nesse caso, correr um run com
> `METRICS_DAILY_WINDOW_DAYS=0` (histórico completo) e só depois voltar a 14.

#### Falha de ingestão do `metric_event` (aberta, 2026-08-24)

Detetada a 2026-09-17 ao investigar o `dataset_downloads`. Não é causada por
nada neste repositório — é a montante, na escrita dos eventos:

```
eventos entre 2026-08-25 e 2026-09-08 ....... 0   (15 dias sem nada)
media diaria 2026-08-18..08-24 ......... 68 613/dia
media diaria 2026-09-09..09-17 .............. 57/dia
```

O intervalo vazio está no **meio** da coleção (evento mais antigo 2026-06-19,
mais recente 2026-09-17), por isso não é o TTL a apagar a cauda — é uma
interrupção real, seguida de uma queda de ~1200× que continua. Enquanto isto não
for resolvido, as métricas de Setembro em diante são residuais, e nenhuma
limpeza ou janela o corrige: os dados não existem.

Sintoma visível no destino: `metric.visits_datasets` tem 350 021 linhas em
2026-08 e **135** em 2026-09.


Resultado, validado com as duas versões a correr consecutivamente:

```
payload:            147,3 MB -> 7,2 MB  (-95%)
dataset_views_daily   689 177 -> 88
resource_downloads..   306 064 -> 2
7 totais + total_events idênticos (igualdade profunda)
metric.visits_datasets  962 764 linhas, intactas
```

### Docker no host (build cache e imagens órfãs) — só na VM antiga

> Esta secção aplica-se apenas à VM com docker-compose, que vai ser desligada. Em
> Kubernetes não há host para gerir: `scripts/docker-housekeeping.sh` e os timers
> systemd deixam de ser precisos e podem ser removidos quando a VM for desligada.

O que enche o `/var/lib/docker` não são os logs de stdout — o cap `json-file`
dos composes funciona (90 MB em `containers/` a 2026-09-17). São o **build
cache** e as **imagens sem tag**, que nada limpa: somavam **13,5 GB** a
2026-09-17.

Isto não pode correr numa DAG: o container do Airflow não tem acesso ao
`/var/run/docker.sock`, e montá-lo dar-lhe-ia controlo do daemon do host. Fica
em `scripts/docker-housekeeping.sh` (versionado) chamado por um systemd timer
semanal, que é a única peça no host:

```
/etc/systemd/system/docker-housekeeping.{service,timer}   # OnCalendar=Sun 04:00
  └─ ExecStart=/opt/dadosgov-metrics/scripts/docker-housekeeping.sh
```

```
# correr à mão
sudo systemctl start docker-housekeeping.service
journalctl -u docker-housekeeping.service -n 30
systemctl list-timers docker-housekeeping.timer
```

O script usa `docker image prune -f` (só imagens sem tag) e **nunca**
`docker volume prune`: os volumes `hydra_database-data-15` e
`hydra_database-data-csv-15` aparecem como *dangling* mas contêm dados
Postgres, aparentemente de antes do rename `hydra` → `hydra-pt`. O cabeçalho do
script explica as duas omissões.

O journal do host também não tinha limite (o default é 10% do sistema de
ficheiros, ≈8,7 GB); está limitado a 500 MB pelo drop-in
`/etc/systemd/journald.conf.d/99-maxuse.conf`.

## Supervisão do scheduler

Com LocalExecutor, o scheduler e o webserver correm no mesmo container. O
`scripts/airflow-entrypoint.sh` lança ambos em background e usa `wait -n`: se
qualquer um terminar, o entrypoint sai com código != 0 e o container é reposto com
os dois processos: em Kubernetes pelo `restartPolicy: Always`, no compose local pelo
`restart: on-failure`.

As verificações de saúde testam as duas coisas. No compose, o healthcheck vê o PID
do webserver **e** corre `airflow jobs check --job-type SchedulerJob`. Em Kubernetes,
a readiness faz `GET /health` e a liveness corre `airflow jobs check --local`. Antes
olhava-se apenas para o webserver, pelo que um scheduler morto deixava o container
`healthy`, com a UI a responder e nada a ser agendado (nem o ETL, nem a limpeza de
logs).
