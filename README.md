# OraCache

**Показать, что меняет кэш?** Запустите Docker, затем в корне проекта выполните
`python3 scripts/profile-stand-manager.py` и откройте [демостенд](http://127.0.0.1:4090/benchmark).
При первом запуске нажмите **Запустить стенд**. [Требования, Colima и сценарий защиты →](docs/console/demo-defense.md)

## Прогрев пустого кэша из файла

`make build` собирает `bin/oracache-warmup`. Выберите `-mode=batch-put`
для записи через Gateway или `-mode=snapshot` для загрузки готового снимка
в новые Raft-группы. Оба режима принимают NDJSON, по одной записи на строку
с полями `key` и `data` в Base64.

```sh
./bin/oracache-warmup -mode=batch-put -file=dump.ndjson -gateway=127.0.0.1:38080 -partitions=128
./bin/oracache-warmup -mode=snapshot -file=dump.ndjson -output-dir=./warmup-bundle
```

Формат файла, восстановление, ограничения и методика измерений описаны
в [руководстве по прогреву](docs/ADR-007-file-warmup.md).

## Добавление и удаление шарда

[Инструкция по шардированию](docs/sharding-prototype.md) показывает, как подготовить группы в двух регионах и через Gateway перенести ключи при добавлении и удалении шарда. Каталог с `bucket_count: 128` задаёт карту бакетов. В конфигурациях с фиксированными партициями сохраняется прежняя маршрутизация.

## Демо межрегиональной репликации

Выполняйте команды демо из корня проекта. `make build` складывает бинарники в `bin/`, CLI запускается как `./bin/oracache`. [Пошаговые сценарии](docs/mvp-demo/README.md)

Для запуска трёхрегионального стенда нужны Docker Compose, `make`, `curl` и `jq`.

```sh
make demo-up
```

`make demo-up` ждёт маршрут записи в A и локальные маршруты чтения в B и C. После успешного завершения можно отправлять запросы через Gateway. Данные в B и C появляются по мере асинхронной доставки.

Для чтения из A, B и C используйте Gateway на `127.0.0.1:38080`, `127.0.0.1:39080` и `127.0.0.1:40080` соответственно. Записи через любой Gateway идут в A. Трафик по регионам, роли Raft и отставание каждого получателя видны в [Grafana](http://127.0.0.1:33000/d/oracache-mvp).

Для запуска с дополнительным регионом укажите его ноды и назначения в стартовой конфигурации Control Plane. На каждой ноде мастера повторите `--replication-target-region=<регион>` для всех регионов-получателей. На каждой ноде получателя задайте `--replication-source-region` и `--replication-source-group` соответствующей группы мастера. Для одинакового хранения версий и вытеснения ключей используйте одинаковые настройки кеша во всех регионах. [Стартовая топология](configs/cp-replication-compose.json) · [Compose](compose.replication.yaml)

Пороги задаются на всех storage-нодах мастера при запуске. Лимиты журнала учитывают число записей и их размер в JSON на партицию.

> **Предупреждение.** Список `--replication-target-region` и все пороги должны совпадать у всех участников одной Raft-группы мастера. Иначе узлы могут по-разному применить одну и ту же команду, например сбросить позицию реплики при разных размерах очереди. В Compose эти флаги задаются общим блоком для всех нод мастера.

| Флаг storage-node | Переменная Compose | Действие |
| --- | --- | --- |
| `--replication-read-lag-limit` | `ORACACHE_READ_LAG_LIMIT` | При достижении порога мастер приостанавливает локальное чтение. По умолчанию это половина лимита журнала, минимум одна запись. |
| `--replication-outbox-limit` | `ORACACHE_OUTBOX_LIMIT` | Лимит журнала и порог перехода на снимок. При превышении лимита отставшей реплике нужен новый снимок. По умолчанию 10 000 записей. |
| `--replication-outbox-bytes-limit` | `ORACACHE_OUTBOX_BYTES_LIMIT` | Лимит размера журнала в JSON, включая экранирование ключей и Base64. При превышении отставшей реплике нужен новый снимок. По умолчанию берётся меньшее из 128 МиБ и одной восьмой бюджета чекпоинта Raft. |

При явной настройке байтового лимита учитывайте, что в чекпоинт Raft входят также сериализованный Store и метаданные. Порог чтения должен быть не выше лимита числа записей. После явного сигнала от мастера Gateway направляет чтения затронутой партиции в A. Локальный маршрут возвращается после подтверждения актуального состояния от мастера. Gateway при потере связи с Control Plane использует последнюю полученную карту.

С MemoryStore после перезапуска Control Plane ждёт явного разрешения мастера, прежде чем открыть локальное чтение в регионе-реплике. EtcdStore восстанавливает сохранённые решения о чтении; готовность нод подтверждается действующими heartbeat.

Prometheus получает список storage-нод всех трёх регионов из Control Plane. Если CP недоступен, Prometheus продолжит опрашивать известные ноды, а на таймлайне ролей появится пробел. [Targets](http://127.0.0.1:39090/targets)

Очистка: `make demo-down` удаляет и том с последним известным составом Raft. Данные кэша в памяти; не запускай остановленный voter заново с тем же ID в живой группе.

### Поэтапный показ

Начни с пустого стенда (нужны `curl` и `jq`). Запиши ключ после запуска A, затем запусти B и C из той же стартовой конфигурации.

```sh
make demo-up-a
export ORACACHE_ENDPOINT=127.0.0.1:38080
go run ./cmd/oracache put demo:geo before-b --expected-rev=0
make demo-up-b
make demo-up-c
ORACACHE_ENDPOINT=127.0.0.1:39080 go run ./cmd/oracache get demo:geo
ORACACHE_ENDPOINT=127.0.0.1:40080 go run ./cmd/oracache get demo:geo
```

Если реплика ещё догоняет, повтори GET. Проверь `HIT`, исходную ревизию и локальный `servedBy.instance` в каждом регионе. После доставки обе позиции догонят мастер.

```sh
make demo-up-learner
GROUP=region-a/shard-0/replication-1
go run ./cmd/oracache membership add-learner --group-id="$GROUP" --region=region-a --operation-id=add-a4 --peer-id=4 --node-id=a-4 --address=a-4:28091 --raft-address=http://a-4:28191/raft
curl -fsS http://127.0.0.1:38194/status
```

`make demo-up-learner` только запускает процесс. В Targets и на таймлайне `a-4` появится после `add-learner`.

Убедись, что `a-4` стала learner и её `AppliedIndex` дошёл до индекса добавления. Найди лидера A на таймлайне Grafana и останови его, например `make demo-stop-node ID=a-3`. Дождись нового лидера, прочитай контрольный ключ и запиши новое значение через тот же Gateway A. Затем замени погибшего voter на `a-4` (ниже `3` — пример ID погибшего лидера):

```sh
go run ./cmd/oracache membership replace --group-id="$GROUP" --region=region-a --operation-id=replace-dead --old-peer-id=3 --learner-id=4
go run ./cmd/oracache membership get --group-id="$GROUP" --region=region-a
```

Остановленный voter остаётся на таймлайне как «Нет scrape», пока он в составе. После `replace` проверь, что `a-4` стала voter, старая нода исчезла из текущих целей, а новая запись снова доходит в B. Автоматический сценарий входит в `make test-e2e`.

## PoC с Control Plane и Gateway

Локальный стенд: три ноды хранилища в одной группе Raft, Control Plane и API Gateway. Клиент обращается к gateway на `127.0.0.1:28080`.

### Запуск

Из корня репозитория, с Docker Compose:

```sh
docker compose -f compose.cp.yaml up -d --build
curl -fsS http://127.0.0.1:9466/routes
```

Стенд готов, когда в `read_routes` и `write_routes` есть маршрут для партиции `0`. Логи: `docker compose -f compose.cp.yaml logs --tail=50`.

### Запросы через gateway

Для CLI нужен Go 1.27.3.

```sh
export ORACACHE_ENDPOINT=127.0.0.1:28080
go run ./cmd/oracache put demo:key hello  # PUT_STATUS_OK
go run ./cmd/oracache get demo:key        # GET_STATUS_HIT
go run ./cmd/oracache delete demo:key     # DELETE_STATUS_DELETED
go run ./cmd/oracache get demo:key        # GET_STATUS_MISS
```

### Управление составом Raft

Административный gRPC-сервис управления составом работает на том же адресе Gateway.
Например, текущий состав группы стенда:

```sh
go run ./cmd/oracache membership get --group-id=region-a/shard-0/poc-1 --region=region-a --partition-id=0
```

Для добавления ноды запустите её с новым `peer-id` и `node-id`, прежним `group-id`
и `--join`. Затем вызовите `membership add-learner` с её клиентским и Raft-адресом;
после синхронизации — `membership promote` либо `membership replace`. Команды
`membership remove` и `membership get` работают через тот же Gateway.
Каждому изменению нужен уникальный `--operation-id`; при неизвестном результате
повторяйте запрос с тем же ID и параметрами.

### Двунаправленный поток Gateway → Storage (по выбору)

По умолчанию оба процесса используют обычные unary RPC. Чтобы переключить
одиночные `Get` и `Put`, сначала добавьте `--storage-bidi` всем `storage-node`,
затем — `api-gateway`. Отключайте в обратном порядке. Storage продолжает
принимать unary RPC. Если узел не поддерживает поток, Gateway вернёт ошибку,
а не повторит запись через unary. Клиенту ничего менять не нужно; `Delete`,
пакетные и административные запросы остаются unary.

Gateway открывает один поток `Pipe.Run` на адрес Storage при первом `Get` или
`Put`. Каждый запрос идёт отдельным сообщением. Ответы сопоставляются по ID,
порядок не гарантирован. На один поток Gateway по умолчанию допускает 256 ожидающих
запросов. Лимит `--storage-bidi-pending` задаётся на Gateway при включённом
`--storage-bidi`. Ноль оставляет значение по умолчанию. При переполнении
Gateway возвращает `ResourceExhausted` (`storage stream full`). Увеличение
лимита требует памяти и может увеличить задержку. Оно не меняет лимит
в 256 обработчиков на поток в Storage и лимит ожидающих команд Raft. Лимит сообщения 16 МиБ включает внутреннюю обёртку.

Gateway учитывает дедлайн клиента, общий лимит 10 с и лимит попытки 3 с.
Перед отправкой он передаёт остаток времени попытки, а не время на своих часах.
Storage отсчитывает его с приёма сообщения, включая ожидание обработчика.
При отмене после отправки Gateway перестаёт ждать; Storage может завершить
операцию позже. Если зависла сама отправка, отмена прерывает весь поток.

При обрыве потока результат уже отправленного `Put` может быть неизвестен:
Gateway его не повторяет. Новая попытка записи возможна только при явном
отказе без применения (например, `NOT_LEADER`). Для чтений действуют обычные
правила переключения на реплику. Следующий вызов может открыть новый поток.

### Метрики Control Plane и Gateway

Gateway отдаёт `oracache_gateway_partitions_without_route{operation}` на
`/metrics` рядом с `/routes`.

```sh
curl -fsS http://127.0.0.1:9466/metrics
```

После первой карты метрика показывает, для скольких партиций Gateway не
получил маршрут на чтение или запись. Ноль означает полное покрытие карты.
При смене лидера карта может временно потерять маршрут, даже если Raft
позже успешно продолжит работу без смены `config_revision`.

При отдельном запуске `cp-api` метрика
`oracache_cp_heartbeat_age_seconds{region,node_id}` доступна на
`127.0.0.1:9464/metrics` по умолчанию. После истечения TTL она остаётся
видимой, пока пара нода–регион есть в конфигурации. В `compose.cp.yaml`
метрики CP и Storage Node доступны внутри сети Compose.

### Остановка

```sh
docker compose -f compose.cp.yaml down
```

Данные хранятся в памяти. Для чистого запуска пересоздаётся вся группа: перезапуск одной ноды с пустым состоянием под тем же ID не поддерживается.

При переходе на `latestRev` с метками удаления пересоздайте все группы на одной версии и заново прогрейте кэш из источника. Не добавляйте ноду новой версии в старую группу: при повторном применении журнала после удаления последней версии `Put(expected_rev=0)` раньше проходил, а теперь вернёт конфликт. Старые узлы не читают снимки Store с метками удаления.

### Проверить смену лидера

Тест сам поднимает стенд на свободных локальных портах, отключает доступ к Control Plane и останавливает лидера. Он проверяет, что через тот же адрес gateway можно прочитать ранее записанное значение и, после восстановления маршрута, снова записать данные. Для `-race` нужны cgo и C-компилятор.

```sh
GOWORK=off go test -race -count=1 -v ./cmd/api-gateway \
  -run '^TestGatewayRoutesRealRaftThroughLeaderAndControlPlaneLoss$'
```

`make test-e2e` дополнительно запускает стенд в Docker и проверяет чтение и запись через тот же gateway после остановки контейнера лидера. Тест сам поднимает и удаляет свой Compose-проект.

Правила маршрутизации и повторов описаны в [ADR-004](docs/ADR-004-cp-raft-gateway-routing.md).

### Мониторинг реального кластера

Поднимите CP API с MemoryStore, Gateway, три Storage Node одной Raft-группы
и мониторинг в отдельном проекте. При необходимости выберите свободные
локальные порты через переменные окружения.

```sh
docker compose -p oracache-real -f compose.cp.yaml -f compose.cp-observability.yaml up -d --build
curl -fsS http://127.0.0.1:9466/routes
```

Дождитесь маршрута для партиции `0` и выполните команды GET, PUT и DELETE из
раздела «Запросы через gateway». Для графиков на основе `rate` нужен scrape
до запросов и хотя бы ещё один после них. В Compose Gateway публикует
диагностику на loopback, CP API отдаёт `/metrics` на внутреннем порту 9464,
а Storage Node на существующем внутреннем Raft-порту 28191.

- [Дашборд реального кластера](http://127.0.0.1:3000/d/oracache-real-cluster)
- [Цели сбора Prometheus](http://127.0.0.1:9090/targets)

#### Обнаружение Storage Node

Prometheus запрашивает `GET /discovery/storage-nodes?region=region-a` у CP API.
Лидер сообщает через heartbeat полный применённый состав своей Raft-группы.
После `membership add-learner` CP публикует новую ноду как цель сбора.
Для сбора используется схема и `host:port` из `raft_address`, путь всегда
`/metrics`. В конфигурации запуска CP начальные ноды используют поле
`nodes[].raft_address`. Объявленный адрес должен быть доступен из сети
Prometheus. Применённый состав включает learner и outgoing voter в joint
configuration. Нода остаётся целью при потере heartbeat, пока входит хотя бы
в одну отслеживаемую группу.

При первом запуске профиля CP создаёт `/state/membership.json` в томе
`cp-membership` и использует bootstrap-адреса групп, которые ещё не
отчитались. После перезапуска CP восстанавливает применённый состав из
файла. Новый снимок сохраняется при обновлении discovery. При неизвестном
составе, некорректном адресе или ошибке записи CP отвечает `503`.
Работающий Prometheus сохраняет предыдущие цели. При одновременном холодном старте Prometheus
получает сохранённые или первоначальные цели с первым успешным ответом.
Если CP восстанавливается без известного состава области, новый Prometheus
ждёт отчёта лидера. `200 []` означает известную область без целей.
Без `--membership-state` CP при каждом запуске ждёт отчётов Raft.
Heartbeat и карта Gateway обновляются независимо от записи файла.
При недоступности CP матрица сохраняет последний опрошенный состав до
15 минут и помечает его устаревшим.

Храните том вместе с жизненным циклом группы. Для новой группы с нуля
используйте новый `group_id` или новый том при полном сбросе стенда.
Один экземпляр CP владеет файлом. Границу доверия, правила проверки
адресов и поведение при отказах описывает [ADR-005](docs/ADR-005-storage-discovery.md).

```sh
docker compose -p oracache-real -f compose.cp.yaml -f compose.cp-observability.yaml \
  exec -T prometheus wget -qO- 'http://cp-api:9464/discovery/storage-nodes?region=region-a'
curl -fsS "http://127.0.0.1:${ORACACHE_PROMETHEUS_PORT:-9090}/api/v1/targets" |
  jq '.data.activeTargets[] | select(.labels.job == "storage-node") | {labels, scrapeUrl, health}'
```

Профиль репликации опрашивает A, B и C независимо.

```sh
docker compose -f compose.replication.yaml -f compose.replication-observability.yaml up -d --build
```

Проверка изменения состава поднимает отдельные Docker-проекты со свободными
портами. Она запускает новую ноду, вызывает `membership` через Gateway и
проверяет ответы CP, цели Prometheus и запросы панелей Grafana.

```sh
mkdir -p .reports
integration/e2e/check-storage-discovery.sh > .reports/storage-discovery.log 2>&1
GOWORK=off go test -race -count=1 -v ./cmd/api-gateway \
  -run '^TestMembershipThroughGatewayAndCPProjection$'
```

#### Проверка доступности и отказов

Скрипт повторяет чистый запуск и три отказных сценария на отдельных проектах
со свободными портами. Он требует Docker Compose, Go, `curl` и `jq`, выполняет
RPC с дедлайном 3 с и выводит ответы и значения метрик для отчёта.

```sh
mkdir -p .reports
integration/e2e/check-observability.sh > .reports/observability.log 2>&1
```

#### PromQL

```sh
prom_query() {
  curl -fsSG "http://127.0.0.1:${ORACACHE_PROMETHEUS_PORT:-9090}/api/v1/query" \
    --data-urlencode "query=$1" | jq -c '.data.result[]'
}

prom_query 'up{job=~"cp-api|api-gateway|storage-node"}'
prom_query 'sum by (job,operation) (rate(oracache_cache_rpc_total[1m]))'
prom_query 'sum by (job,operation) (rate(oracache_cache_rpc_total{grpc_code!="OK"}[1m])) / (sum by (job,operation) (rate(oracache_cache_rpc_total[1m])) > 0)'
for q in 0.50 0.95 0.99; do
  prom_query "histogram_quantile($q, sum by (job,operation,le) (rate(oracache_cache_rpc_duration_seconds_bucket[1m])))"
done
prom_query 'sum by (job) (rate(oracache_cache_rpc_total{operation="get",grpc_code="OK",outcome="hit"}[1m])) / (sum by (job) (rate(oracache_cache_rpc_total{operation="get",grpc_code="OK",outcome=~"hit|miss|version_not_found"}[1m])) > 0)'
prom_query 'time() - oracache_gateway_config_last_success_timestamp_seconds'
prom_query 'oracache_raft_commit_index - oracache_raft_applied_index'
prom_query 'oracache_raft_follower_lag_entries'
prom_query 'oracache_raft_replica_state'
```

Доля gRPC-ошибок считается среди обработанных RPC. Доменный `MISS`
получает gRPC `OK` и учитывается в знаменателе доли попаданий. PromQL
возвращает долю от 0 до 1, а Grafana показывает её в процентах. Если
за минуту не было подходящих GET, у графика нет значения. Перцентили
рассчитываются отдельно для каждого слоя. Таймер Gateway включает
маршрутизацию, ожидание Storage Node и повторы. Таймер Storage Node
измеряет собственный обработчик, включая ожидание Raft.

| Сигнал | Источник, единицы и проверка |
| --- | --- |
| `oracache_cache_rpc_total`, `oracache_cache_rpc_duration_seconds` | Число завершённых GET, PUT и DELETE и время обработчика в секундах на серверной границе Gateway и Storage Node. Сверьте `outcome`, `grpc_code` и `_count` после клиентских запросов. |
| `oracache_gateway_forward_attempts_total` | Число запущенных исходящих RPC. `reason` выделяет первый вызов, фактический повтор после NOT_LEADER и повтор чтения после временной ошибки. Batch RPC видны в пересылке. |
| `oracache_cp_rpc_duration_seconds` | Время обработчиков `ReportHeartbeat` и `GetConfig` в секундах. Счётчик гистограммы растёт при heartbeat и опросе. |
| `oracache_gateway_config_refresh_total`, `oracache_gateway_config_last_success_timestamp_seconds`, `oracache_gateway_config_revision` | Результаты опроса и применения карты, Unix-время последнего принятого ответа и ревизия применённой карты. Ответ с прежней ревизией подтверждает связь с CP. Сверьте ревизию с `/routes`. |
| `oracache_raft_{is_leader,is_follower,is_learner,has_leader,ready,term,commit_index,applied_index,snapshot_index,last_index}` | Признаки 0/1, терм и позиции в записях лога из одного `Status()` на scrape. Запись продвигает commit и applied. Конец лога включает незакоммиченные записи. Индекс снапшота до первого чекпоинта равен 0. |
| `oracache_cp_raft_member`, `oracache_cp_raft_membership_fresh` | Участники применённого состава и его свежесть: 1 — подтверждён текущим лидером, 0 — последний известный, -1 — неизвестен. |
| `oracache_raft_stage_duration_seconds`, `oracache_raft_transport_send_errors_total` | Время выполнения команды в apply, ожидания результата ReadIndex до ожидания локального apply, кодирования чекпоинта и восстановления Store, в секундах. ReadIndex учитывает полученные результаты. Счётчик отправок учитывает ошибки вызова транспорта. Проверьте `_count` после GET/PUT, после чекпоинта и при установке снапшота. |
| `process_cpu_seconds_total`, `process_resident_memory_bytes`, `go_memstats_heap_alloc_bytes`, `go_goroutines` | CPU-время процесса, RSS, занятый Go heap и число горутин. `rate(process_cpu_seconds_total[1m])` даёт занятые ядра. CPU и RSS проверены в Linux-контейнерах и могут отсутствовать при запуске на macOS. |
| `oracache_storage_keys`, `oracache_storage_accounted_bytes` | `Store.Stats()` на каждой реплике даёт число ключей и байты, списанные из бюджета Store. Эти байты показаны отдельно от RSS. Сверьте изменение после PUT и DELETE. |

Очередь применения считается по двум индексам одной реплики. Снимок
метрик обновляется перед применением группы записей и после завершения
итерации Raft, поэтому короткий разрыв может пройти между scrape. Для оценки
отставания follower используется commit наблюдаемого лидера той же
пары регион–партиция. Правило требует одного лидера в максимальном
наблюдаемом терме, а разницу ограничивает снизу нулём из-за разновременных
scrape. При неизвестном или неоднозначном лидере серия отсутствует.

В «Ролях реплик по партициям» выберите «Регион матрицы» и, если нужно,
конкретную «Партицию матрицы». `All` показывает все партиции выбранного
региона. Строки таблицы — партиции, столбцы — подтверждённые участники.
`Leader` означает единственного наблюдаемого лидера в максимальном терме.
`Follower` и `Learner` показывают роль живой реплики. `Down` означает
`up=0`, `Unknown` — роль ещё неизвестна. При удалении участник исчезает
из текущего состава, а его собранные ранее метрики доступны в истории
Prometheus до окончания срока хранения. Соседняя панель показывает свежесть
состава для выбранных партиций.

#### Ожидаемые сигналы при отказах

| Сценарий | Что проверить |
| --- | --- |
| Остановлен лидер, две ноды живы | `up` остановленной ноды равен 0. Другой лидер появляется с более высоким термом. GET через прежний адрес Gateway возвращает подтверждённую версию, следующий PUT подтверждается. Ревизия карты сохраняется. |
| Разорвана связь Gateway с CP | `rpc_error` растёт, отметка последнего принятого ответа стоит, все пять scrape-целей остаются UP. GET и PUT доступны по последней карте при живой группе. |
| Приостановлены два follower, CP работает | CP остаётся UP, Gateway получает конфигурацию, клиентский PUT с дедлайном теряет подтверждение. Когда лидерство теряется, серия отставания follower отсутствует. После снятия паузы PUT снова подтверждается. |

`up` описывает доступность scrape. Ready и известный лидер показывают
локальное состояние реплики. Доступность записи проверяется подтверждением
реального PUT с дедлайном. Однорегиональный профиль использует MemoryStore
с чекпоинтом состава в CP. При повторном запуске Storage Node начинает с
пустой памятью. Восстановление прежнего участника Raft требует персистентного
состояния Storage Node (#108).

```sh
docker compose -p oracache-real -f compose.cp.yaml -f compose.cp-observability.yaml down --volumes
```

#### Проверка конфигураций Prometheus

```sh
docker run --rm --entrypoint /bin/promtool -v "$PWD/configs/monitoring:/checks:ro" -w /checks \
  prom/prometheus:v3.5.0 check config prometheus.yml prometheus-real.yml prometheus-replication.yml
docker run --rm --entrypoint /bin/promtool -v "$PWD/configs/monitoring:/checks:ro" -w /checks \
  prom/prometheus:v3.5.0 test rules raft-rules.test.yml
```

### Мониторинг синтетических агентов

Этот стенд запускает два агента с заданными ролями партиций, Prometheus
и Grafana. Агенты имитируют heartbeat для проверки метрик. Для проверки
смены лидера реальной Raft-группы используйте стенд выше. Prometheus опрашивает `/metrics` CP API и Gateway каждые 2 с.
Оба веб-интерфейса доступны только через loopback. Grafana открывает готовый
дашборд в режиме просмотра без входа.

```sh
docker compose -f compose.cp-monitoring.yaml config --quiet
docker compose -f compose.cp-monitoring.yaml up -d --build
docker compose -f compose.cp-monitoring.yaml ps
```

- [Дашборд OraCache · Control Plane и Gateway](http://localhost:3000/d/oracache-cp-monitoring)
- [Цели сбора Prometheus](http://localhost:9090/targets)

В терминале те же метрики можно запросить через API Prometheus. Для вывода
меток и значений нужен `jq`.

```sh
prom_query() {
  curl -fsS -G http://localhost:9090/api/v1/query --data-urlencode "query=$1" |
    jq -c '.data.result[] | {labels: .metric, value: (.value[1] | tonumber)}'
}

prom_query 'up{job=~"cp-api|api-gateway"}'
prom_query 'oracache_cp_heartbeat_age_seconds{job="cp-api"}'
prom_query 'oracache_gateway_partitions_without_route{job="api-gateway"}'
```

1. После первых heartbeat, обновления карты и scrape обе цели показывают
   `up=1`. Возраст heartbeat нод `eu-1` и `eu-2` обычно меньше 1 с.
   Число партиций без маршрута равно 0 и для `operation="get"`, и для
   `operation="put"`.
2. Выполните `docker compose -f compose.cp-monitoring.yaml stop eu-1` и
   повторяйте запросы. Возраст heartbeat `eu-1` растёт. Через примерно 20 с
   (TTL 15 с, poll Gateway 2 с, scrape 2 с) обе серии Gateway показывают 64.
   Обе цели сбора по-прежнему показывают `up=1`.
3. Выполните `docker compose -f compose.cp-monitoring.yaml start eu-1`.
   После нового heartbeat, poll и scrape возраст `eu-1` снова меньше 1 с,
   а число партиций без маршрута возвращается к 0 для GET и PUT.

Панели доступности показывают состояние последнего scrape каждой цели.
Если scrape завершился ошибкой, Prometheus отдаёт `up=0`. Если серия
отсутствует, Grafana показывает отсутствие данных. Ноль на графиках GET
и PUT означает, что в текущей карте есть маршрут для всех партиций.

```sh
docker compose -f compose.cp-monitoring.yaml down
```

### CP API с etcd

Поднимите отдельный локальный etcd и укажите его endpoint при запуске CP API.
Docker выделит свободный порт на loopback, а volume сохранит данные etcd.

```sh
make build
docker run -d --name oracache-cp-etcd-local \
  -p 127.0.0.1::2379 -v oracache-cp-etcd-local:/etcd-data \
  quay.io/coreos/etcd:v3.6.16 /usr/local/bin/etcd \
  --listen-client-urls http://0.0.0.0:2379 \
  --advertise-client-urls http://127.0.0.1:2379 --data-dir /etcd-data
docker exec oracache-cp-etcd-local etcdctl endpoint health
./bin/cp-api -store etcd \
  -etcd-endpoints "http://$(docker port oracache-cp-etcd-local 2379/tcp)" \
  -listen 127.0.0.1:50052 -node-ttl 15s -dev-cluster
```

Дождитесь успешного `endpoint health` перед запуском CP API. Для проверки на реальных Raft-репликах используйте адреса нод из вашей
топологии. Для своего bootstrap передайте `-config путь-к-конфигурации`
вместо `-dev-cluster` и настройте ноды на
партиции из этого файла.

- `-etcd-endpoints` принимает список endpoint через запятую. `-etcd-prefix`
  задаёт пространство ключей, по умолчанию `/oracache`. Экземпляры CP API
  одного кластера используют одинаковые prefix и `-node-ttl`.
- Bootstrap создаёт снимок только в пустом namespace. При рестарте CP API
  читает уже опубликованный снимок и его ревизию из etcd, даже если передан
  другой bootstrap-файл.
- Для каталога с бакетами CP сохраняет карту и операции шардирования.
  После рестарта он продолжает перенос с прежним ID операции. Используйте
  один активный CP на префикс. Существующий каталог с бакетами без ключа
  `/sharding/state` блокирует запуск. [Запуск и восстановление карты](docs/sharding-prototype.md#что-сохраняет-etcd-при-перезапуске-cp).
- Каждый heartbeat сохраняет статус с новым lease. etcd принимает TTL в целых
  секундах, поэтому дробная часть округляется вверх. При истечении lease
  Gateway получает недоступную реплику с прежней `config_revision`. Метрика
  возраста heartbeat сохраняется, пока пара нода–регион есть в топологии.
- При отказе etcd работающий CP API возвращает gRPC `Unavailable` на
  heartbeat и config pull. Gateway сохраняет последнюю принятую карту.

```sh
GOWORK=off go test -race -tags=integration -count=1 -timeout=5m -v \
  -run '^TestEtcdControlPlane$' ./cmd/cp-api
```

[ADR-003 — схема StateStore в etcd](docs/ADR-003-cp-etcd-store.md).

---

## PoC без Control Plane

В этом варианте Docker Compose запускает только три `storage-node`. Клиент обращается напрямую к нодам.

Добавление пустой реплики и замена потерявшей состояние ноды без перезапуска
группы описаны в [документации модуля shardraft](docs/shardraft.md#динамический-состав-группы):
схемы вызовов, `--join`, административный HTTP API и ручной пример без Docker.
Тот же Raft-протокол используется и при работе с CP; административный путь
через Gateway описан выше.
Бюджет Store по умолчанию составляет 1280 МиБ (`--max-bytes`). Размер отдельного
Raft-сообщения ограничивает `--max-raft-wire-bytes` (по умолчанию 2 ГиБ).
Для групп с бакетами `storage-node` при запуске [проверяет вместимость снимка полного Store и очередей](docs/shardraft.md#настройки-и-ограничения).
Если лимит сообщения слишком мал, нода вернёт ошибку до запуска Raft.
Методика, измерения на трёх нодах и команды проверки собраны в [отчёте о задержках при checkpoint](docs/checkpoint-latency.md).

### Запустить кластер

Нужны запущенный Docker с Compose и **Go 1.27.3** для клиентской команды и тестов. Все команды ниже запускай из корня репозитория.

```sh
docker compose -f compose.storage.yaml up -d --build
docker compose -f compose.storage.yaml ps
```

Должны запуститься `node-1`, `node-2` и `node-3`. Их клиентские адреса: `127.0.0.1:28091`, `127.0.0.1:28092`, `127.0.0.1:28093` соответственно. Порты доступны только с твоего компьютера. Если нода не запустилась, посмотри `docker compose -f compose.storage.yaml logs --tail=50`.

По умолчанию чтения линеаризуемы. Чтобы читать с лидера без подтверждения
кворума в этом кластере, задай `ORACACHE_STORAGE_READ_MODE=leader-local` при
запуске Compose. При смене лидера или сетевом разрыве возможны устаревшие
ответы, включая `MISS` после подтверждённой записи.
Подробнее: [режимы чтения](docs/shardraft.md#чтения-и-ошибки-маршрутизации).

### Отправить запросы

Сначала найди лидера. Номер ноды заранее неизвестен, а запись и чтение по умолчанию работают только через лидера:

```sh
for port in 28091 28092 28093; do
  printf '\nПорт %s\n' "$port"
  ORACACHE_ENDPOINT="127.0.0.1:$port" go run ./cmd/oracache get --timeout=2s demo:key || continue
done
```

Лидер вернёт JSON: `GET_STATUS_MISS`, если ключ ещё не записан, или `GET_STATUS_HIT`, если он уже есть. Ответ `not leader` от реплики — норма. Если так отвечают все три ноды, подожди пару секунд и повтори. Если всё ещё нет JSON, проверь ошибки CLI, `docker compose -f compose.storage.yaml ps` и логи.

Подставь порт лидера вместо `28091` и попробуй запись, чтение и удаление:

```sh
export ORACACHE_ENDPOINT=127.0.0.1:28091
go run ./cmd/oracache put demo:key hello  # PUT_STATUS_OK
go run ./cmd/oracache get demo:key       # GET_STATUS_HIT, data: aGVsbG8= (hello в base64)
go run ./cmd/oracache delete demo:key    # DELETE_STATUS_DELETED
go run ./cmd/oracache get demo:key       # GET_STATUS_MISS
```

Чтобы почитать с реплики, останови весь стенд командой ниже и запусти его заново с `ORACACHE_STORAGE_READ_MODE=local docker compose -f compose.storage.yaml up -d --build`. Попробуй `put demo:key hello` на трёх адресах, пока один не вернёт `PUT_STATUS_OK`: запись по-прежнему принимает только лидер, а `get` в этом режиме его не определяет. Затем выполни `get demo:key` на другом порту. Ожидается `GET_STATUS_HIT`; сразу после записи реплика может ещё вернуть `GET_STATUS_MISS`, тогда повтори чтение.

### Остановить стенд

```sh
docker compose -f compose.storage.yaml down
```

Данные хранятся в памяти и при остановке всего стенда пропадают. Чтобы начать с чистого листа, останови и подними весь стенд заново. Не перезапускай одну остановленную ноду под тем же ID, пока остальные работают.

### Запустить тесты

Для `make`-команд нужен Make, для тестов с `-race` — включённый cgo и C-компилятор.

```sh
make test
go test -race -count=1 -v ./internal/node -run '^TestStandaloneStorageCluster$'
make test-e2e
```

`make test` запускает обычные тесты без Docker. Сквозной тест трёх нод тоже не требует Docker: он проверяет репликацию, чтение и запись после смены лидера. `make test-e2e` проверяет три стенда: локальный кэш без Raft, PoC с Control Plane и межрегиональную репликацию. Для ручной проверки этого Docker-стенда подходит сценарий `put → get → delete → get` выше.

---

## Локальный кэш без Raft

Обычный `docker compose up` запускает `cmd/gateway`. Этот сервер хранит данные в собственной памяти и не пересылает запросы в `storage-node`. Примеры и ограничения ниже относятся только к этому серверу.

Локальный Go CLI и синхронный in-memory gRPC сервер по
[`proto/cache/gateway.proto`](proto/cache/gateway.proto). Реализованы все пять
RPC `CacheGateway`: `Get`, `Put`, `Delete`, `BatchGet`, `BatchPut`. CLI предоставляет
`get`, `put`, `delete` и защищённый `batch-put`.

> **Намеренное упрощение: времени нет, память бесконечна.** Нет TTL,
> продления TTL, hard expiry, ограничения числа версий, фонового удаления,
> репликации, региональной маршрутизации и warmup. Все версии хранятся до
> явного `Delete`. `expires_at` / `hard_expires_at` и `served_by` не заполняются;
> `RoutingHints` игнорируются. Комментарии исходного proto описывают более
> широкую целевую систему, а не гарантии этого локального сервера. Proto не изменён.
>
> Данные и счётчики живут только в памяти процесса и теряются при перезапуске.
> Это тестовый сервер: **plaintext gRPC, без TLS и аутентификации**. По умолчанию
> слушает только localhost; не публикуйте его в недоверенную сеть.

### Запуск локального кэша

С Docker и Compose v2 достаточно:

```sh
docker compose up -d
ORACACHE_ENDPOINT=localhost:50051 go run ./cmd/oracache get key
# {"status":"GET_STATUS_MISS"}
docker compose down
```

При первом запуске Compose собирает `gateway` из Dockerfile; следующие запуски
используют существующий локальный образ `oracache-gateway:local` без pull.
В образе статический бинарник в `scratch`,
непривилегированный UID/GID 65532. Единственный опубликованный порт —
`127.0.0.1:50051`; внутри контейнера gateway слушает `0.0.0.0:50051`.
`ORACACHE_PORT=50052 docker compose up -d` меняет host-порт, `0` выбирает
свободный автоматически (`docker compose port gateway 50051`). Клиенту всегда
нужно явно передать соответствующий `ORACACHE_ENDPOINT`. После изменения кода
используйте `make up` (`docker compose up -d --build`); остановка — `make down`.
Данные теряются при перезапуске контейнера.

Без Docker:

Нужен Go 1.27.3 (локально, в CI и Docker). Сгенерированный код уже в
репозитории: для сборки `protoc` не нужен.

```sh
make build
./bin/gateway                 # 127.0.0.1:50051
# или: ./bin/gateway --listen 127.0.0.1:50052
# порт 0 выбирается ОС, фактический адрес печатается как "listening host:port"
```

Сервер завершает текущие RPC при SIGINT/SIGTERM. У самого кеша нет фоновых
задач, таймеров или goroutine; gRPC использует собственные транспортные goroutine,
а процесс отдельно ожидает сигнал завершения.

В другом терминале:

```sh
export ORACACHE_ENDPOINT=127.0.0.1:50051  # обязательно, значения по умолчанию нет
./bin/oracache get profile:42
# {"status":"GET_STATUS_MISS"}

./bin/oracache put profile:42 'hello' --expected-rev=0
# {"status":"PUT_STATUS_OK","rev":"1"}
./bin/oracache get profile:42
# {"status":"GET_STATUS_HIT","rev":"1","data":"aGVsbG8=","latestRev":"1"}

printf '%s' 'new profile bytes' > profile.bin
./bin/oracache put profile:42 @profile.bin --expected-rev=1
# stdin читается только явно:
printf '%s' 'bytes from stdin' | ./bin/oracache put other:key @-
./bin/oracache get --rev=1 profile:42
./bin/oracache delete --rev=2 profile:42  # удалить только версию 2
./bin/oracache get profile:42            # снова версия 1
./bin/oracache delete profile:42        # удалить все версии
./bin/oracache get profile:42            # MISS
```

### Синтаксис CLI

```text
oracache get    [--rev=N] [--timeout=5s] KEY
oracache put    [--expected-rev=N] [--timeout=5s] KEY VALUE
oracache delete [--rev=N] [--timeout=5s] KEY
```

CLI использует Kong v1.6.1 (Go 1.22). Флаги допустимы до и после позиционных
аргументов. `oracache --help` и `oracache put --help` показывают справку без
endpoint, RPC и чтения stdin. `--timeout` — положительная
длительность одного RPC. `ORACACHE_ENDPOINT` — gRPC target, обычно `host:port`;
соединение всегда без TLS. Нет скрытого localhost fallback.

`put KEY VALUE` требует оба аргумента: обычный VALUE — буквальные байты строки
(включая пробелы в кавычках); `''` — пустой payload. `@path` читает файл без
преобразований, `@-` — stdin, `@@text` записывает буквальное `@text`. Для значения
с начальным дефисом используйте `--` перед позиционными аргументами. `--file`
удалён; пропущенный VALUE — ошибка, а не неявное ожидание stdin.
Кеш не валидирует `Profile`: можно передать protobuf Profile, JSON или любые
бинарные данные. CLI ограничивает чтение 10241 байтом и отклоняет payload
больше **10 КиБ = 10240 байт**, не отправляя RPC. На сервере этот же предел
возвращает доменный `PUT_STATUS_TOO_LARGE`.

stdout содержит один JSON-ответ в формате `protojson`: enum — строкой,
`uint64` — десятичной строкой, `bytes` — **base64**, имена полей — `lowerCamelCase`.
Поля с нулевыми значениями и незаданные сообщения опускаются. Порядок JSON полей
и пробелы не являются частью контракта. stderr — ошибки клиента/транспорта.

Код выхода **0** означает успешный RPC, а не обязательно HIT/OK/DELETED:
MISS, VERSION_NOT_FOUND, CONFLICT, NOT_FOUND тоже возвращаются JSON-ответом и
кодом 0. Проверяйте поле `status`. Ошибки аргументов, файлов, превышение лимита
на стороне CLI, недоступность сервера и ошибки gRPC дают ненулевой код выхода.

### Защищённые мутации и Go SDK

Для `put` и `delete` передайте `--idempotency-key` или `--max-attempts`,
чтобы включить дедупликацию. `batch-put` всегда отправляет один ID
на всю пачку. Во всех трёх случаях CLI печатает `idempotency_key` в stderr до
отправки. Формат stdout — прежний protobuf JSON ответа. У
`batch-put` вход — protobuf JSON `BatchPutRequest` с base64 в поле
`data`. ID можно указать в JSON пачки или через `--idempotency-key`.
Вся пачка должна принадлежать одной Partition.

Дедупликация доступна в обычных RPC `Put`, `Delete` и `BatchPut`
при переданном опциональном поле `idempotency_key`.

```sh
oracache put --max-attempts=3 --expected-rev=0 profile:42 @profile.bin
# При неизвестном исходе возьмите ID из stderr и отправьте те же данные и условие.
oracache put --idempotency-key="$SAVED_ID" --expected-rev=0 profile:42 @profile.bin
oracache delete --idempotency-key="$DELETE_ID" --rev=1 profile:42
oracache batch-put --idempotency-key="$BATCH_ID" @batch.json
```

Go-клиент доступен как `github.com/OraCache/oracache/sdk`. Создайте
его через `sdk.New(gatewayv1.NewCacheGatewayClient(conn), sdk.Options{})`.
По умолчанию SDK делает до трёх попыток, выделяет до 1,5 с на попытку
и до 5 с на весь вызов с учётом `context`. Лимиты настраиваются в `sdk.Options`.
`MaxAttempts: 1` отключает
повторы. SDK возвращает `*sdk.IncompatibleError` с ID при
`Unimplemented`. Ошибка `*sdk.OutcomeUnknownError` содержит `Key`
и `Cause`, если запрос мог примениться.

Для восстановления после завершения процесса вызовите
`sdk.NewIdempotencyKey()` и сохраните ID вместе с исходной мутацией в
своей БД **до** сетевой отправки. Передайте сохранённые ID и параметры
в `client.Put`, `client.Delete` или `client.BatchPut`. Автоматический
ID живёт в памяти вызова, пока приложение его не сохранило.

У Kafka Consumer ID можно получить из стабильной идентичности сообщения
и логической мутации. Создайте тот же ID при повторной доставке:

```go
id := fmt.Sprintf("kafka:%x", sha256.Sum256([]byte(
    fmt.Sprintf("%q/%q/%d/%d/%q", clusterID, topic, partition, offset, "cache-put-v1"),
)))
out, err := client.Put(ctx, originalPut, id)
if err != nil {
    return err // Offset остаётся неподтверждённым.
}
return commitOffset(ctx, message, out) // Приложение учитывает доменный статус.
```

Стабильный Kafka ID защищает в пределах окна той же master Raft Group.
Порядок включения и границы гарантии описаны в
[ADR-006](docs/ADR-006-idempotent-mutations.md).

### Семантика локального кэша

- KEY — непустая строка. Некорректный ключ даёт gRPC `InvalidArgument`.
- `Put` назначает возрастающие номера **отдельно для каждого ключа**, начиная с 1.
  Счётчик не сбрасывается при удалении одной/всех версий: номер не переиспользуется
  в течение жизни процесса. При исчерпании `uint64` — gRPC `ResourceExhausted`.
- Без `expected_rev` запись безусловна. Иначе `Put` сравнивает его с `latestRev`.
  При несовпадении вернётся `PUT_STATUS_CONFLICT` с текущим `latestRev` в поле `rev`.
  Неудачная запись не расходует номер.
- После удаления версии 43 из `[41, 42, 43]` обычный `Get` возвращает `MISS`,
  `Get rev=42` — `HIT`, `Get rev=43` — `VERSION_NOT_FOUND`. Во всех трёх ответах
  `latestRev=43`. Если точечно удалить и 41, и 42, останется метка удаления (tombstone):
  обычный `Get` вернёт `MISS`, явный запрос версии — `VERSION_NOT_FOUND`, оба с `latestRev=43`.
- В кластере метка занимает память до прежнего срока TTL. Удаление, промахи и отложенные
  `Touch` удалённых версий его не продлевают. LRU может вытеснить метку раньше.
  Без TTL и LRU локальный сервер хранит её до нового `Put` или полного `Delete`.
  После удаления ключа целиком любой `Get` вернёт `MISS` и `latestRev=0`.
- Для заполнения после `MISS` передавайте `expected_rev` из `Get.latestRev`, включая ноль.
  Это правило действует и в кластере. Удаление конкретной версии
  не меняет `latestRev`, поэтому CAS не отличает чтение до такого удаления от чтения после.
- `Delete rev=0` удаляет ключ вместе с меткой, иначе только указанную версию. Повторное удаление
  возвращает `DELETE_STATUS_NOT_FOUND`, не ошибку gRPC.
- Payload проверяется до `expected_rev`; слишком большой всегда даёт TOO_LARGE.
  Пустой payload допустим. Входные/выходные байты копируются.
- Batch — не больше **1000** элементов, включая пустой batch (допустим).
  Превышение лимита и некорректный ключ дают gRPC `InvalidArgument` для всего
  запроса; ключи проверяются до любых изменений. Ответы идут в порядке запроса.
  `BatchPut` применяет элементы последовательно, включая повторяющиеся ключи;
  доменные ошибки одного элемента не отменяют успешные записи других.
  При исчерпании счётчика возможна частичная запись и `ResourceExhausted` всего RPC.
- Все обращения к состоянию защищены одним mutex, включая batch целиком.
  Условные записи атомарны относительно других RPC. Нет I/O в критической секции.

Go клиент и интерфейс сервера находятся в `gen/gateway/v1` (пакет `gatewayv1`),
модуль — `github.com/OraCache/oracache/gen` (полный import path:
`github.com/OraCache/oracache/gen/gateway/v1`). Лимит входящего gRPC сообщения сервера —
16 МиБ: обычная пачка из 1000 payload по 10 КиБ помещается целиком. Для больших
`BatchGet` Go клиент должен увеличить стандартный receive limit (4 МиБ), например
через `grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(16 << 20))`. Этот
транспортный лимит независим от доменных лимитов payload и размера batch.

## Go workspace и модули

В корне закоммичен `go.work` (Go 1.27.3), объединяющий четыре модуля:

| Каталог | Module path | Назначение |
| --- | --- | --- |
| `.` | `github.com/OraCache/oracache` | Control Plane, gateway, хранилище и Raft |
| `gen` | `github.com/OraCache/oracache/gen` | сгенерированные protobuf/gRPC API |
| `cmd/oracache` | `github.com/OraCache/oracache/cmd/oracache` | CLI и Kong |
| `integration/e2e` | `github.com/OraCache/oracache/integration/e2e` | Docker/Compose и testcontainers |

У каждого модуля свои `go.mod`/`go.sum`. Testcontainers не входит в граф
зависимостей gateway, CLI или protobuf; Kong нужен только CLI. Локальные
`replace` связывают модули и без workspace. Из корня можно запускать
`go run ./cmd/oracache --help` и `go run ./cmd/gateway`.
`go test ./...` из корня **не обходит вложенные модули**: используйте `make test`.
Make запускает тесты и vet каждого модуля с `GOWORK=off`, проверяя также его
самостоятельную разрешимость. `make build` использует workspace.
Для обновления зависимостей запускайте `GOWORK=off go mod tidy` отдельно
из каждого из четырёх каталогов. `go.work.sum` — локальный, игнорируемый файл;
не используйте `go work sync` вместо независимого tidy.

## Проверки и генерация

```sh
make build                # в том числе cp-api, storage-node, api-gateway и oracache
make test                 # корневой модуль, protobuf и CLI, -race, без Docker
make test-gateway         # только корневой модуль
make test-protobuf        # компиляция API; сейчас нет test cases
make test-cli             # CLI, включая настоящий localhost gRPC
make vet                  # три обычных модуля, без Docker
make test-e2e             # отдельный модуль, нужен Docker daemon
make test-chaos           # короткий набор сценариев отказа, нужен Docker daemon
make generate             # или make gen; генерация в gen/gateway/v1
make docker-build         # только сборка Docker образа
make up                   # пересобрать и запустить Compose
make down                 # остановить Compose
git diff --exit-code -- gen
```

`make test` и `make test-e2e` автоматически устанавливают закреплённый
`gotestsum v1.13.0` (проверен с Go 1.27.3) через `go install ...@v1.13.0`
в `.tools/bin/`, без sudo и без зависимости в production `go.mod`.
Первый запуск требует доступа к Go modules; последующие используют локальный
бинарник и Go-кеши. В консоли видны имена тестов, PASS/FAIL и итог.
Ненулевой код `go test` сохраняется через gotestsum и Make.
JUnit-файлы: `.reports/gateway.xml`, `.reports/protobuf.xml`,
`.reports/cli.xml`, `.reports/e2e.xml`, `.reports/e2e-cp.xml`; каталог игнорируется git.
Перед запуском target удаляет свой старый отчёт, а `make test` — все три
обычных отчёта ещё до установки инструмента. Если запуск оборвался до
создания XML, отчёта нет: это не означает «0 тестов успешно».
Не запускайте пересекающиеся test targets одновременно в одном checkout.

Полная матрица отказов, отчеты и CI описаны в [хаос-тестах](docs/chaos-testing.md).

GitHub Actions загружает доступные XML как артефакты `junit-unit` и
`junit-e2e`, даже при падении тестов. В **Summary** каждого job
`test-summary/action` показывает все результаты (passed, failed, skipped)
с раскрываемыми деталями из JUnit. Полные логи остаются в шагах job;
отчёт не заменяет exit status тестов, сборки, vet или генерации.
Отдельного HTML/Pages сайта и Python-зависимости нет; workflow требует
только `contents:read`. Если тесты не успели создать XML, смотрите ошибку
исходного шага: отсутствие результатов не означает успешный запуск.

Unit/integration тесты проверяют версии, условные записи, удаление, лимиты,
порядок batch, отсутствие retention/expiry, копирование байтов, конкурентную
запись и CLI с настоящим gRPC транспортом. CLI — ручной инструмент разработчика;
e2e не запускает CLI. Go e2e под тегом `e2e` использует сгенерированный
protobuf/gRPC клиент и `testcontainers-go/modules/compose v0.33.0` (ComposeStack).
Локально он собирает образ из того же `compose.yaml` с уникальным тегом (не
переиспользует старый образ приложения), создаёт отдельный проект, выбирает
свободный host-порт и ждёт listening log + реальный gRPC RPC с таймаутом.
Проверяются полные protobuf ответы: MISS → PUT → HIT с бинарными байтами,
CONFLICT, явный ноль и отсутствие expected_rev, смешанные batch, DELETE → MISS.
Бизнес-матрица версий и счётчика проверяется unit-тестами. Cleanup
зарегистрирован до запуска и ограничен таймаутом. Отсутствие
Docker — ошибка явного e2e запуска, не skip. Обычные тесты Docker не требуют.

Генерация поддерживает Linux x86_64, требует `curl`, `unzip`, `sha256sum`, Go и
доступ к GitHub/Go modules. Makefile использует закреплённые версии:
`protoc 27.2` (архив проверяется SHA-256), `protoc-gen-go v1.34.2`,
`protoc-gen-go-grpc v1.4.0`. Инструменты ставятся только в `.tools/`, системный Go
не изменяется. `make generate` генерирует настоящий protobuf-код и gRPC client/server
интерфейсы из исходного proto. `warmup.proto` намеренно не реализован и не включён
в генерацию этого сервиса. `.tools/` и `bin/` исключены из git. GitHub Actions
проверяет генерацию, race/vet и отдельным job запускает Go e2e с Docker.

### Кеши сборки

Go использует стандартные `GOMODCACHE` и `GOCACHE`; в обоих CI jobs их
сохраняет `actions/setup-go` по четырём `go.sum` и pin инструмента в Makefile.
Docker-кеш независим: зависимости gateway/protobuf находятся в обычном слое,
компиляция использует локальный BuildKit cache mount. В CI Buildx экспортирует
слои через `type=gha,mode=max` (не содержимое mount) и загружает текущий образ
`oracache-gateway:ci` в daemon. E2e использует его через `ORACACHE_GATEWAY_IMAGE`
без повторной сборки; отсутствующий явно заданный образ — ошибка. Локально
переменная не нужна: тест собирает уникальный образ. `-count=1` всегда
выполняет e2e заново, независимо от кеша сборки.

## Исходная документация

- [Модуль shardraft: устройство и динамический состав Raft-группы](docs/shardraft.md)
- [Задание и целевая архитектура](docs/initial-task.md)
- [Глоссарий](docs/GLOSSARY.md)

## OraCache Console

```bash
make console-up
```

[Открыть консоль](http://127.0.0.1:4080/overview). Для локальной работы с
изменением данных и состава Raft включите `ORACACHE_CONSOLE_WRITE=true`.
Для создания и удаления управляемых контейнеров также нужно
`ORACACHE_CONSOLE_DOCKER_WRITE=true`.

Консоль использует двухрегиональный Compose-стенд, действующие Gateway и
Control Plane, Prometheus, Grafana и региональные экземпляры grpcui.
См. [руководство и скриншоты](docs/console/README.md) и
[архитектуру и HTTP API](docs/console/architecture.md).

## Демо OraCache: PostgreSQL с кэшем и без кэша

Для проверки после `git clone` нужен Docker (Compose 2.24.4+) и Python 3
на macOS или Linux. Go, Node.js и PostgreSQL отдельно устанавливать не нужно.
Запустите Docker Desktop или, на Mac с Colima, выполните `colima start`.

Из корня репозитория запустите:

```bash
python3 scripts/profile-stand-manager.py
# Если Docker работает через отдельный контекст Colima:
# python3 scripts/profile-stand-manager.py --context colima
```

Откройте **[локальный стенд](http://127.0.0.1:4090/benchmark)**,
нажмите **Start stand / Запустить стенд** на странице первого запуска и дождитесь консоли.
В ней можно переключить EN/RU, настроить топологию и базу прямо из схемы,
сравнить задержку и нагрузку на БД в трёх этапах, выполнить смешанный
тест чтения/записи, стресс-тест кэша или проверить репликацию.
Это один стенд: никакие другие порты или отдельные Compose-проекты
для защиты не требуются. Первый запуск скачивает и собирает образы.

При повторном запуске менеджер использует прежнюю конфигурацию,
если она согласуется с работающим стендом. Для остановки контейнеров
используйте кнопку остановки стенда в интерфейсе, затем `Ctrl+C`
в терминале менеджера. Том БД и журнал измерений сохраняются.

**EN:** Start Docker, run `python3 scripts/profile-stand-manager.py`
(add `--context colima` when required), then open the
[local demo](http://127.0.0.1:4090/benchmark) and click **Start stand / Запустить стенд**.
The browser provides database/cache comparison, workload and topology controls,
native cache load and replication checks. Stop the stand in the UI before
stopping the manager with `Ctrl+C`. No separate Go/Node/PostgreSQL install.

[Сценарий защиты / Defense walkthrough](docs/console/demo-defense.md) ·
[Методика, параметры и API / Benchmark reference](docs/profile-benchmark.md).
