# Cache Benchmark: демо приложения профилей

## Рекомендуемый запуск / Recommended launch

Требования / Requirements: macOS или Linux, Python 3, запущенный Docker
Engine (Docker Desktop или Colima), Compose 2.24.4+. Из корня репозитория:

```bash
python3 scripts/profile-stand-manager.py
# Colima: если контекст не выбран по умолчанию / if context is not default:
# colima start
# python3 scripts/profile-stand-manager.py --context colima
```

Перейдите по ссылке **[4090/benchmark](http://127.0.0.1:4090/benchmark)**,
при первом запуске нажмите **Start stand / Запустить стенд**. Дождитесь готовности и
запустите сравнение или другой вид измерения из интерфейса.
На уже работающем стенде просто откройте ссылку. Не запускайте одновременно
второй менеджер или прежние стенды на 4088/4089 для этой демонстрации.
Первый запуск требует сети для загрузки образов и зависимостей.

EN: After cloning the repository, start Docker and run one of these commands.
Open the local URL, press **Start stand / Запустить стенд** on first launch, wait for the UI,
and start a test. Keep the manager terminal running throughout the demo.
Select EN/RU in the console. Stop the stand from its own UI, then press Ctrl+C
in the manager terminal. Stopping does not delete database volumes or results.

## Необязательный статический запуск (Docker с Compose 2.24.4+)

Для разработки и обратной совместимости можно отдельно поднять прежний
статический стенд. Для просмотра/настройки управляемой топологии на защите
используйте 4090 выше.

Из корня репозитория, одна команда (первая сборка скачивает образы и зависимости):

```bash
docker compose -p oracache-profiles -f compose.cp.yaml -f compose.profiles.yaml up -d --build --wait
```

[http://127.0.0.1:4088/benchmark](http://127.0.0.1:4088/benchmark) → **Compare modes / Сравнить режимы**.
Выбор русского: **Settings → Language → Русский** либо переключатель EN/RU
сверху. Язык сохраняется в браузере, API и имена компонентов не меняются.
Открывается вкладка существующей OraCache Console. Если порт занят, задайте
`ORACACHE_BENCHMARK_PORT=4093` и откройте соответствующий локальный URL.
На хосте не требуются Go, Node, PostgreSQL или `make`. Сеть, БД и шлюз закрыты
от хоста; порт консоли опубликован только на loopback. У демо свои образ кластера,
Compose-проект и том PostgreSQL; мониторинг/Grafana и Docker socket не нужны.
Явный `-p oracache-profiles` отделяет демо от обычного CP-стенда и используется для остановки той же конфигурации.
На Mac с запущенной Colima при другом активном контексте используйте
`docker --context colima compose` вместо `docker compose`. Не запускайте
измерения параллельно с других клиентов того же демо.

```mermaid
flowchart LR
  Browser --> Console[OraCache Console]
  Console --> Load[HTTP load generator]
  Console --> Profiles[Profile service]
  Load -->|measured HTTP| ClientProxy[Client RTT]
  ClientProxy --> Profiles
  Load -.->|control and counters, no client RTT| Profiles
  Profiles -->|direct or MISS| DBProxy[DB RTT]
  DBProxy --> DB[(PostgreSQL)]
  Profiles -->|Get / conditional Put / Delete| CacheProxy[Cache RTT]
  CacheProxy --> GW[API Gateway]
  GW --> Store[3 Storage Nodes / Raft]
  CP[Control Plane] -->|topology| GW
```

## Управляемый стенд 4090: конфигурация и безопасность

После запуска менеджера по инструкции выше откройте 4090/benchmark.
Пока контейнеры не готовы, на этом адресе остаётся панель запуска. После
проверки готовности открывается консоль. В сетевой схеме откройте настройки
OraCache или PostgreSQL, выберите параметры и подтвердите действие. «Применить конфигурацию» перезапускает стенд без теста,
«Запустить стенд и тест» дополнительно запускает выбранный HTTP-тест ровно один
раз после успешной проверки; обычный ручной старт остаётся. Перезапуск и
остановка недоступны при активном замере.

| Параметр | Допустимо |
|---|---|
| Регионы | 1–4 (первый — master) |
| Шарды на регион | 1, 2, 4 |
| Реплики на шард (RF) | 1 или 3; суммарно не больше 12 Storage Nodes |
| Gateway на регион | 1 или 2 |
| Синтетические профили | 10 000, 100 000, 1 000 000 |
| PostgreSQL shared_buffers | 16, 32, 64, 128 или 256 МиБ |

Это **холодное** развёртывание конфигурации, не динамическое перераспределение
данных существующего кластера. Менеджер остаётся на loopback во время замены
контейнеров. Compose проект имеет фиксированное имя `oracache-demo-managed`;
внутренний порт 4092 не предназначен для браузера. Старая демонстрация
4088, CLI-топология 4089, остальные Docker-проекты и их тома не изменяются.
Том PostgreSQL специфичен для размера датасета, поэтому переход на новый
размер действительно инициализирует новую БД, а повторный выбор размера
сохраняет его существующий том. Профиль ID=1 не используется в генераторе.
Ни остановка, ни смена топологии не удаляют тома; журнал всех managed
запусков общий. Менеджер оценивает необходимый диск и RAM до остановки текущего
стенда. Для миллиона профилей (130 млн связанных строк + индексы и копия
профилей) требуется не менее 50 ГиБ доступного места и достаточная RAM;
при нехватке безопасно отказывает. Настройка означает разрешённый вариант,
а не гарантию вместимости любой машины.

Готовность подтверждается не одним запуском контейнеров: проверяются
составы Raft-групп и маршруты всех Gateway, фактическое число
профилей, PostgreSQL `shared_buffers` и размер базы. Результат HTTP-прогона
хранит наблюдённую конфигурацию БД вместе с ID, квитанцией локального развёртывания (запрошенные параметры, ревизия исходников и отметка локальных модификаций), планом запросов и топологией
на границах замера. Размер базы включает индексы, связанные данные и
индексированную Pulse-копию. Отношение shared_buffers к размеру БД показывает
контекст теста, **не** гарантированный hit rate, физический диск или
суммарный кэш ОС. Для проверки влияния буферов используйте одинаковые
fixture/seed/view/trace/RTT и настройки генератора, сравнивайте
shared_blks_hit/read и p95. Если число успешных операций различается или
есть ошибки/пропуски, это не строгий сопоставимый latency-тест.

Контроллер запускается локальным пользователем, не в контейнере с Docker socket;
HTTP допускает фиксированные типизированные операции только на loopback,
проверяет Host, Origin, action header и блокирует параллельный запуск теста
на время изменения стенда. Прямые мутации на 4092 требуют отдельного
случайного локального credentials, который передаёт только контроллер.
Обычная консоль без менеджера продолжает работать вручную. После закрытия
терминала контроллера уже запущенные контейнеры остаются доступны; для
дальнейшего управления запустите ту же команду с тем же Docker context.
На следующем старте контроллер сверяет фактическое состояние и не удаляет
контейнеры автоматически. Никаких внешних серверов этот локальный
Compose provider не создаёт.

## Сценарий защиты

1. В Inspect a profile выбрать режим Direct; SQL SELECT = 1.
2. В Cache первый GET того же ID показывает `miss`/1; повторный GET — `hit`/0.
3. Выбрать Basic profile (контроль: простой индексированный SELECT) или
   Profile overview (профиль и связанные данные, агрегируемые в PostgreSQL).
   Compare modes: дождаться трёх последовательных результатов (обычно десятки секунд).
   Compare показывает реальные задержки и количество SELECT, не прогноз.
4. Один и тот же HTTP сервис профилей обслуживает все прогоны. Колонки Direct,
   Cold и Warm показывают p50/p95/p99, фактическое число ответов/с, ошибки,
   попадания/промахи и число запросов PostgreSQL. Warm может быть быстрее или
   медленнее прямого запроса, особенно на одной машине и с Raft ReadIndex.
   Нагрузка на PostgreSQL и end-to-end latency оцениваются **раздельно**.

На экране «Телеметрия прогона» один масштаб на все три режима. Полосы обновляются
по фактическим накопленным показаниям этапа. Отдельная «Динамика замеров»
показывает фактические завершения HTTP-запросов по неперекрывающимся секундным
интервалам от начала каждого измеряемого этапа. Ступенчатые линии не
интерполируют отсутствующую задержку; последний неполный интервал использует
свою фактическую длительность. RPS включает завершившиеся ошибки; p95
только успешные ответы. SELECT в динамике — из успешных HTTP-заголовков,
не из PostgreSQL. PG QPS остаётся только фазовым измерением. Можно выбрать
временной интервал и сравнить реальные значения. Переключатели
показывают задержку HTTP (p95; засечки p50/p99 после этапа), RPS, SELECT на 100
успешных запросов, PostgreSQL SELECT/с, cache hit rate и ошибки. Частота SELECT
из `pg_stat_statements` появляется только после окончания этапа. Сводка сопоставляет
текущий этап с прямым: частичная выборка помечена как предварительная; отсутствие
данных не считается нулём. В разделе «Результаты измерений» доступны таблица и
JSON со всеми точными результатами, ID/временем прогона, интервалами и настройками. Над графиком показана схема сети с изменяемыми RTT и шестью спидометрами: начатые запросы генератора, операции PostgreSQL и OraCache, раздельно по чтению и записи. Цель не подменяет измеренное значение.
Ручной просмотр профиля раскрывается отдельно.

## Pulse Flow: сравнительное HTTP-чтение и запись

В актуальном интерфейсе **Cache Benchmark** используется протокол Pulse Flow
(в API — явное поле `pulse`). Это не нативный стресс-тест Gateway и не
сценарий проверки межрегиональной доставки: запросы HTTP идут через тот же
сервис профилей, который обращается к PostgreSQL напрямую либо использует
OraCache по cache-aside.

1. Установите отдельно **Read RPS** (0–10 000 GET/с) и **Write RPS**
   (0–2 000 PUT/с). Ноль отключает соответствующий поток; оба одновременно
   нулевыми в фиксированном режиме быть не могут. Выберите длительность
   **каждого** этапа (5, 15, 30 или 60 с; произвольное целое от 1 до 60).
   По умолчанию 15 с. Например, GET 10 000/с + PUT 500/с за 30 с
   дают 315 000 запланированных операций на каждый этап, а не гарантированных
   успешных ответов. Одинаковое расписание применяется для Direct / Cold / Warm.
   Подготовка данных, прогрев, ожидание завершения уже отправленных запросов
   и итоговая проверка могут увеличить время полного прогона.
2. В фиксированном режиме генератор независимо планирует GET и PUT по
   монотонному времени. По умолчанию параллельность **Auto**: до 256
   одновременно выполняющихся HTTP-операций на оба потока. Дополнительный
   ручной режим с заданной длительностью допускает явный лимит 1–256
   (прежний API без длительности сохраняет 1–32). При замедлении сервиса цель не
   меняется: просроченные предложения и предложения без свободного слота
   отмечаются отдельно и не выполняются позднее накопленной очередью.
3. Для новой сравнительной нагрузки с заданным временем используется
   фиксированное расписание. Старый HTTP API без `pulse.duration_sec`
   сохраняет ограничение 100–5000 запланированных запросов на этап и
   прежнюю поддержку `rate_mode: unlimited` только для чтения с явным
   лимитом 1–32. При выбранном режиме «без повторов» число запланированных
   операций не может превосходить число доступных профилей (без ID 1).
   В новом режиме «Максимум» включите чтение, запись или оба потока. Нагрузчик
   отправляет следующий HTTP-запрос сразу после освобождения слота, до конца
   заданного интервала; заданного RPS или числа запросов нет. При автоматической
   параллельности каждый поток начинает с небольшого числа активных слотов
   и проверяет, растёт ли измеренная пропускная способность. Политика
   `adaptive-capacity-v2` начинает с 16 GET и 8 PUT в двухпоточном сценарии,
   оценивает два измеренных окна по 0,5 с на неизменном лимите; ухудшение после
   конкретного увеличения параллельности может вернуть предыдущий лимит.
   Смена задержки на прежнем лимите сама по себе не доказывает перегрузку;
   существенные ошибки и длительное отсутствие завершений уменьшают допуск.
   Верхняя граница одновременно выполняемых запросов — защита ресурса, а не
   целевой RPS. Разгон и регулирование входят в измеренный интервал, число
   допущенных слотов и результаты контрольных окон записываются. Это измерение
   достигнутой пропускной способности адаптивной системы на этом стенде,
   не доказательство абсолютного предела OraCache.
   Детерминированный ограниченный цикл ID повторяется, поэтому объём операций фаз может различаться.
   Итог показывает фактические скорости, абсолютные задержки и SQL на 100
   успешных операций, а не процент ускорения при якобы одинаковом объёме.
   В этом режиме процентили оценены сверху по ограниченной гистограмме;
   распределение по записанным порогам остаётся точным. Режим без повторов
   несовместим с неопределённым числом запросов.
4. На схеме шесть независимых спидометров. Пока этап выполняется, они
   показывают последний записанный интервал; после него — средние значения
   за полный этап. Маршруты и заданные RTT отображают конфигурацию сети,
   а не захваченные пакеты.

| Источник | Чтение | Запись |
| --- | --- | --- |
| Генератор | Начатые GET (HTTP RPS) | Начатые PUT (HTTP RPS) |
| PostgreSQL | SELECT профилей (SQL QPS) | UPDATE профилей (SQL QPS) |
| OraCache | GET (RPC/с) | PUT заполнения кэша + DELETE инвалидации (RPC/с) |

Целевой RPS генератора не равен измеренной скорости отправки. Отправленная
операция может завершиться успешно либо ошибкой уже в следующем интервале.
Показатели отправки и завершения ведутся раздельно. На границах полностью
законченного этапа без отмены:
`planned = sent + late + capacity`, `sent = success + errors`
(отдельно для GET и PUT, сумма planned двух потоков равна числу запросов
этапа). При отмене часть будущих предложений может ещё не наступить по
расписанию. Прогресс включает обработанные предложения, даже если они
пропущены, поэтому 100% прогресс не означает 100% успешных ответов.
При ошибке передачи либо отсутствии счётчиков нельзя считать ненаблюдаемую
операцию нулём.

Динамические графики отдельно показывают p50/p95/p99 задержки полного
успешного GET и PUT, а также нагрузку выбранного источника (PostgreSQL,
генератор или OraCache). В графике нагрузки сплошная линия — чтение,
пунктир — запись. По умолчанию видны все записанные этапы, включая
текущий; фильтр Direct / Cold / Warm оставляет выбранную фазу. Секундные
интервалы отсчитываются от начала конкретной фазы. Неполный интервал
использует собственную длительность; отсутствующий перцентиль не является
нулевой задержкой. В live-телеметрии SQL и RPC считаются по подтверждённым
операциям, отнесённым к интервалу получения HTTP-ответа; это не
высокоточная трассировка момента выполнения SQL/RPC. На границе этапа
SELECT/UPDATE сверяются с фактическими дельтами `pg_stat_statements`,
а SELECT также со счётчиком приложения. При расхождениях или отсутствии
подтверждений итоговый прогон невалиден. Кэшовые PUT и DELETE могут
появляться даже при отсутствии пользовательских HTTP PUT (например,
заполнение кэша на промахе). Пользовательский PUT в cache-режиме
инвалидирует ключ и изменяет PostgreSQL; это не самостоятельная запись
данных только в OraCache. SQL QPS не означает загрузку CPU, физического
диска или все SQL-команды базы.

### Сопоставимость данных и изоляция

Pulse работает на отдельной синтетической копии профилей
`pulse_profiles` (ID от 2 до выбранного числа профилей: 10 000, 100 000 или 1 000 000). Исходные профили и профиль №1 для ручной
демонстрации не изменяются. Перед каждым Direct / Cold / Warm этапом
копия восстанавливается из одного исходного набора, создаётся новое
пространство имён кэша и повторяется одна детерминированная последовательность
ID, методов и расписания на основе настроек и seed. Cold начинает без
прогрева своего namespace, Warm использует другое пустое пространство имён,
которое **до измерения** заполняется всеми уникальными ключами запланированной
нагрузки из восстановленной БД. Это не перенос результатов Cold. Общая схема, view, размер профиля, WAN и условия подключения неизменны.
Все обращения для подготовки и итоговой проверки исключены из замера.

Пользовательская запись изменяет значение города на воспроизводимое
`Pulse <ID>`. В cache-режиме сервис сначала инвалидирует ключ текущего
view, затем выполняет SQL UPDATE под той же блокировкой ключа, что и
чтение, в единственном экземпляре сервиса профилей. Если инвалидация
не удалась, UPDATE не выполняется. Каждый успешный ответ GET проверяется
по исходному или допустимому обновлённому содержимому; после фазы
изменённые профили дополнительно читаются из PostgreSQL и, для кэшовых
фаз, из OraCache, чтобы проверить актуальность значения. Это демонстрация
cache-aside, а не утверждение о транзакционной согласованности нескольких
реплик сервиса профилей или внешних записей в БД.

Оптимизация cache-aside применяется в **демонстрационном сервисе профилей**:
конкурирующие промахи по одному ключу объединяют заполнение. Заполняющий
обращается к PostgreSQL, а ожидающие проверяют кэш после завершения заполнения.
Это сокращает дублирование SELECT и конфликтующих условных PUT; каждой
операции соответствуют действительные счётчики. Блокировки ожидают с учётом
дедлайна, а запись по-прежнему выполняется под эксклюзивной блокировкой ключа,
с инвалидацией перед UPDATE и последующей проверкой значения из БД и кэша.
Изменений в ядре OraCache этим не вносится. Сравнение прежних и новых прогонов
учитывает эту версию сервиса и адаптивный режим, а не приписывает весь эффект
самому кэшу.

Серверный учёт измеренных запросов привязан к активному namespace. Перед
снятием итоговых PostgreSQL-счётчиков генератор закрывает приём и дожидается
завершения принятых операций. Счётчик попыток SELECT приложения, завершённые
SQL из `pg_stat_statements` и счётчики в реально полученных HTTP-ответах —
разные величины при отмене или потерянном ответе. Ошибочные запросы и таймауты
учитываются отдельно; успешный SQL не превращается в успешный HTTP-ответ.
Если журнал сервиса, SQL и подтверждение записей не позволяют удостоверить
итог, прогон помечается ошибочным. Полученные интервальные графики относятся
к реально полученным ответам, итоговые серверные счётчики не дорисовывают
пропущенные интервалы. Дедлайн сервиса короче таймаута клиента, чтобы было
время доставить ответ об ошибке; оба остаются ограниченными.

При пропущенных, ошибочных или неполных запросах абсолютные измерения
сохраняются и показывают фактическую пропускную способность. Но разные
количества исполненных операций и разные составы выборок не доказывают
ускорение одного и того же workload. Не делайте относительного вывода
о выигрыше latency/SQL по таким фазам; фильтр повторяемых A/B-измерений
требует полную успешную выборку, подтверждённые счётчики и сопоставимые
настройки. При смешанной нагрузке используйте раздельные GET/PUT
перцентили, а не один общий p95 в качестве задержки только чтения.

### Пример API Pulse (без UI)

Для локальной короткой проверки обоих потоков (это настройки, а не
измеренные результаты):

```bash
BASE=http://127.0.0.1:4090
curl -sS -X POST "$BASE/api/v1/benchmark/runs" -H "Origin: $BASE" \
  -H 'Content-Type: application/json' \
  -d '{"scenario":"read","rps":200,"rate_mode":"fixed","pulse":{"duration_sec":15,"write_rps":20,"auto_concurrency":true},"seed":42,"view":"basic"}'
curl -sS "$BASE/api/v1/benchmark/runs/current"
```

При `pulse.duration_sec` нагрузчик вычисляет `settings.requests` как
`duration_sec × (rps + write_rps)` (поле `requests` старого клиента не задаёт
предел для такого теста); `workload_plan` содержит итоговое число операций,
их методы и хеш расписания. Измеряется реальное время передачи нагрузки, а
не анимация циферблата. Нижние задержки не сокращают фазу: новые запросы
планируются до конца интервала, после него уже начатые запросы дожидаются
ответа/таймаута (до 5 с с момента отправки). При отмене новые операции не
начинаются. Не следует сравнивать неполные выборки как одинаковую нагрузку.
Общий таймаут прогона, включая подготовку и проверку, — 18 мин; большой
набор ключей или медленный стенд может не успеть завершить все этапы.

Старые клиенты без `pulse` продолжают выполнять прежнее сравнение
только чтения. Они сохраняют прежнюю интерпретацию нулевого RPS,
параллельности, результатов и архивов. Записи Pulse добавляют
`settings.pulse`, `results[].pulse` и `series[].windows[].pulse`,
включая данные обеих операций. Старые записи не дополняются выдуманными
счётчиками: недоступные поля остаются недоступными. Архив продолжает
хранить последние восемь завершённых (в том числе ошибочных и отменённых)
прогонов, а JSON позволяет выгрузить точные данные.

## Методика

Ниже — исходная методика legacy HTTP-сравнения без поля `pulse`.

- 10 000 искусственных профилей. Basic: примерно 2 КиБ полезных данных; Overview: связанные
  данные профиля, 100 связей и агрегат из 30 событий активности на профиль.
  Один SQL-запрос читает отношения по индексам `(profile_id, friend_id)` и
  `(profile_id, seq)`, соединяет имена через PK профиля и собирает JSON.
  Внутри выбранного view одинаковый параметризованный SQL, JSON и
  переиспользуемые подключения. Оба view имеют разные ключи кэша. Кэш хранит
  те же байты; Gateway и Storage Node ничего не знают о БД.
- По умолчанию 1 000 запросов в каждой фазе, 8 одновременных запросов,
  целевые 200 запросов/с, seed 42. Ограничения: 100–5000 запросов, 1–32 параллельных запроса.
  В режиме фиксированного RPS нагрузчик ограничивает общую частоту отправки 20–10 000 RPS. Это целевой верхний предел, а не гарантия фактической пропускной способности. При 8 одновременных запросах и задержке 10 мс достижимый темп порядка 800 RPS даже при цели 10 000; конкретный результат зависит от реальной системы.
  В режиме «Максимальная пропускная способность» каждый освободившийся слот
  сразу обслуживает следующий запрос без искусственных пауз (closed-loop).
  Настройки одинаковы для всех трёх этапов; в JSON сохраняется `rate_mode`.
  Явное `rate_mode: unlimited` требует `rps: 0` или отсутствия поля `rps`;
  запрос старого API без режима и с `rps: 0` как прежде означает 200 RPS.
  80% выбора ID из 100 горячих ключей, 20% из остальных.
- Для прежнего API **без `pulse`** перед измерением прогревается PostgreSQL чтением всех уникальных ID; эти
  запросы не входят в измерения. Direct, Cold и Warm повторяют один trace ID
  с теми же настройками подачи запросов и пулом соединений. Cold начинает в
  новом пространстве имён кэша, Warm воспроизводит trace после Cold. Каждое
  сравнение начинает новое пространство имён; старые ключи истекают по TTL.
  Cold SELECT не обязан совпадать с числом уникальных ключей: параллельные
  MISS одного ключа могут выполнить отдельные SQL до условной вставки
  (проигравший вставку перечитывает значение). Warm — повтор того же trace,
  а не обещание 100% HIT: TTL, вытеснение и размер кэша могут оставить
  реальные промахи, которые не скрываются в результатах.
- p50/p95/p99 — перцентили полного HTTP-запроса, включая чтение тела ответа,
  только для успешных ответов. RPS = число запросов / время фазы. При нехватке
  ресурсов целевая скорость может не достигаться, это видно на фактическом RPS.
  Это ограниченная подача (bounded concurrency), а не независимый open-loop
  arrival-rate с бесконечной очередью. Обе нагрузки сравнивают один trace.
  В режиме максимальной пропускной способности сравнивайте фактический RPS
  при одинаковом лимите параллельных запросов; спидометр масштабируется
  по измеренной скорости, а не использует выдуманную цель.
  Никаких искусственных задержек в приложении. Хэш каждого ответа сверяется
  с прямым чтением. Несовпадение или ошибки переводят прогон в error.
- SQL: фактические вызовы SELECT приложения считаются в профиле, отдельно
  сверяются с `pg_stat_statements.calls` двух запросов профиля (basic/overview) в PostgreSQL
  и суммой заголовков X-DB-Queries. Значения — дельты по каждой фазе, не весь
  срок жизни БД. Расхождение счётчиков делает прогон невалидным. QPS здесь
  **SQL SELECT профилей/с**, не все служебные запросы и не проценты CPU БД.
- Последовательные прогоны не конкурируют друг с другом. Это демонстрация
  сравнений, не полный нагрузочный отчёт для ТЗ 10k чтений/с + 500 записей/с.
  Повторите один и тот же прогон несколько раз; внешняя нагрузка на Mac влияет на latency.

## Настраиваемая сеть / WAN-профиль

Вкладка тестирования содержит четыре блока: генератор HTTP-запросов, сервис
профилей, OraCache и PostgreSQL. У каждой связи есть поле **добавленной RTT**
(в миллисекундах, целые 0–200), не значение измеренного ICMP ping.

| Пресет (условные примеры, не измерения реальной сети) | Клиент ↔ профили | Профили ↔ кэш | Профили ↔ БД |
|---|---:|---:|---:|
| Локальный (по умолчанию) | 0 | 0 | 0 |
| Региональный | 20 | 4 | 40 |
| Удалённая БД | 4 | 4 | 60 |
| Межрегиональный | 40 | 80 | 120 |
| Вручную | 0–200 | 0–200 | 0–200 |

Три фиксированных TCP-прокси Toxiproxy 2.13.0 добавляют половину RTT в
upstream и остаток в downstream: `37 ms = 18 + 19 ms`. Ноль удаляет оба
toxics, но TCP-прокси остаются в сетевом пути. Это не `sleep` в приложении,
не изменение хостовой сети и не подмена измеренных задержек. Из-за нескольких
RPC/SQL-обменов полная HTTP latency может быть больше заданной RTT.

Контроллер проверяет фактические toxics через внутренний API, фиксирует одни
и те же настройки на весь Direct/Cold/Warm-прогон; UI блокирует изменение.
На завершении, ошибке, отмене или новом запуске генератора он убирает свои
toxics и проверяет, что их нет. Ошибка настройки или очистки помечает прогон
ошибочным. Контрольный API Toxiproxy и целевые сервисы не опубликованы на хост.
Сценарий применяется только к трём клиентским связям этого демо, не к
внутреннему Raft, CP, репликации или существующим chaos-тестам. Ручной просмотр
профиля проходит через консоль вне измеряемого прогона и вне client RTT.

Стрелки и точки на экране иллюстрируют направления, где уже наблюдались
результаты запросов текущей фазы; это не трассировка пакетов. Счётчики и шкала
RPS берутся из действительного HTTP-генератора: выборочные накопительные
значения текущей фазы, p95 только успешных измеренных ответов; прогрев не
выдаётся за latency. Анимацию можно приостановить или отключить системной
настройкой reduced motion; сам прогон продолжает работу. Финальные метрики
подтверждаются сравнением ответов и SQL счётчиков.

### Проверка сетевого профиля на Mac / Colima

4 последовательных эксперимента на Basic, 100 запросов × 3 фазы каждый,
8 клиентов, цель 80 RPS. Все **1200/1200** ответов успешны, совпадение данных
и счётчиков SQL подтверждено. В таблице — *измеренные* p50 HTTP, не заданный RTT:

| Добавлено RTT (клиент / кэш / БД, мс) | Direct, мс | Cold, мс | Warm, мс | SELECT Direct / Cold / Warm |
|---|---:|---:|---:|---:|
| 0 / 0 / 0 | 0,76 | 3,61 | 2,23 | 100 / 80 / 0 |
| 37 / 0 / 0 | 39,31 | 40,97 | 40,50 | 100 / 80 / 0 |
| 0 / 47 / 0 | 0,99 | 99,24 | 50,32 | 100 / 81 / 0 |
| 0 / 0 / 61 | 63,38 | 65,44 | 2,70 | 100 / 81 / 0 |

Подтверждена конфигурация активных toxics: 18+19, 23+24, 30+31 мс, остальные
связи без добавленной задержки; после **каждого** прогона три списка toxics
пусты. Показано, почему при медленной БД прогретый кэш выигрывает по задержке,
но при медленном доступе к самому кэшу наоборот может проиграть. Это
отдельный синтетический сетевой эксперимент, не доказательство одинаковой
latency в любых реальных регионах.

Отдельный прогон через русскую UI с пресетом удалённой БД 4/4/60 мс,
Overview, по 240 запросов на фазу: **720/720** успешных, SELECT
240 → 142 → 0, p50 69,19 → 79,72 → 12,31 мс, p95
117,86 → 85,18 → 26,99 мс. Это значения одного локального прогона,
а не обещание конкретного ускорения. Playwright подтвердил выбор пресета,
ручной RTT, сброс, блокировку изменения на прогоне, реальное движение схемы,
паузу движения, RU/EN, обе темы и сохранение выбранного языка. Отдельно
проверены все 17 маршрутов локализации и предыдущий Basic/Overview E2E.
Общее число frontend unit-тестов: 22.

Для E2E добавлены opt-in тесты `e2e/localization.spec.ts` и
`e2e/benchmark-network.spec.ts` (запускайте по той же переменной окружения,
что основной `e2e/benchmark.spec.ts`).

## HTTP API (без UI)

```bash
BASE=http://127.0.0.1:4088
curl -i "$BASE/api/v1/benchmark/profiles/1?mode=direct"
curl -i "$BASE/api/v1/benchmark/profiles/1?mode=cache"
curl -i "$BASE/api/v1/benchmark/profiles/1?mode=cache"
curl -sS -X POST "$BASE/api/v1/benchmark/runs" -H "Origin: $BASE" \
  -H 'Content-Type: application/json' \
  -d '{"requests":1000,"concurrency":8,"rps":200,"seed":42,"view":"overview"}'
curl -sS "$BASE/api/v1/benchmark/runs/current"
```

Для WAN-прогона добавьте к JSON POST поле, например:

```json
{"network":{"client_rtt_ms":4,"cache_rtt_ms":4,"db_rtt_ms":60}}
```

Без него RTT нулевые. POST возвращает 202; опрашивайте GET до `done` или `error`. Второй запуск
и ручные обращения во время прогона получают 409. Текущий результат остаётся в состоянии нагрузчика до следующего запуска;
последние восемь завершённых экспериментов сохраняются в локальном журнале. Консоль только проксирует управляющий
API, нагрузчик отправляет запросы профилей через client TCP proxy, не через консоль.

Можно отдельно изменить город профиля №1, проверив инвалидацию:

```bash
curl -sS -X POST "$BASE/api/v1/benchmark/profiles/1" -H "Origin: $BASE" \
  -H 'Content-Type: application/json' -d '{"city":"Kazan"}'
curl -i "$BASE/api/v1/benchmark/profiles/1?mode=cache"
```

Сервис блокирует конкурирующие чтения изменяемого профиля в единственном
экземпляре приложения, инвалидирует ключи обоих view **до** SQL UPDATE; при ошибке
инвалидации изменение не выполняется. При MISS чтение заполняет кэш
`Put(expected_rev=0)`, а при `CONFLICT` перечитывает текущую версию. Изменяемый
профиль №1 исключён из нагрузки; в legacy-сценарии остальные неизменяемы,
а сценарий Pulse изменяет только изолированную копию (см. выше). Это локальная
демонстрация, не production CDC и не гарантия атомарности между отдельными
сервисами/БД. Прямые изменения БД за пределами приложения не поддержаны.

## Проверка на локальном Mac, 23 декабря 2026

Colima: 4 vCPU, 8 ГиБ RAM; PostgreSQL 16.15, существующий однорегиональный
кластер CP + Gateway + 3 Raft-ноды. Другие контейнеры не останавливали.
Три одинаково настроенных измерения (1 000 запросов на фазу, seed 42, 8
одновременных запросов, целевые 200 RPS). **Все 9 000 измеренных ответов
успешны**, байты совпали, SQL-счётчики приложения и PostgreSQL совпали.

| View / прогон | Метрика | Direct | Cold | Warm |
|---|---|---:|---:|---:|
| Все три | PostgreSQL SELECT | 1000 | 299 | 0 |
| Все три | Hit rate | — | 70,1% | 100% |
| Basic | p95, мс | 1,47 | 3,53 | 3,90 |
| Basic | p99, мс | 2,12 | 5,81 | 8,63 |
| Overview 1 | p95, мс | 9,90 | 4,59 | 2,71 |
| Overview 1 | p99, мс | 51,44 | 7,34 | 3,85 |
| Overview 2 | p95, мс | 4,10 | 4,84 | 4,72 |
| Overview 2 | p99, мс | 59,15 | 9,42 | 43,99 |

Первый overview показал −72,6% p95 при прогретом кэше, второй не повторил
этот выигрыш p95; p99 уменьшился в обоих. На basic индексированное локальное
чтение из PostgreSQL оказалось быстрее строгого чтения через Raft.
Разгрузка БД повторилась точно: −70,1% SELECT на cold и −100% на warm.
Это измерения конкретной машины, а не гарантии.

Ручной E2E проверил Direct → MISS → HIT и изменение города с
инвалидацией обоих view. Playwright/Chrome также прошёл: 2 400/2 400 ответов
(отдельно 400 запросов на фазу для каждого view), по 400 → 182 → 0 SELECT
на обоих view, warm hit rate 100%, без ошибок браузера. Overview p95 в
этом прогоне 2,52 → 3,67 → 2,42 мс. Basic p95 direct 2,60 мс, warm 3,76 мс.
Проверены светлая и тёмная темы и ширины 1280/1680px. Lint, TypeScript,
10 frontend unit-тестов, сборка, Go regression и race-тесты прошли.

Для браузерной проверки на уже запущенном стенде:

```bash
cd console
npm ci
npx playwright install chromium
CONSOLE_TEST_PROFILE_BENCHMARK=1 CONSOLE_TEST_URL=http://127.0.0.1:4088 \
  npx playwright test e2e/benchmark.spec.ts
```

## Остановка

```bash
docker compose -p oracache-profiles -f compose.cp.yaml -f compose.profiles.yaml down
```

Для полного сброса синтетической БД используйте ту же команду с `down -v`
(удаляется только том данного демо). Другие Compose-проекты не затрагиваются.

### Остановка и журнал прогонов

Кнопка «Остановить прогон» отменяет только активный experiment ID, ожидает
завершения in-flight запросов и сброса всех Toxiproxy RTT. Пока cleanup не
закончен, новый тест недоступен. Неудачный cleanup остаётся состоянием error,
а не успешной отменой. Частичные временные интервалы и завершённые фазы можно
экспортировать; они не представляются полностью измеренным прогоном.

Данные журнала доступны между вкладками и перезагрузками браузера. По умолчанию
демо сохраняет последние восемь терминальных прогонов в отдельном локальном
Docker-томе `benchmark-journal`; история доступна после перезапуска
нагрузчика, но активный прогон не возобновляется и состояние `/runs/current`
снова idle. JSON и HTML-отчёт можно скачать для более длительного хранения.
Две записи
можно сопоставить по фактическим результатам и зафиксированному RTT/топологии.
Если план запросов (тип, число, seed, concurrency, rate mode/RPS) отличается
или один прогон неполный, относительное сравнение не вычисляется. Смена WAN,
топологии, фоновой нагрузки и пространств ключей может влиять на результаты:
Δ описывает измерения, но само по себе не доказывает причинность.

Локальные API:
- `GET /api/v1/benchmark/runs/history` — метаданные и фазовые итоги,
  не более 8 записей, новые сначала.
- `GET /api/v1/benchmark/runs/history/status` — доступность локального
  сохранения, число сохранённых записей и ошибка последней записи (если есть).
- `GET /api/v1/benchmark/runs/{id}` — полный терминальный snapshot с
  интервалами, RTT, topology и trace; ID — 32 hex-символа.
- `POST /api/v1/benchmark/runs/{id}/cancel` — запрос отмены
  конкретного активного ID (202); 409, если он больше не активен.
  `GET /runs/current` показывает фактическое состояние, в том числе
  `cancel_requested` во время остановки и `cancelled` после cleanup.

### Reading the live instrument
The browser controls a server-side Go generator; its control calls are outside measured latency. HTTP comparison (reads, writes or both) exercises the profile service directly against PostgreSQL, then with cold and warm cache. Native stress and regional delivery use the gateways without the profile HTTP path. In comparison, the generator dials count **started** HTTP operations/s, PostgreSQL dials show SELECT/UPDATE per second, and cache dials show GET and fill/invalidate RPCs/s. Live values are the last measured interval; completed-phase values are its averages. These are not interchangeable with the configured targets or the number of successful responses. The comparison matrix shows per-operation p95 and measured database totals; select a stage to filter plots or switch between read and write. Warm-vs-direct percentage changes require complete comparable phases. Raw observations are still available if the comparison is inconclusive.

The cache dialog distinguishes the CP snapshot frozen at run start from the live topology. Its separate dashed deployment preview describes **not-yet-deployed** counts and Raft majority, not readiness or elected leaders. Presets and "Use live counts" set only the proposed configuration; the latter is offered only for uniform supported topologies. The generated start command remains the explicit bounded local fixture workflow. No browser-side Docker control or live resharding is attempted.

### Replication probe protocol: route-observation-v2
- Open and wait for the real gRPC gateway channels before the measured sequential writes; report elapsed preparation separately. This does not warm any cache key or exclude internal gateway-to-storage overhead. See [gRPC performance practices](https://grpc.io/docs/guides/performance/) and [ClientConn connection state](https://pkg.go.dev/google.golang.org/grpc#ClientConn.WaitForStateChange).
- For a **fixed** partition catalog, use the actual shared OraCache hash (`xxhash64(key) % partition_count`) to select a unique synthetic key per write, rotating partition IDs 0 through N−1. This ensures balanced planned coverage, not an assumed uniform hash sample. A short run may leave shards untested. In a virtual-bucket catalog the fixed target is not asserted; the probe reports observed serving evidence without claiming fixed shard coverage.
- Record the returned `ServedBy.Instance` for the ACK and each slave HIT, the exact revision as a string, and the number of local GET probes. For fixed partitioning, verify the serving instance belongs to the planned shard in the captured topology, not a hardcoded leader. Region locality, no failover, the returned revision and exact payload still must match. A route/revision/payload mismatch is not counted as delivery.
- Report ACK independently from observed post-ACK local delivery. Successful delivery timestamps include the 20 ms polling cadence, processing and the successful local GET response; the per-slave deadline is 5 seconds. These are upper-bound observations, not the exact instant of replication apply. Deliberate stop is recorded as cancelled rather than a timeout.
- p50/p95/p99 use nearest rank over raw successful observations, not aggregated percentiles. With fewer than 20 samples p95 is the observed maximum; p99 is the maximum below 100 samples. Small runs illustrate the path, not a stable tail latency distribution. Only same-protocol, same-strategy replication experiments with the same fixed partition count get relative journal deltas; the original JSON remains available for absolute comparisons.

### Reproducible profile access patterns
The payload view (basic indexed lookup or overview query), key access pattern, dispatch mode, concurrency, request count, seed and RTT are independent. Default `access_pattern=hot` preserves the previous 80/20 trace exactly: with 80% probability choose among IDs 2–101, otherwise among IDs 102–10,000. Profile 1 remains reserved for manual inspection. The new `uniform` pattern draws from all 9,999 eligible IDs with replacement; `distinct` samples without replacement (up to 5,000 IDs, each once per phase). All three phases replay the same selected ordered IDs; database preparation reads the exact distinct set and is outside measured latency. This illustrates both locality-sensitive and low-reuse workloads, not a standardized YCSB score. [YCSB core workload C](https://github.com/brianfrankcooper/YCSB/blob/master/workloads/workloadc) motivates varying key locality for user-profile reads; [k6 execution models](https://grafana.com/docs/k6/latest/using-k6/scenarios/concepts/open-vs-closed/) motivate distinguishing bounded closed throughput from fixed-rate dispatch.

Every read run saves a `workload_plan`: generator version, access pattern, number of requests, distinct profiles, repeated selections, selections from IDs 2–101 and a SHA-256 digest of the ordered 32-bit big-endian profile IDs. This is the **actual generated plan**, not a predicted cache hit rate. The same seed/count/pattern yields the same digest, independent of the random per-run cache namespace. Each new namespace intentionally starts cold and can alter physical shard placement across runs; within a legacy run without `pulse`, both cache phases use the same namespace. In Pulse (the current UI default), each phase has an independent namespace and the warm namespace is filled with all unique planned keys before timing. The journal only shows relative differences for matching access pattern, request plan and digest/protocol (legacy records without an identical proof are absolute-only). Actual response checks, hit/miss outcomes, application SQL counts and PostgreSQL `pg_stat_statements.calls` remain the measurement; see [PostgreSQL pg_stat_statements](https://www.postgresql.org/docs/16/pgstatstatements.html).

### PostgreSQL statement work (not CPU or physical IO)
In addition to the application/PG SELECT counts, the **same boundary sample** of `pg_stat_statements` now reads the cumulative `total_exec_time`, `shared_blks_hit`, `shared_blks_read`, `rows`, `temp_blks_read` and `temp_blks_written` for exactly the two demo profile SELECT shapes (on either the original or Pulse table) in the configured database. UPDATE calls are counted separately; their time and buffer activity are not included in this work metric. The measured result stores their after−before difference per phase. It does not poll while HTTP requests are being measured or reset server statistics. SQL execution time is **summed statement execution**, not CPU utilization, DB wall time or HTTP latency (concurrent statement durations may overlap). Shared buffer accesses are hits+reads, not unique blocks or physical disk IO; OS caching may satisfy reads. The exact raw counters are available alongside the normalized per-100-successful-HTTP-response charts.

A warm phase with zero SELECTs reports measured zero if all work counters are unchanged; missing data is not zero. A reset or entry eviction during the interval (checked with `pg_stat_statements_info`), decreasing or inconsistent counter, or missing fields suppresses the work delta with an explicit reason. Older profile services with only SELECT counts remain compatible. Relative work graphs require complete, correct and counter-consistent phases. The original latency, throughput, SQL, hit and error measurements remain unchanged. See [PostgreSQL 16 pg_stat_statements](https://www.postgresql.org/docs/16/pgstatstatements.html).

### Local journal retention
Both profile demo Compose projects mount a dedicated `benchmark-journal` volume
only in the non-root Go load generator. `BENCHMARK_JOURNAL_PATH` configures
a bounded, versioned JSON file. The last eight immutable terminal runs are
written atomically after measurement and network cleanup; active runs are not
claimed to have completed if the process dies. Normal `docker compose down`
retains the volume; removing volumes explicitly discards the journal. Changing
the dedicated topology retains prior run snapshots for comparison, rather
than changing their recorded topology. Without the path the generator still
supports an in-memory journal. A corrupt/incompatible existing file is kept
unchanged and startup reports the problem; on a write failure the in-memory
measurement remains usable and the journal status warns to export it. The
file contains only bounded synthetic experiment telemetry, not profile payloads,
credentials or individual cache keys. No Docker socket or remote storage is used.

### Latency distribution

Every completed HTTP phase now stores `latency_distribution` (version
`http-latency-v1`): exact cumulative counts at fixed inclusive millisecond
boundaries 0.125, 0.25, 0.5, 1, …, 8192, plus overflow, observed sample count,
minimum and maximum. The distribution is computed after timing from the same
validated successful response durations as p50/p95/p99. It does not include
errors or payload mismatches, add instrumentation during requests, invent
individual timings or convert old percentiles into synthetic samples.

The threshold selector in the telemetry and archive displays the exact
count at or below the selected boundary and its percentage of successful
responses. The log₂ chart displays measured counts at bucket edges; the
horizontal portions are lower bounds between them, not interpolated
quantiles. The default 16 ms is only an inspection point, not an SLA.
An interrupted phase without a recorded distribution and legacy records
are absent, not a zero-latency result. The exact counts remain in raw JSON
and the downloadable offline report. Percentiles use nearest rank as before;
see [Prometheus histogram semantics](https://prometheus.io/docs/practices/histograms/)
and [NIST empirical CDF](https://itl.nist.gov/div898/software/dataplot/refman1/auxillar/ecdfplot.htm).

### Repeatability and prepared runs
The journal's Reuse settings action copies only the recorded experiment settings
into an editable draft; it never starts a run or redeploys a topology. Removed
replication targets are explicitly listed, new targets start at zero added RTT.
The live topology is checked against the recorded snapshot before launch. The
latest archived result for each scenario remains visible after a load generator
restart, separately marked as historical evidence; the controls stay editable.

The repeatability panel groups independent complete runs only when their actual
ordered request fingerprints (or replication protocol and shard strategy), phase
counts, successful responses/SQL counter checks, configured WAN links, and
recorded topology/routing revisions, membership, leader and readiness match.
Run IDs must differ. Legacy records without proof are not pooled. It shows
each measured run p95, the observed minimum/maximum and the median of those p95
values, not a pooled latency percentile, confidence interval or causal proof.
Prefer at least three repeats; random key namespace, host/background load and
database warm state remain uncontrolled. A/B comparisons of different WAN or
topology may still report descriptive differences with the same proven workload;
they do not count as repetitions of identical recorded conditions.
See [NIST on medians](https://www.itl.nist.gov/div898/handbook/eda/section3/eda351.htm).

### Explicit profile freshness proof

A separate, opt-in manual section verifies cache-aside invalidation for synthetic
profile **#1**, excluded from every measured load trace. It first reads the
current city. After an operator enters a *different* city and explicitly submits
the change, `POST /api/v1/benchmark/profile-freshness` accepts
`{"expected_city":"old city","city":"new city"}`. The profile service holds its
single-process manual lock for the entire bounded three-second proof. The Console
serializes starts and manual requests and rejects it during an active benchmark.
There is no background job, automatic retry or silent restoration.

For each basic and overview view, the proof records a real direct response,
cache read/fill, and repeated HIT before the update. Both manual cache keys are
invalidated before a conditional SQL update of ID 1 (expected city must still
match). Afterwards it observes direct → MISS/one SELECT → HIT/zero SELECT in
each view; the SHA-256 and length match the corresponding full direct payload.
The report includes individual observed sources, application SELECT counts,
payload digests, key deletion statuses, timestamps and acknowledged mutation state.
A partial failure or lost database acknowledgement is explicit and never
presented as success. Read the actual current city again before retrying when
the update status is unknown. The UI can prepare the previous city, but restoring
it is another explicit conditional edit. The proof uses the profile service's
primary Gateway path, not a local-only slave read; it is not a guarantee of
instantaneous inter-regional freshness. The demo assumes one profile-service/Console
instance and no uncontrolled writes to the synthetic fixture.

The ordinary `POST /profiles/1` demo update remains compatible and additionally
accepts optional `expected_city`. This is not a production cache/membership
mutation or a change to OraCache core. The report is exportable independently
from benchmark latency/SQL counters.

### Exact A/B and repeatability exports

The journal offers offline A/B and matching-cohort HTML reports plus JSON
record-set bundles (schema `oracache-record-set-v1`). Export freezes the chosen
distinct IDs (maximum eight), then requests every full immutable original record.
The list endpoint deliberately omits large interval/write detail; it is not
used as a source record. A missing, evicted, invalid or changed record stops the
export with its ID, rather than recalculating statistics over a surviving
subset. Only a rate-limited idempotent GET is retried up to twice, respecting the bounded Retry-After; no experiment is restarted. Individual terminal JSON and HTML export use the same original full
record; an active JSON download captures the current run at the moment of
request and checks its ID. Raw JSON text is retained without browser
reserialization, including large integer tokens. Numeric topology revisions
that exceed JavaScript safe integer range cannot be used to establish a strict
matching cohort (their original exact values remain in the file).

A/B displays each actual metric, matching plan/condition status, and a
descriptive A relative to B difference only for complete same-plan evidence and
a positive B denominator. The repeatability report shows median and observed
range of separate run p95 values (not a pooled percentile or confidence interval).
Both reports contain precise configuration contexts and the original full JSON
of every member; offline print hides raw details, not the measurement summary.
No network resources, scripts or external renderer are required.

### Topology observations at run boundaries

Each new experiment observes the actual CP configuration and the configured
Gateway route maps before preparing load and after network cleanup. Fixed
routing readiness requires each Gateway's current CP revision, correct local
read map and master write map (leader identity, region and address), and each
partition's confirmed non-joint applied membership matching its assigned
replicas and observed Raft term. Gateway endpoints, map counts, membership
configuration index, actual roles, peer IDs and addresses are recorded; no
replica role is inferred solely from its position in the list. The regional
fixture's readiness command verifies the requested counts against these
observations before announcing readiness.

The journal, results, topology dialog and offline report distinguish the live
topology from immutable before/after observations. Equal observations allow a
completed comparison but do **not** prove continuous stability between them.
Changed or unavailable final observations produce an invalid experiment
terminal state while preserving measurements. Failed or cancelled experiments
retain the available initial observation; historical records lacking boundary
evidence are labeled accordingly and are never silently enriched. Exact raw JSON
contains both observations, their timestamps and the topology status.

### Guided defense experiments

The quick experiment choices only prepare an editable draft; the operator
must explicitly start it. The current local overview and DB-only WAN presets
share a 15-second fixed offer window per phase, 100 GET/s, zero PUT/s,
automatic (up to 256 simultaneous HTTP requests) concurrency, seed 42, hot
80/20 access, zero replication RTT, and one identical profile overview trace
of 1,500 scheduled requests per phase. Older saved request-budget records
retain their recorded settings.
Only the added profile-service ↔ PostgreSQL RTT changes from 0 to 60 ms.
The indexed local preset changes the workload to the basic profile and is a
separate test, not a same-workload A/B. The existing remote DB preset
(4/4/60 ms) remains available and unchanged. All settings are editable.

The recorded A/B view displays the actual changed RTT settings and observed
topology identity, grouped absolute p95, RPS or SQL SELECT bars on shared
zero-based scales, and the complete numeric table. Missing readings remain
missing, not zero. Replication comparisons display master ACK and each actual
regional delivery p95. This follows the grouped categorical comparisons
described in the [Grafana bar chart documentation](https://grafana.com/docs/grafana/latest/visualizations/panels-visualizations/visualizations/bar-chart/).
The single-link pair is a narrow teaching experiment rather than a factorial
or statistically controlled design: as the [NIST engineering statistics
handbook](https://itl.nist.gov/div898/handbook/pri/section2/pri212.htm) explains,
varying one factor cannot reveal interactions. Repeat each condition and vary
order for stronger evidence. Background scheduling, cache placement and
host load remain uncontrolled; neither a measured speedup nor a slowdown is
hidden or guaranteed.

### WAN and PostgreSQL boundary validity

For a configured Toxiproxy experiment, the generator verifies the exact
active latency toxic definitions on every configured HTTP and replication
proxy after applying settings. Read experiments recheck after database
preparation and after the direct and cold phases; both read and replication
experiments check again before removing configured delays. Finally, a cleanup
check verifies the zero-added-delay configuration. All management requests
occur outside the timed read intervals. The record includes UTC check times,
the stage, matching/failing result, number of fully verified proxies and any
failure. These observations verify configurations at boundaries, not measured
RTT or continuous stability. Historical records without check evidence remain
unchanged and do not join a stricter new repeatability cohort. Cancelling
still attempts cleanup; a failed check invalidates the run without deleting
its measured observations.

A known pg_stat_statements reset, statement eviction, decreasing or
inconsistent work counter invalidates the comparison even when app and
PostgreSQL SELECT deltas happen to agree. Missing optional work counters stay
unknown; legacy application/PostgreSQL count validation remains mandatory.
The live hero allows only provisional relative differences with valid
observed samples and a complete direct baseline. A failed, cancelled or
unverified terminal run keeps absolute data and exact exports, but never
shows a colored relative performance conclusion.

The journal's compact A/B cards retain the original complete configuration
behind an explicitly labeled disclosure, including both topology observations
and WAN checks. The grouped chart and report/JSON downloads precede the
exact A/B table; the table and full original records remain available. Record
list entries identify configured RTT, and precise topology shard links
preserve both region and partition filters. Historical repeatability cohorts
with no recorded boundary checks are labeled as configuration matches, not
verified end-to-end stability.


### Итоговая проверка демо (24 декабря 2026)

Три завершённых прогона Overview (240 запросов в каждой фазе, 8 одновременных,
лимит 80 RPS, seed 42, горячие ключи 80/20, RTT 4/4/60 мс) имели один trace
SHA-256 `f0656cda0cbc69eacb7669bf03a1dccab542dbd52c32427c1c666740e12ef009`,
одинаковую проверенную топологию и конфигурацию сети на границах. Это 2160
успешных измеряемых HTTP-ответов; ниже медиана **отдельных p95** и наблюдаемый
диапазон, не объединённый перцентиль и не доверительный интервал:

| Фаза | Медиана p95, мс | Минимум–максимум p95, мс |
| --- | ---: | ---: |
| Напрямую | 73,12 | 71,72–77,20 |
| Холодный кэш | 86,22 | 84,81–88,55 |
| Прогретый кэш | 15,82 | 14,81–16,81 |

В последнем из этих прогонов SQL SELECT профиля: 240 → 142 → 0,
суммарное время исполнения SQL: 391,74 → 181,18 → 0 мс, обращения к
shared buffers (`shared_blks_hit`): 59 066 → 34 947 → 0. Все 240 warm-ответов
были HIT. Это конкретное наблюдение, не гарантия всех следующих прогонов.
Отдельная локальная проверка одинакового Overview trace (300×3, 8/100,
seed 42, WAN 0/0/0 против 0/0/60) дала соответственно p95
7,34 → 23,09 → 6,42 и 110,86 → 73,19 → 5,01 мс, по 900 успешных ответов.
Изменена только настроенная добавленная RTT к БД, остальные неконтролируемые
условия хоста могли отличаться. Холодный кэш может проигрывать прямому SQL.

В отдельном региональном стенде 3×2×RF1, 2 Gateway на регион, фактическое
чтение Overview 120×3 также прошло 360/360 ответов. При нулевых добавленных
RTT последняя p95 составила 9,88 → 101,73 → 6,81 мс, SELECT 120 → 87 → 0.
При независимых RTT доставки B=40, C=160 мс последняя проверка 8 записей
(по 4 в каждый шард) получила 8/8 ACK и 8/8 точных локальных доставок в
каждый slave, без ошибок и timeout. p95 ACK = 10,99 мс, p95 наблюдаемой
доставки после ACK: B=126,82, C=197,79 мс. Это отдельный gRPC-сценарий,
не HTTP-задержка; короткая выборка иллюстративна. Два повторных замера
с теми же условиями дали наблюдаемые диапазоны p95 B=126,82–133,56,
C=197,79–200,88 мс. Сетевые настройки проверены на границах и очищены;
проверки не являются непрерывной трассировкой или измерением фактической RTT.

Все 16 записей двух ограниченных журналов сверены побайтно до и после
перезапуска только генераторов. UI открывает прежние точные результаты,
а не заменяет их новой статистикой. Для собственной защиты используйте
свежий повторный прогон и экспортируйте точные HTML/JSON из журнала;
числа выше воспроизводят конкретные эксперименты, а не требования ТЗ.


### Последовательная проверка репликации

Можно запросить от 1 до 1000 записей. Это отдельная проверка доставки:
следующая запись начинается после завершения предыдущих локальных проверок.
Производительность записи под конкурентной нагрузкой измеряется режимом
стресс-теста, не этим сценарием. Общий дедлайн 18 минут и кнопка остановки
сохраняют неполный результат; 1000 записей — предел размера последовательной
проверки, а не предел пропускной способности кэша. Подробный след разбит на
страницы по 100 записей; полный JSON сохраняет все наблюдения.

## Нативный стресс-тест GET / PUT

В списке «Что тестируем» выберите «Стресс-тест GET / PUT». Это отдельный сценарий, не четвёртая фаза
сравнения профилей. Go-генератор подключается **непосредственно по gRPC к
Gateway**, одновременно и независимо подаёт GET и PUT с выбранной целевой
частотой. В нём нет PostgreSQL, HTTP-сервиса профилей или добавленной RTT.
Нажмите пресет **10 000 / 500**, проверьте целевые GET/с, PUT/с и длительность, затем нажмите кнопку запуска. Число одновременных запросов не требуется подбирать вручную: по умолчанию действует автоматический режим с защитным пределом. Регионы чтения и ручной выбор параллельности остаются в «Дополнительно». Для короткой локальной проверки
есть пресет 200 GET/с + 20 PUT/с на 3 с. Значение 0 отключает соответствующий
поток: чтение, запись и смешанная нагрузка работают даже в одном регионе.
При нескольких регионах GET использует выбранные Gateway с `LocalOnly`,
PUT только Gateway master; внутри выбранных регионов/Gateway запросы
распределяются по кругу. RPS задан суммарно на поток, не на каждый регион. Кнопка «Максимум» у GET/PUT
убирает искусственную частоту выбранного потока: следующий RPC начинается
при свободном слоте до истечения заданного времени. Никакой дополнительной
очереди нет. В этом режиме нет заранее известного числа предложений;
процентили задержки оценены сверху по ограниченной гистограмме.
Число успешных и ошибочных RPC измеряется точно. Записи v1/v2 сохраняют
прежнюю схему и точные отсчёты; новые записи имеют `native-grpc-bounded-v3`.

| Параметр | Допустимо |
| --- | ---: |
| Целевая частота GET | 0–20 000 RPS |
| Целевая частота PUT | 0–10 000 RPS |
| Время подачи | 1–30 с |
| Запланированные предложения в fixed | не более 900 000 суммарно |
| GET / PUT одновременно | 1–256 / 1–64; отключённый поток 0 |
| Байт в значении | 64–4096 |

Пресет 10 000/500 на 10 с означает 105 000 предложений, а не обещание
105 000 выполненных RPC. Потоки имеют независимые лимиты одновременных
запросов и расписание предложения; при Auto активные потоки автоматически
используют лимиты до 256 GET и до 64 PUT, а число рабочих горутин растёт
по фактической потребности. Ручной режим позволяет задать меньшие лимиты; при занятых слотах или пропущенных
тактах запросы не накапливаются в неограниченной очереди. Подача проверяет
монотонное время раз в 1 мс с ограниченным 5-мс допуском на задержку таймера;
предложения, опоздавшие больше допуска, не отправляются. Пропуски из-за
задержки генератора (`late_dropped`) отдельно от отсутствующих свободных
слотов (`capacity_dropped`), чтобы не принять ограничения таймера за
пропускную способность Gateway. Нагрузчик
раздельно записывает запланированные, наступившие по расписанию, начатые,
успешные, ошибочные, отменённые, пропущенные до отправки и не наступившие
по расписанию предложения. Для завершённого прогона выполняются равенства:
`planned = scheduled + not_scheduled`, `scheduled = started + dropped`,
`started = success + errors + cancelled`. В активном прогоне добавляется
`in_flight`. После окончания подачи активные RPC завершаются с ограниченным
дедлайном. Фактический successful/completed RPS делится на полное измеренное
время включая завершение активных RPC; per-op p50/p95/p99 только успешных
RPC. Таймауты, промахи, ошибки маршрутизации/содержимого и отмены видны отдельно.
Динамика строится из записанных секундных интервалов, начиная и заканчивая
RPC в их реальных интервалах, без синтетической интерполяции.

Для каждого прогона создаётся новый синтетический namespace: 128 неизменяемых
ключей чтения, предварительно подтверждённых в каждом выбранном регионе
до начала измерения, и отдельный пул из 128 изменяемых ключей записи.
Ключи фиксированного шардинга распределены по всем шардам. GET проверяет
значение, ревизию и наблюдаемый маршрут; PUT проверяет успешный ACK и локальный
маршрут master. Подготовка измеряется отдельно и не входит в RPS/latency.
Пулы намеренно раздельны: смешанная нагрузка на одни и те же Gateway/Raft,
но не тест read-after-write одного ключа; для наблюдаемой доставки slave
существует прежний отдельный эксперимент. Публичный Put не задаёт TTL
в запросе, поэтому синтетические записи используют обычную конфигурацию
истечения/вытеснения демо. Для размещения боевой нагрузки не предназначено.

Настройки, наблюдения фактической топологии и нулевой заданной WAN на
границах, агрегаты и интервалы сохраняются в прежнем ограниченном журнале
и точных JSON/HTML-отчётах. Кэш против PostgreSQL с конкурентными записями
замеряется отдельно в HTTP-сценарии Pulse Flow (обновление PostgreSQL и
инвалидация ключей), не подменяется нативным Put. Старые измерения
прямого gRPC из PR #134 и native-macos — другой стенд, размер рабочего набора
и измеряемый путь, их нельзя напрямую сравнить с нашими числами.


### Проверка нативной нагрузки на Mac / Colima (24 декабря 2026)

Реальные короткие тесты выполнялись через отдельную временную пару Console /
load-generator в сетях существующих синтетических кластеров (не меняли их
журнал). Протокол `native-grpc-open-loop-v2`, значение 128 байт, RF3, один
регион и один шард, 128/16 слотов, цель 10 000 GET/s + 500 PUT/s, **ровно
1 с подачи** и 1001,660 мс включая завершение RPC:

| Метрика | GET | PUT |
| --- | ---: | ---: |
| План | 10 000 | 500 |
| Начато / успешно | 9 238 / 9 238 | 499 / 499 |
| Фактический успешный RPS | 9 222,69 | 498,17 |
| Ошибок / отменено | 0 / 0 | 0 / 0 |
| Пропущено: занятые слоты | 734 | 0 |
| Пропущено: задержка генератора | 28 | 1 |
| p95 успешного RPC, мс | 16,710 | 16,484 |

Не утверждается, что это стабильные 10k/500 или результат минутного ТЗ.
Односекундный замер только подтверждает фактическую одновременную работу и
конкретный достигнутый RPS. Отдельно в одном регионе 200/200 GET при отключённой
записи и 20/20 PUT при отключённом чтении за 1 с; без ошибок и пропусков.
В трёх регионах (2 шарда, RF1, 2 GW на регион) выбор всех трёх регионов чтения
при цели 200 GET/s +20 PUT/s за 3 с дал 600/600 GET и 60/60 PUT, без ошибок и
пропусков (p95 4,089 /4,189 мс). Запись шла в master и существующий отдельный
сценарий доставки позже подтвердил 4/4 записей в каждом slave.
Отмена записала частичный прогон с ненаступившими предложениями, без потери
метрик. Старое HTTP-сравнение с целью 10 000, 8 слотов и 100 запросами/фаза:
300/300 HTTP, фактические RPS 2789,3 → 785,1 → 2055,5, SQL 100 → 81 → 0.

Сценарии подтверждены через настоящий Chrome, точные JSON и offline HTML
выгружены. Оба исходных журнала по восемь записей на стенд сохранены побайтно
при обновлении только Console и генератора. CP, Gateway, Storage Nodes и
PostgreSQL не перезапускались. Сеть после проб очищена. Это синтетические
короткие наблюдения, не утверждение о производительности на другом хосте.
