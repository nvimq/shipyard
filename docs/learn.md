# shipyard изнутри: разбор кода простыми словами

Этот документ — для меня (Нурдаулет). Цель: уметь за 10 минут восстановить в голове весь проект, показать его на демо и спокойно отвечать на вопросы на собеседовании («почему Postgres, а не RabbitMQ?», «что будет, если воркер упадёт посреди деплоя?»).

Честная рамка: это личный проект, начат в ноябре 2026. Продакшен-пользователей нет. Цель — показать, как я спроектировал бы «деплой-систему следующего поколения» на Go: скучно, надёжно, понятно.

---

## 1. Что это и зачем

**shipyard** — сервис, через который команды деплоят свои сервисы. Вместо того чтобы в каждом GitLab-пайплайне писать `helm upgrade …` или `ansible-playbook …` и хранить там kubeconfig и пароли WinRM, пайплайн делает одно:

```bash
shipyard deploy --service storefront --env stage --version 1.4.2 --wait
```

А shipyard:

1. проверяет, кто это (токен или GitLab OIDC JWT);
2. ставит блокировку: в одно окружение один сервис деплоится только одним деплоем одновременно;
3. ставит деплой в очередь (таблица в Postgres);
4. воркер забирает деплой, делает `helm upgrade --install --wait` (или Ansible для VM/Windows);
5. проверяет **health gates** — запросы в Prometheus («доля 5xx новой версии < 1% в течение 5 минут»);
6. если плохо — **автоматически откатывает**;
7. всё пишет в журнал (audit trail) и в метрики.

CLI в CI печатает журнал в лог джобы и выходит с кодом `0`, если всё ок, `1`, если деплой упал/откатился.

## 2. Карта пакетов

```
cmd/shipyard/          main: только вызывает cli.Execute
internal/
  state/               чистая state machine (без I/O)
  config/              YAML-конфиг, env-переопределения, валидация
  store/               PostgreSQL: миграции, деплои, очередь, аренды, аудит
    migrations/        SQL-файлы, вшиваются в бинарник через embed
  target/              интерфейс Target + helm, ansible, noop
  gate/                health gates через Prometheus HTTP API
  retry/               экспоненциальный backoff с jitter
  worker/              цикл воркера: claim → apply → verify → gates → rollback
  auth/                статические токены (хэши) + OIDC JWT через JWKS
  api/                 REST API, статус-страница (html/template), /healthz /readyz /metrics
  client/              Go-клиент API (его использует CLI)
  cli/                 команды cobra: server, worker, migrate, deploy, status, …
  metrics/             Prometheus-метрики
  testutil/            временная БД для интеграционных тестов
examples/              пример конфига, чарт hello, приложение hello, GitLab CI, Ansible для IIS
deploy/helm/shipyard   Helm-чарт самого shipyard
deploy/compose         конфиги для docker compose демо
test/e2e/run.sh        e2e на kind
```

Правило зависимостей: «внутренние» пакеты ничего не знают о «внешних». `state` и `config` не импортируют ничего нашего. `target` не знает про базу. `worker` склеивает `store` + `target` + `gate`. Так проще тестировать и объяснять.

---

## 3. Пакеты по очереди

### 3.1 `internal/state` — машина состояний

Деплой проходит состояния:

```
pending → running → verifying → succeeded
             │           │
             └──── fail ─┴──→ rolling_back → rolled_back
                                    └──→ failed (откат не удался)
pending → cancelled
running/verifying → failed (abort: откатывать не на что, первый деплой)
```

Вся логика — одна таблица переходов и чистая функция:

```go
var transitions = map[edge]State{
	{Pending, EventClaim}:          Running,
	{Pending, EventCancel}:         Cancelled,
	{Running, EventApplied}:        Verifying,
	{Running, EventFail}:           RollingBack,
	{Running, EventAbort}:          Failed,
	{Verifying, EventVerified}:     Succeeded,
	{Verifying, EventFail}:         RollingBack,
	{Verifying, EventAbort}:        Failed,
	{RollingBack, EventRolledBack}: RolledBack,
	{RollingBack, EventAbort}:      Failed,
}

func Next(from State, ev Event) (State, error) {
	to, ok := transitions[edge{from, ev}]
	if !ok {
		return "", fmt.Errorf("%w: %q on event %q", ErrInvalidTransition, from, ev)
	}
	return to, nil
}
```

**Почему чистая функция:** её можно проверить полным перебором «все состояния × все события» (`state_test.go`), а база (`store.Transition`) просто вызывает `Next` и отказывается делать недопустимый переход. Так невозможно случайно написать `UPDATE … SET status='succeeded'` из состояния `pending`.

Ещё важная деталь: список «активных» состояний (`pending, running, verifying, rolling_back`) должен совпадать с условием уникального индекса в SQL. Тест проверяет, что каждое состояние либо активное, либо терминальное — ровно одно из двух.

### 3.2 `internal/config` — конфигурация

Один YAML на server и worker. Что важно:

* `dec.KnownFields(true)` — опечатка в ключе (`protectd: true`) — это ошибка, а не тихо проигнорированная настройка;
* `Validate()` собирает **все** ошибки через `errors.Join`, а не падает на первой — удобно чинить конфиг;
* env-переопределения (`SHIPYARD_DATABASE_URL` и др.), чтобы секреты не лежали в файле, а один и тот же файл работал в compose, CI и Kubernetes;
* дефолты (`leaseDuration: 60s`, `heartbeatInterval: 15s`) и проверка, что heartbeat короче аренды.

Сервис привязывается к окружению через `Binding`: какой target, какие параметры, какие gates.

### 3.3 `internal/store` — PostgreSQL

Самый важный пакет. Таблицы (`migrations/0001_init.sql`):

* `services`, `environments` — каталог из конфига (для внешних ключей и истории);
* `deployments` — и запись о деплое, **и очередь задач**;
* `deployment_events` — журнал (append-only).

#### Блокировка через частичный уникальный индекс

```sql
CREATE UNIQUE INDEX deployments_one_active
    ON deployments (service, environment)
    WHERE status IN ('pending', 'running', 'verifying', 'rolling_back');
```

Это и есть «мьютекс» на пару (сервис, окружение). Два пайплайна одновременно делают INSERT — база пропустит только один, второй получит ошибку `23505 unique_violation`. В коде мы её распознаём по имени constraint и возвращаем `ActiveConflictError` с ID активного деплоя → API отвечает `409 Conflict`. Когда деплой становится терминальным (`succeeded`, `failed`…), строка выпадает из индекса — блокировка снимается в той же транзакции. Никаких Redis-локов и TTL.

#### Идемпотентность

```go
if nd.IdempotencyKey != "" {
	existing, err := scanDeployment(s.pool.QueryRow(ctx,
		`SELECT … FROM deployments WHERE idempotency_key = $1`, nd.IdempotencyKey))
	switch {
	case err == nil:
		return matchIdempotent(existing, nd) // тот же ключ: вернуть существующий
	…
```

`idempotency_key` — `UNIQUE`. Тот же ключ + те же параметры → возвращаем существующий деплой (`200` вместо `201`). Тот же ключ + другая версия → `422`. Если два одинаковых запроса пришли одновременно, второй упадёт на unique-constraint, и мы тоже вернём существующий.

CLI по умолчанию строит ключ из `CI_JOB_ID`. Смысл: если сеть оборвалась после того, как сервер создал деплой, CLI повторит запрос и не создаст второй деплой. А «Retry» джобы в GitLab даёт новый `CI_JOB_ID` → новый деплой, что и ожидается.

#### Очередь: `FOR UPDATE SKIP LOCKED`

```sql
WITH next AS (
    SELECT id FROM deployments
    WHERE (status = 'pending' AND (NOT approval_required OR approved_at IS NOT NULL))
       OR (status = ANY($4) AND status <> 'pending' AND lease_expires_at < now())
    ORDER BY created_at
    LIMIT 1
    FOR UPDATE SKIP LOCKED)
UPDATE deployments d SET
    status = CASE WHEN d.status = 'pending' THEN $3 ELSE d.status END,
    attempts = d.attempts + 1,
    lease_owner = $1,
    lease_expires_at = now() + make_interval(secs => $2), …
FROM next WHERE d.id = next.id
RETURNING …
```

Разбор по словам:

* `FOR UPDATE` — блокируем выбранную строку до конца транзакции;
* `SKIP LOCKED` — если строку прямо сейчас забирает другой воркер, **не ждём**, а берём следующую. Поэтому 10 воркеров могут одновременно опрашивать таблицу и никогда не возьмут одну задачу дважды (есть тест `TestClaimSkipLockedNoDoubleClaim`);
* берём либо новый `pending` (и одобренный, если окружение защищённое), либо **брошенный** деплой — активный, но с истёкшей арендой;
* у брошенного деплоя статус **не меняется**: новый воркер продолжит с того шага, где упал старый (`running`, `verifying` или `rolling_back`).

Транзакция короткая: забрали строку, записали аренду, закоммитили. Сам деплой (минуты) идёт **вне** транзакции — владение выражено арендой, а не блокировкой строки.

#### Аренда (lease), heartbeat и fencing

* `lease_owner` — ID воркера (имя пода), `lease_expires_at` — до когда аренда действует;
* воркер каждые `heartbeatInterval` продлевает аренду (`ExtendLease`);
* если воркер умер (OOM, нода пропала), heartbeat прекращается, аренда истекает, и другой воркер подхватывает деплой;
* **fencing:** каждое изменение проверяет `lease_owner = я`. Если старый воркер «проснулся» (например, был долгий GC или сеть пропадала), его heartbeat вернёт `ErrLeaseLost`, и он остановится, не затерев работу нового владельца. Тест `TestLeaseExpiryAndFencing` это проверяет.

#### Точка отката пишется один раз

```sql
UPDATE deployments SET target_state = $3, previous_version = $4
WHERE id = $1 AND lease_owner = $2 AND target_state IS NULL
```

`target_state` — непрозрачный JSON от target'а («до деплоя была Helm-ревизия 3»). Условие `target_state IS NULL` важно: если воркер упал после `helm upgrade`, новый воркер не должен перезаписать точку отката уже наполовину применённой новой ревизией.

#### Миграции

SQL-файлы вшиты в бинарник (`//go:embed migrations/*.sql`). `Migrate` берёт `pg_advisory_lock`, чтобы два процесса `migrate` (например, ретраи Helm hook Job) не накатывали одновременно, каждый файл — в своей транзакции, применённые версии — в `schema_migrations`. Server и worker при старте проверяют `CheckMigrated` и падают с понятной ошибкой, если схема старая.

### 3.4 `internal/target` — куда деплоим

```go
type Target interface {
	Plan(ctx context.Context, req Request) (Plan, error)     // запомнить, как откатиться
	Apply(ctx context.Context, req Request) error            // выкатить версию
	Verify(ctx context.Context, req Request) error           // проверка со стороны target'а
	Rollback(ctx context.Context, req Request, rollback json.RawMessage) error
}
```

Четыре шага одинаковы для Kubernetes и Windows. Новый вид инфраструктуры (Terraform, Hyper-V через PowerShell, Argo CD) = новая реализация интерфейса, воркер не меняется.

**Требование: `Apply` и `Rollback` идемпотентны** — после падения воркера их вызовут ещё раз.

**helm** (`helm.go`) — через Helm v3 Go SDK, не через бинарник `helm`:

* `Plan`: `cfg.Releases.Deployed(release)` → номер текущей ревизии → это и есть точка отката. Если релиза нет — откатывать некуда (`Rollback: nil`);
* `Apply`: если релиза нет — `action.NewInstall`, иначе `action.NewUpgrade`, оба с `Wait`, `WaitForJobs`, `Timeout`, `MaxHistory: 20`. Версия кладётся в values по пути `versionKey` (по умолчанию `image.tag`) в **копию** map'а (иначе мы бы мутировали общий конфиг между горутинами);
* `Verify`: последняя ревизия должна быть `deployed` и содержать нашу версию — заодно ловим ситуацию «кто-то руками сделал helm upgrade параллельно»;
* `Rollback`: `action.NewRollback` на сохранённую ревизию с `Wait`;
* `unstickPending`: если воркер упал посреди `helm upgrade`, релиз зависает в `pending-upgrade`, и любой следующий `helm upgrade` говорит «another operation is in progress». На повторной попытке (`Attempt > 1`) мы помечаем такой релиз `failed`. Это безопасно, потому что база гарантирует: никто другой этот релиз сейчас не деплоит;
* `classifyKube`: недоступный API-сервер, 429, 503 — `Transient` (повторяем). Таймаут `--wait` — **не** transient: под не поднялся, это реальная ошибка → откат.

**ansible** (`ansible.go`) — запускает `ansible-playbook`:

* переменные передаются JSON-файлом `--extra-vars @file` (никакой склейки строк в shell → нет инъекций);
* всегда передаются `shipyard_service`, `shipyard_environment`, `shipyard_version`, `shipyard_deployment_id`, `shipyard_action` (`deploy`/`verify`/`rollback`);
* stdout/stderr построчно уходят в журнал деплоя — их видно в `shipyard deploy --wait` прямо в логе GitLab джобы;
* таймаут через `context.WithTimeout`; `Setpgid` + kill всей группы процессов, потому что ansible форкает воркеров;
* код выхода 3 (хосты недоступны) — transient, остальное — ошибка;
* откат = тот же плейбук (или `rollbackPlaybook`) с предыдущей версией. Для Windows/IIS пример в `examples/ansible/deploy-iis.yml`: релизы лежат рядом по версиям, откат = переключить сайт обратно.

**noop** — притворяется, что деплоит. Для тестов и compose-демо; умеет «падать» на версиях по маске (`failVerifyVersions: ["*-bad"]`).

### 3.5 `internal/gate` — health gates

Readiness probe отвечает «процесс жив?». Gate отвечает «релиз здоров для пользователей?». Классический случай: поды Ready, а половина запросов — 500. Kubernetes считает, что всё хорошо; gate — нет.

```yaml
gates:
  - name: error-ratio
    query: >-
      sum(rate(hello_http_requests_total{namespace="{{ .Service }}-{{ .Environment }}",version="{{ .Version }}",code="500"}[30s]))
      / sum(rate(hello_http_requests_total{namespace="{{ .Service }}-{{ .Environment }}",version="{{ .Version }}"}[30s]))
    op: "<"
    threshold: 0.05
    initialDelay: 30s
    for: 30s
    interval: 10s
```

Как работает `Evaluate`:

1. подставляет в запрос `{{ .Service }}`, `{{ .Version }}` (text/template, `missingkey=error`);
2. ждёт `initialDelay` (метрикам нужно время появиться);
3. каждые `interval` делает instant query в `/api/v1/query`;
4. **первое же** нарушение → `BreachError` (не ждём конца окна, откатываемся сразу);
5. если условие держалось весь `for` → gate пройден.

Детали, которые стоит проговорить на интервью:

* фильтр по `version="{{ .Version }}"` — во время rolling update старые поды ещё отвечают и «разбавляют» ошибки новой версии; смотрим только на новую;
* `NaN` (0/0 — нет трафика) = «нет данных»; по умолчанию «нет данных» = провал (`onNoData: fail`);
* Prometheus недоступен 3 раза подряд → gate проваливается (**fail closed**). Падение мониторинга не должно молча пропустить плохой релиз;
* все gates одного деплоя идут параллельно, первый провал отменяет остальные через `context.WithCancel`.

### 3.6 `internal/retry`

```go
func (p Policy) Backoff(n int) time.Duration {
	ceiling := p.Initial
	for i := 1; i < n && ceiling < p.Max; i++ {
		ceiling *= 2
	}
	ceiling = min(ceiling, p.Max)
	return rand.N(ceiling) // "full jitter": равномерно в [0, ceiling)
}
```

Экспонента: 2s, 4s, 8s… до `Max`. **Jitter** — чтобы 20 воркеров после падения API-сервера не вернулись одновременно и не положили его снова (thundering herd). Повторяем **только** transient-ошибки: повторять «под не поднялся» бессмысленно, это только задержит откат.

### 3.7 `internal/worker` — сердце системы

`Run`:

```go
for ctx.Err() == nil {
	w.fill(ctx, jobCtx, slots, &wg)   // забрать задачи, пока есть свободные слоты
	select {
	case <-ctx.Done():
	case <-ticker.C:
	}
}
// SIGTERM: больше не берём задачи, ждём текущие до shutdownTimeout,
// потом отменяем jobCtx и освобождаем аренды.
```

* `slots` — буферизованный канал как семафор (`concurrency` деплоев параллельно);
* `jobCtx` отдельный от `ctx`: SIGTERM останавливает **приём** новых задач, но не убивает текущие сразу. Если за `shutdownTimeout` не успели — отменяем, и `ReleaseLease` делает аренду истёкшей, чтобы другой воркер продолжил сразу, а не через минуту.

`Process` для одного деплоя: запускает heartbeat-горутину, вызывает `drive`, по результату пишет метрики. Если heartbeat получил `ErrLeaseLost` — отменяет контекст деплоя (нас «уволили»).

`drive` — цикл по состояниям:

```go
for !r.d.Status.Terminal() {
	switch r.d.Status {
	case state.Running:
		err = r.apply(ctx)    // Plan (один раз) → Apply → running→verifying
	case state.Verifying:
		err = r.verify(ctx)   // target.Verify → gates → verifying→succeeded
	case state.RollingBack:
		err = r.rollback(ctx) // target.Rollback → rolled_back | failed
	}
}
```

Поскольку цикл начинается с **текущего** статуса из базы, «продолжить после падения» не требует отдельного кода: воркер получил деплой в `verifying` — сразу идёт в `verify`.

`fail(cause)`: если есть точка отката — `Fail` → `rolling_back`; если нет (первый деплой) — `Abort` → `failed` с причиной «no previous version to roll back to».

Ещё: если контекст отменён (shutdown/потеря аренды), ошибка target'а **не** считается провалом деплоя — возвращаем `errInterrupted`, деплой остаётся активным для другого воркера.

### 3.8 `internal/auth`

Два способа: `Authorization: Bearer <...>`

* **статический токен** — в конфиге хранится только SHA-256 (`shipyard hash-token --generate`). Сравнение `subtle.ConstantTimeCompare` по всем токенам, без раннего выхода (защита от timing-атак);
* **OIDC JWT** — например, GitLab `id_tokens`. Проверка через `github.com/coreos/go-oidc`: подпись по ключам из JWKS URL (с кэшем и обновлением при неизвестном `kid`), `iss`, `aud`, `exp`, плюс allow-list по claim `project_path` (`shop/*`). Плюс: в пайплайне нет долгоживущего секрета вообще.

Роли: `deploy` (создать, откатить, отменить) и `approve` (одобрить деплой в protected окружение). Одобрить свой собственный деплой нельзя (four-eyes).

### 3.9 `internal/api`

Go 1.22+ `http.ServeMux` с методами и параметрами в путях (`POST /api/v1/deployments/{id}/approve`) — без сторонних роутеров. Middleware:

* `authed(role, handler)` — аутентификация и проверка роли;
* `observe` — лог запроса и метрики. Метка `route` берётся из `r.Pattern` (шаблон маршрута), а не из `r.URL.Path` — иначе каждый UUID стал бы отдельной серией метрики (взрыв кардинальности).

Статус-страница — `html/template` + `embed`, `<meta http-equiv="refresh" content="5">` и ни строчки JavaScript. `/readyz` пингует базу, `/healthz` — нет (иначе при проблемах с БД Kubernetes перезапускал бы все поды, что не помогает).

`shipyard_queue_depth` считается запросом в базу **в момент скрейпа** (кастомный `prometheus.Collector`). Значит, сколько бы реплик server ни было, все отдают правильное число.

### 3.10 `internal/client` и `internal/cli`

Клиент повторяет только **безопасные** запросы: GET и POST с ключом идемпотентности (сетевые ошибки, 5xx, 429). POST без ключа не повторяется — иначе можно создать два деплоя.

`deploy --wait` опрашивает `/events?after=N` и печатает новые события, пока деплой не станет терминальным. Коды выхода: `0` ok, `1` упал/откатился/отменён, `2` ошибка API/использования, `3` таймаут ожидания (сам деплой продолжается на сервере).

---

## 4. Деплой от начала до конца (e2e-сценарий)

1. GitLab джоба: `shipyard deploy --service hello --env stage --version 1.1.0-faulty --wait`.
2. CLI → `POST /api/v1/deployments` с ключом `gitlab:<project>:<job>:deploy:hello:stage`.
3. API: аутентификация → проверка, что сервис настроен для окружения → версия по regex → `INSERT` (`pending`). Уникальный индекс гарантирует, что других активных деплоев hello/stage нет. В журнал: `created`.
4. Воркер в цикле делает `Claim` → строка теперь `running`, `lease_owner = shipyard-worker-xxx`, `attempts = 1`. Журнал: `claimed`.
5. `Plan`: текущая Helm-ревизия 1 → `target_state = {"revision":1}`, `previous_version = 1.0.0`. Журнал: `plan`.
6. `Apply`: `helm upgrade hello --wait` → ревизия 2, поды Ready (приложение отвечает на `/healthz`). `running → verifying`.
7. `Verify`: ревизия 2 `deployed`, `version=1.1.0-faulty`. Ок.
8. Gates: через 30 с запрос в Prometheus: доля 500 у версии `1.1.0-faulty` ≈ 0.5 > 0.05 → `BreachError`.
9. `verifying → rolling_back` с причиной. `Rollback`: `helm rollback hello 1 --wait` → ревизия 3 (= копия ревизии 1). `rolling_back → rolled_back`. Метрики: `shipyard_deployments_total{status="rolled_back"}++`, `shipyard_gate_results_total{result="fail"}++`.
10. CLI видит терминальный статус → печатает `rolled_back` → `exit 1` → джоба красная, но прод/стейдж уже вернулся к 1.0.0.

`helm history hello` после этого:

```
REVISION  STATUS      DESCRIPTION
1         superseded  Install complete
2         superseded  Upgrade complete
3         deployed    Rollback to 1
```

---

## 5. Как объяснять решения на собеседовании

**«Почему Postgres как очередь, а не RabbitMQ/Kafka?»**
Нагрузка — тысячи деплоев в день, не в секунду. Зато нужны транзакционность и блокировки. Если очередь в брокере, а состояние в базе — это два источника правды и проблема dual write (закоммитили строку, а publish упал → нужен outbox). В Postgres строка деплоя и есть задача: захват, смена статуса и запись в журнал — одна транзакция; блокировка — уникальный индекс; отладка — `SELECT`. Минус — опрос раз в 2 секунды, для деплоев это неважно, а при желании добавляется `LISTEN/NOTIFY`. Когда пересмотреть: тысячи задач в секунду или много разных потребителей событий. Подробно — ADR 0001.

**«Что будет, если воркер упадёт посреди деплоя?»**
Heartbeat прекратится, аренда истечёт через `leaseDuration`, другой воркер заберёт строку с сохранённым статусом и продолжит с того же шага. Точка отката записана один раз и не перезапишется. Если Helm-релиз завис в `pending-upgrade` — помечаем его failed (безопасно благодаря блокировке в БД) и повторяем идемпотентный `upgrade`. Если старый воркер «оживёт» — fencing по `lease_owner` не даст ему ничего записать. От бесконечного цикла падений защищает `maxAttempts`.

**«Это exactly-once?»**
Нет, честно — at-least-once для шагов target'а (Apply может выполниться дважды), поэтому требование к target'ам — идемпотентность. `helm upgrade` с теми же values и Ansible-плейбуки по своей природе идемпотентны. Exactly-once в распределённых системах обычно = at-least-once + идемпотентность.

**«Как устроена блокировка? Почему не advisory lock или Redis?»**
Частичный уникальный индекс по `(service, environment) WHERE status IN (активные)`. Плюсы: невозможно обойти из любого кода, снимается автоматически в той же транзакции, что и завершение деплоя, переживает рестарты, не нужен TTL. Advisory lock привязан к сессии (умер коннект — лок пропал, а деплой ещё идёт). Redis — ещё один компонент и проблемы с TTL/fencing.

**«Зачем идемпотентность, если есть блокировка?»**
Это разные проблемы. Блокировка — против двух **разных** деплоев одновременно. Идемпотентность — против **одного и того же** запроса, отправленного дважды (ретрай после таймаута). Без ключа ретрай после успешного, но потерянного ответа получил бы 409, и CI решил бы, что деплой не удался.

**«Почему health gates, если есть readiness probe и `helm --wait`?»**
`--wait` проверяет, что поды Ready, — то есть процесс жив. Он не знает, что 50% запросов падают с 500 или что p99 вырос в 10 раз. Gate смотрит на метрики, которые видит пользователь, именно новой версии, в течение окна времени. Fail fast при первом нарушении и fail closed, если мониторинг недоступен.

**«Почему откат иногда идёт в failed, а не rolled_back?»**
`rolled_back` = мы точно вернули прошлое состояние. `failed` = либо откатывать было некуда (первый деплой), либо сам откат упал. Во втором случае нужен человек — это описано в runbook.

**«Как это работает с Windows/Hyper-V продуктами?»**
Через Ansible target: WinRM, модули `ansible.windows`/`microsoft.iis`. shipyard не знает, что внутри плейбука: деплой — это «плейбук с версией», откат — «плейбук с предыдущей версией». Логи плейбука идут в журнал деплоя.

**«Что с безопасностью?»**
Креды к кластерам/хостам есть только у воркера. CI аутентифицируется OIDC-токеном GitLab (короткоживущий, привязан к проекту/ветке, проверяется по JWKS + audience). Статические токены хранятся хэшами, сравнение за константное время. Версия проверяется regex'ом до попадания в Helm values/Ansible vars. Под server в Kubernetes вообще без service account token; у воркера — Role только в нужных namespace.

**«Как масштабируется?»**
Server stateless — горизонтально. Worker — горизонтально, `SKIP LOCKED` не даёт им мешать друг другу; плюс `concurrency` внутри воркера. Узкое место — Postgres, но нагрузка мизерная.

**«Что бы ты сделал дальше?»** (см. Roadmap в README)
Эфемерные окружения с TTL для review apps (прямо про «быстрее и дешевле stage»), canary-шаги с gates между ними, Terraform-target, окна деплоя/freeze, `LISTEN/NOTIFY` вместо опроса.

---

## 6. Как показывать демо

**За 1 минуту (docker compose):**

```bash
docker compose up -d --build
go build -o bin/shipyard ./cmd/shipyard
export SHIPYARD_URL=http://localhost:8080 SHIPYARD_TOKEN=demo-token
bin/shipyard deploy --service hello --env stage --version 1.0.0 --wait     # succeeded
bin/shipyard deploy --service hello --env stage --version 1.1.0-bad --wait # rolled_back, exit 1
bin/shipyard status
open http://localhost:8080
curl -s localhost:9091/metrics | grep shipyard_deployments_total
```

Показать параллельно: попытку задеплоить во время активного деплоя (`409` с ID активного), защищённый `prod` (ждёт `approve`, свой деплой одобрить нельзя).

**На kind (настоящий Helm и Prometheus):** `make e2e` — поднимает кластер, ставит shipyard его же чартом, деплоит хорошую версию, затем «плохую» (поды Ready, но 50% ошибок) и показывает `helm history` с откатом.

**Что показать в коде за 5 минут:** `state.go` (таблица переходов) → `0001_init.sql` (индекс) → `store.Claim` (SKIP LOCKED) → `worker.drive` (цикл по состояниям) → `gate.Evaluate`.

---

## 7. Тесты — что где проверяется

| Тест | Что доказывает |
|---|---|
| `state_test.go` | все пары (состояние, событие): разрешённые дают нужный результат, остальные — ошибку |
| `config_test.go` | дефолты, env-переопределения, каждая ошибка валидации |
| `store_test.go` (реальный Postgres) | идемпотентность, 409 при конкуренции (10 горутин — ровно 1 успех), SKIP LOCKED без двойного захвата, аренда/fencing, approval |
| `worker_test.go` (реальный Postgres) | happy path, провал gate → откат, первый деплой → failed, ретраи transient, провал отката, продолжение после «падения» воркера, освобождение аренды при shutdown |
| `gate_test.go` (httptest-Prometheus) | проход, fail fast, нет данных, NaN, ошибки Prometheus, отмена параллельных gates |
| `auth_test.go` | токены; JWT: чужой ключ, неверный aud/iss, истёкший, подделанный payload, запрещённый проект |
| `target_test.go` | noop, классификация transient, фейковый `ansible-playbook` (аргументы, extra vars, коды выхода, таймаут) |
| `api_test.go`, `cli_test.go` | весь HTTP-контракт и CLI с кодами выхода против настоящей БД и воркера |
| `test/e2e/run.sh` | kind + Helm + Prometheus: хорошая версия проходит, плохая откатывается |

Интеграционные тесты сами создают временную базу на тест (`testutil.NewDB`) и удаляют её; без `SHIPYARD_TEST_DATABASE_URL` они пропускаются, поэтому `go test ./...` работает и без Docker.
