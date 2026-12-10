# Phase 5.7.7 — Final Stop Identity, City Mapping and Production Readiness

Дата проверки: 10 декабря 2026 года. Этот отчёт фиксирует локальную реализацию и доступные read-only сведения production. Push, deployment, production build и staging не выполнялись.

## Итог

Локальная реализация stop identity и city catalog ownership завершена и закоммичена. Новых backend failure ID нет. Реальная сквозная приёмка всех 40 Austrian windows не повторена: прежние GTFS archives уже удалены, а безопасное окно перед следующим штатным pipeline не использовалось для повторной загрузки. Поэтому production/full-mode readiness остаётся NO-GO.

Основные решения:

- `zone_id` относится к тарифной metadata, а не к физической идентичности остановки, структурной fingerprint или геометрии.
- Подтверждённая provider stop catalog entry сохраняется независимо от рейсов в выбранном окне. Неизвестные IDs и несовпадающий namespace по-прежнему завершаются ошибкой.
- Linz station и platforms сохраняют разные публичные IDs; platform 11 и 12 не схлопываются.
- Существующие operator assignment tables, route IDs и pattern IDs не менялись.
- RouteRecall geometry API на текущем пути использует provider, route pattern, trips и ordered stops; он не передаёт `agency` в geometry resolver.

## Revisions и изменения

| Компонент | Начальный revision | Revision Phase 5.7.7 | Состояние |
|---|---|---|---|
| HalteWeckerAPIService | `8064d92f1679caad2feb6e33741a1a9e6ae0a90e` | Code: `d296a3387c0d82b4c3b3117cce11b24b03db733d` | Отдельный feature commit; затем добавлены только acceptance-report documentation commits. Предыдущие 39 локальных коммитов сохранены как предки |
| RouteRecall iOS | `d7678d481ade3fddb1fbed5460d050ac0a681980` | `588dfc04b45e1c757df137986c1ca812502af889` | Во время задачи checkout продвинут до release commit `release 1.0.8-2`; это не было сделано мной |
| RouteRecallAPI | `05c70a153230896776804e13a4497cabc0cacec8` | без изменений | Checkout оставлен неизменным |

Кодовый коммит: `d296a3387c0d82b4c3b3117cce11b24b03db733d` — `Preserve Austrian stop identity and city ownership`.

Изменены только девять файлов HalteWecker: Austrian rollover/import, stop package builder, normalized provider fingerprint, Static Departures API и связанные тесты. Документация этого отчёта сохранена отдельным следующим коммитом.

## Steiermark: stop identity и `zone_id`

Исследование текущего checkout подтвердило, что runtime SQL и stop-data consumers не читают `zone_id`; поле сохраняется в исходном GTFS и fingerprint metadata. Исторический полный inventory конфликтующих записей Steiermark в checkout отсутствует. В отчёте Phase 5.7.6 зафиксированы три конфликтных окна и примеры stop IDs `at:41:10162:0:1` и `at:45:52401:0:1`; этого недостаточно, чтобы утверждать, что повторно проверены все исходные строки всех трёх окон.

Теперь ежегодное слияние разрешает `zone_id` независимо от физических полей:

- одинаковое или односторонне заполненное значение сохраняется детерминированно;
- при двух разных непустых значениях итоговое canonical `zone_id` очищается, а raw component provenance остаётся неизменной;
- изменение координат, `stop_id`, `location_type`, `platform_code` и других стабильных полей не разрешается этим правилом и продолжает fail closed;
- допустимое добавление `parent_station` классифицируется отдельно от tariff/display metadata;
- fingerprint `zone_id` относится к `metadata`, не к structure или geometry.

Это не создаёт искусственную историю тарифных зон и не утверждает, что поле не важно для сторонних fare consumers. Подтверждено только, что текущие HalteWecker/RouteRecall импортёры и запросы его не используют.

Fixture tests покрывают смену и отсутствие zone, сочетание zone с parent enrichment, несовместимую физическую identity, координатный конфликт и детерминированную подготовку. Они проходят локально.

## Stop catalog ownership без отправлений

Причина прежнего сбоя была в том, что window-scoped архив оставлял stops только по ссылкам из выбранных trips/stop_times, а city package мог содержать подтверждённую остановку без рейсов в этом окне. Поэтому `linz-ag:at:44:41072:4` отсутствовал среди импортированных provider-owned `raw_stops`, и обычная ownership validation правильно отклоняла city package.

Импорт теперь получает IDs только из уже построенного city stop manifest и его provider-specific package:

1. Проверяет city entries и ограничивает источники городами из конфигурации provider.
2. Проверяет, что package path остаётся внутри stop-data workspace.
3. Сверяет public IDs с `preserveStopIDs` или точным provider prefix.
4. Сохраняет SHA-256 manifest и packages, количество source IDs и hash отсортированных IDs в receipt `stopCatalog`.
5. Передаёт эти IDs в window-scoped preparation вместе с обычными trip-referenced stops.
6. Если какой-либо подтверждённый catalog ID отсутствует в годовых source components, preparation завершается ошибкой.
7. SQLite ownership по-прежнему строится существующим registry-механизмом; произвольная остановка или alias не допускается.

Fixture с Linz station `at:44:41072:4` подтверждает, что остановка импортируется и имеет provider/city ownership, хотя для неё нет `stop_times`. Та же проверка подтверждает целостность SQLite и отсутствие искусственных отправлений. Отдельный fixture с выдуманным stop ID по-прежнему отклоняется.

Это проверяет реальный production-compatible code path на локальных fixtures; это не является real-feed candidate validation, Bootstrap release или production SQLite acceptance.

## Linz station/platform hierarchy

Package generator больше не превращает station и платформы в один public stop. Он сохраняет station ID, `locationType`, `platform_code`, `parentStation`, multi-parent evidence и исходные `sourceStopIDs`. Для совместимости остаётся singular `parentStation`; новый `parentStations` список представляет подтверждённые aliases.

В Linz cross-feed platforms могут объединяться только при совпадении нормализованного имени, проверенной parent identity, platform code и точных координатных buckets. Иначе ID остаётся отдельным. Поэтому платформы `:11` и `:12` остаются разными. Станции с одинаковым именем и округлёнными координатами, но разными исходными IDs также сохраняются раздельно.

Static Departures API индексирует platform под всеми подтверждёнными parent stations, но departure сохраняет фактический platform stop ID. Legacy `parentStation` продолжает читаться. Fixture проверяет station search, платформу, оба parent aliases и departure lookup без подмены stop ID.

Real-feed проверка всех Linz aliases, ordered route stops и отсутствия duplicate physical stops после ежегодного merge остаётся UNVERIFIED до повторной сквозной Austrian acceptance.

## Operator architecture, saved routes и geometry

`schedule_operators`, `trip_operator_assignments`, dated operator lookup и public route/trip/stop IDs не изменялись. Regression suite продолжает проходить существующие temporal operator и stable pattern tests. Оператор остаётся периодической metadata одной публичной линии, а не частью её ID.

Кодовая проверка RouteRecall показала:

- новый API при нескольких временных операторах отдаёт одну линию с прежним `id`/pattern IDs и пустым `agency`/`agencyID`, без придуманного оператора;
- нынешний iOS DTO декодирует `agency` как `String`, поэтому пустая строка не ломает JSON decoding; экранные компоненты скрывают пустое значение;
- текущий iOS `SavedRouteSnapshot.representsSameVariant` при распознанном стабильном official pattern ID использует line/pattern identity и физическое совпадение stops/geometry, не agency;
- legacy fallback snapshot matching сравнивает agency. Старый клиент при новой API-версии может не распознать сохранённый маршрут после смены оператора; это способно дать повторное добавление/неподсвеченный bookmark, но не удаляет UUID, название или CloudKit запись;
- старый API + новый клиент совместим для стабильных line/pattern IDs; новый клиент сравнивает operator-independent identity;
- rollback нового API на старый сохраняет line/pattern IDs. Новая версия клиента остаётся совместимой; старые клиенты, уже сохранившие пустой agency от новой API, могут не совпасть с заполненным operator field после rollback.

| iOS client | API | Оценка |
|---|---|---|
| Старый | Старый | Существующее поведение сохранено |
| Старый | Новый | JSON contract декодируется, но agency-based library matching не является прозрачным при смене оператора |
| Новый | Старый | Совместим для распознанных стабильных line/pattern IDs; dated operator details старый API не предоставляет |
| Новый | Новый | Совместим: стабильная identity независима от agency, пустое agency не выдумывает operator |

Полностью прозрачная совместимость для старых клиентов одним серверным полем невозможна без фиктивного выбора одного из нескольких перевозчиков. Минимальный безопасный rollout — выпустить клиент с устойчивым matching и отдельными сообщениями operator assignment до включения API-семантики multi-operator для всех клиентов; до завершения такого перехода старые клиенты остаются известным compatibility limitation. API или iOS deployment не выполнялись. Import/export, CarPlay, SwiftData и CloudKit не подвергались runtime tests в этом этапе; schema migration и destructive data changes не выполнялись.

RouteRecallAPI `geometry_v2` формирует `GeometryRequest` из route pattern, provider, source trip IDs, stops, направления и даты, не передавая agency. Поэтому operator-only change не является фильтром фактического API geometry lookup. В общем resolver agency может быть дополнительным score/ограничением, если вызывающая сторона явно передаёт его; route API этого не делает. Существующие geometry indexes и shapes не проверялись повторно и остаются UNVERIFIED для incremental reuse. Тарифная зона и calendar/timetable сами по себе не доказывают изменение геометрии; фактическая shape/ordered-stop проверка нужна отдельно.

## Matrix 40 Austrian windows

`P` — Phase 5.7.6 подготовка окна и provider-level SQLite прошли; `F` — там зафиксирован fail annual identity; `U` — полная Phase 5.7.7 сквозная проверка на реальном archive не повторена. Подробные прошлые ZIP hashes, счётчики и измерения приведены в [Phase 5.7.6 acceptance](phase-5.7.6-acceptance.md).

| Provider | 1–5 Dec 2026 | 10–24 Dec 2026 | 12–26 Dec 2026 | 13–27 Dec 2026 | 1–14 Jan 2027 |
|---|---|---|---|---|---|
| VOR | P/U | P/U | P/U | P/U | P/U |
| Steiermark | P/U | F/U | F/U | F/U | P/U |
| Salzburg | P/U | P/U | P/U | P/U | P/U |
| Kärnten | P/U | P/U | P/U | P/U | P/U |
| OÖVV | P/U | P/U | P/U | P/U | P/U |
| Tirol | P/U | P/U | P/U | P/U | P/U |
| Vorarlberg | P/U | P/U | P/U | P/U | P/U |
| Linz AG | P/U | P/U | P/U | P/U | P/U |

Итог real-feed acceptance в этой фазе: **0/40 повторно подтверждённых полных окон**. Ранее были 37/40 preparation/provider-SQLite PASS и 3 Steiermark annual identity FAIL; city-package ownership затем блокировал полную acceptance у нескольких providers. Новый fix проверен fixture tests, но нельзя переносить эти PASS на реальные архивы. Transfer `service_id` остаётся UNVERIFIED для semantic reuse.

## Regression results

Все три HalteWecker pytest прогона использовали один временный Python 3.13/pytest environment и одинаковые параметры. `b174ffc` и `8064d92` были запущены из временных Git checkouts; полный прогон текущего production code был выполнен до code commit, при том же source tree, включая все production edits. Позднее изменилось только дополнительное assertion в том же Linz test; оно прошло профильный прогон.

| Revision | Passed | Failed | Skipped | Passed subtests | Distinct failed IDs | Duration |
|---|---:|---:|---:|---:|---:|---:|
| `b174ffc` | 1354 | 104 | 2 | 418 | 101 | 236 s |
| `8064d92` | 1540 | 104 | 6 | 885 | 101 | 265 s |
| Phase 5.7.7 code | 1554 | 104 | 2 | 885 | 101 | 277 s |

Сравнение failure IDs и сообщений: **0 новых IDs, 0 исчезнувших IDs, 0 изменившихся сообщений**, 0 collection errors. Все 104 исторических failure occurrences соответствуют 101 известному unique failure ID; несвязанные старые failures не менялись. Включая десять известных normalized-artifact tests, которые по-прежнему падают на retired `israel-mot` fixture после снятия источника с конфигурации.

Профильные HalteWecker tests: **94 passed, 39 subtests passed**. Для этого чистого профиля десять известных `israel-mot` failures были исключены по именам; они присутствуют в полном paired run и не объявляются исправленными или скрытыми.

RouteRecallAPI full suite: **537 passed, 1 skipped, 362 subtests passed** за 37.09 s. Код API не менялся.

RouteRecall iOS: `xcodebuild build-for-testing` завершился `TEST BUILD SUCCEEDED` на исходнике `d7678d4` с `.pbxproj` build number 18. Во время задачи в 23:36 CET появился commit `588dfc0` `release 1.0.8-2` и fast-forward `main` до `origin/versions/1.0.8-2`; `git show` подтверждает, что он меняет только четыре значения `CURRENT_PROJECT_VERSION` 17 → 18. Это не были мои Git-операции. Следовательно, собранный проект имел те же исходники и значения `.pbxproj`, что и текущий revision `588dfc0`. Полный XCTest был начат до пользовательского запрета запускать симуляторы и прерван сразу после него: `TEST EXECUTE INTERRUPTED`, exit 130. После остановки `simctl list devices booted` показал пустой список; повторных запусков не было. Поэтому iOS runtime regression, StoreKit hang analysis и gesture baseline comparison в Phase 5.7.7 имеют статус **UNVERIFIED**. Ранее подтверждённые 50 целевых iOS tests PASS из Phase 5.7.6 не заменяют полный прогон.

`git diff --check` и Python syntax compilation прошли. Синтаксические изменения в RouteRecall iOS/API не вносились.

## Production snapshot и hotfix

Read-only status snapshot снят 10.12.2026 около 23:34 CET:

- активный release: `20261209T003505CET-3033403`;
- последняя штатная pipeline service state: `failed`; она не публиковала новый release;
- ранее зафиксированная причина candidate consumer preflight: RouteRecall `/lines/search` запрос истёк по 15 s timeout; candidate cleanup завершился PASS;
- штатный cleanup в момент snapshot: inactive;
- `static-departures-api` и `routerecall-api`: Docker `running`, health `healthy`, restart count 0;
- прямой HTTP smoke к обоим API в этой проверке не выполнялся; контейнерный health не выдаётся за API smoke;
- свободно на `/`: `98,953,789,440` bytes;
- следующий `haltewecker-stop-data.timer`: 11.12.2026 00:35 CET; timer не менялся;
- RouteRecall geometry updater не работал. Его исторический failed state от 5 декабря был вызван штатной guard-ошибкой `Haltewecker pipeline is running`, не повреждением индекса;
- production code SHA остаётся прежним deployed revision; этот локальный HEAD не push/deployed;
- `HALTEWECKER_INCREMENTAL_PRODUCTION=0` не изменялся.

Разделять результаты: candidate preflight — **FAIL**; publication — **не состоялась**; active container health — **PASS**, прямой API smoke — **UNVERIFIED**. Успешная повторная production проверка hotfix и retry events отсутствует.

## Disk, temporary data и cleanup

Реальные GTFS acceptance в этой фазе не запускались: ZIP не загружались, production cache не читался тяжёлой обработкой, production-sized SQLite не создавалась. Provider-level SQLite fixtures внутри pytest `TemporaryDirectory` очищались в ходе тестов; их суммарный transient peak не измерялся.

Созданные нами временные объекты, удалённые после тестов:

| Абсолютный путь | Удалённое allocated space |
|---|---:|
| `/private/tmp/haltewecker-phase577-upaq2uzx` (venv, baseline/start checkouts, JUnit XML, Xcode derived data и прерванный xcresult) | 823,881,728 bytes |
| `/var/folders/82/ffbxbqm53nx07vmtl348fjj40000gn/T/ResultBundle_2026-10-12_23-30-0012.xcresult` | 28,672 bytes |
| `/var/folders/82/ffbxbqm53nx07vmtl348fjj40000gn/T/ResultBundle_2026-10-12_23-31-0012.xcresult` | 28,672 bytes |
| Пять `.pyc`, созданных `py_compile` в `scripts/__pycache__` и `services/__pycache__` HalteWecker | 630,784 bytes |
| **Всего подтверждённо удалено** | **824,569,856 bytes allocated** |

Логический размер удалённых объектов — 787,681,433 bytes. До удаления доступно на filesystem `/private/tmp`: 269,600,000 KiB; после — 270,400,000 KiB. Изменение доступных блоков всего filesystem нельзя приписать задаче целиком из-за параллельной системной активности. Все перечисленные точные пути после очистки проверены как отсутствующие. На VPS временных файлов этой задачи не создавалось.

Существующие ignored `.ruff_cache`, `__pycache__`, `.DS_Store` и `docs/data` в HalteWecker checkout не создавались этой задачей и оставлены нетронутыми. Во время задачи пользовательский RouteRecall `.pbxproj` diff был зафиксирован в его release commit `588dfc0`; я не изменял RouteRecall Git history или рабочие файлы.

## Решения

| Вопрос | Решение | Основание |
|---|---|---|
| Production consumer preflight hotfix | **NO-GO** | Candidate `/lines/search` preflight в последней проверенной сборке истёк по timeout; повторного PASS нет |
| RouteRecall iOS release | **NO-GO** | XCTest остановлен по инструкции пользователя; полный regression и старый клиентский matching не подтверждены |
| RouteRecall API deployment | **NO-GO / не требуется в этой фазе** | Изменений API нет; 537 тестов проходят, но старые iOS clients имеют agency-based limitation |
| Controlled full-mode deployment HalteWecker | **NO-GO** | Реальные годовые окна, full candidate ownership и production consumer preflight не прошли повторную сквозную acceptance |
| Следующая штатная Bootstrap build | **NO-GO до отдельного controlled deployment и полного baseline verification** | Новый catalog receipt/ownership path ещё не проверялся на real MVO components в опубликованном candidate |
| Production incremental staging | **NO-GO** | Не подтверждены все 40 окон, `transfers.txt.service_id` reuse semantics, полная ownership/Bootstrap совместимость |
| Geometry compatibility | **NO-GO для Austria reuse; runtime API path operator-neutral подтверждён кодом и тестами** | Production geometry evidence и real-feed stop/shape equality не обновлялись |
| Production incremental activation | **NO-GO** | `HALTEWECKER_INCREMENTAL_PRODUCTION=0`; staging и activation не выполнялись |

Отсутствие incremental reuse proof само по себе не должно блокировать обычную full-mode публикацию. В этой фазе full-mode readiness всё же NO-GO, потому что исправленные annual preparation и stop catalog ownership не прошли 40 real windows и полный release consumer candidate check.

Никакого push, deployment, production staging, таймеров, retention, rollback, active release, credentials, VRS proxy, SQLite, shapes или OSM эта задача не меняла.
