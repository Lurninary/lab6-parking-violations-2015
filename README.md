# ЛР6 — Parking_Violations_2015, вариант 3

Стенд запускает настоящий kind/Kubernetes, Spark Operator 2.1.0, Flink Operator 1.10.0, KEDA 2.16.0, Spark 3.5.3, Kafka-совместимый Redpanda, Redis, ONNX-сервис, Prometheus и Grafana. Это локальный учебный кластер с одним control-plane, не облачная инфраструктура с независимыми узлами.

## Запуск

Docker Desktop, Linux containers, 6 ГБ памяти Docker и запас диска для образов. Из данной папки:

```powershell
docker compose up --build -d
docker compose logs -f kubernetes
```

После строки `## METRICS ##` и появления `/work/reports/complete`:

```powershell
docker compose cp kubernetes:/work/reports/. ./reports
docker compose cp kubernetes:/work/kubernetes/. ./kubernetes
python -m unittest discover -s tests -v
```

В Grafana: http://localhost:3063/d/lab6
Prometheus: http://localhost:9063/alerts

Baseline и dynamic allocation обрабатывают один fixture с одинаковыми контрольными суммами. Измеряется количество активных executor по секундам и длительность driver. Условный тариф 0.04 USD/vCPU-hour — явное учебное допущение, не цена конкретного облака. Начальные сетевые загрузки не включаются в стоимость Spark job. Долгосрочное SLA и работу spot-инстансов desktop-опыт не доказывает.

DVC выполняется в отдельном контейнере с `--no-scm`; никакие Git add/commit/push или публикация в registry не выполняются. CI-файл в cicd — локальная конфигурация для ревью, удалённый workflow не активирован. Delta Lake действительно записывает две версии и проверяет чтение старого состояния.

## Очистка только этого стенда

```powershell
docker compose run --rm --no-deps kubernetes kind delete cluster --name lab6-parking
docker compose down -v --remove-orphans
```

Исходные CSV, сохранённые reports и блокнот не удаляются. Общая очистка Docker-кеша не требуется. После независимого повторного прогона результаты могут отличаться; пороги принимаются только по фактическим измерениям. GPU, YARN, spot и Cluster Autoscaler здесь представлены конфигурационными профилями; GPU-манифест проверен client dry-run, NVIDIA-запуск не выполнялся. Для реального GPU-прогона требуется совместимый образ с RAPIDS JAR.

Read-only Kubernetes UI стенда: http://localhost:8563. Это собственное учебное представление реального kubectl/API-состояния, не стандартный Kubernetes Dashboard.

## Содержимое репозитория

- Jupyter-блокнот — отчёт с выполненными расчётами и графиками.
- `app/`, Dockerfile и Compose — исходники и запуск стенда.
- `tests/` — проверки сохранённых результатов.
- `data/events.jsonl` — небольшая контрольная выборка Parking Violations FY2015; полный CSV не включён.
- `reports/` — необходимые таблицы, метрики и иллюстрации; логи и временные состояния исключены.

Для просмотра блокнота открыть его из каталога данного репозитория. При запуске из другого каталога указать `ROOT`.
- `charts/` — закреплённые Helm-пакеты Operators для воспроизводимого развёртывания.
- `kubernetes/`, `monitoring/`, `cicd/` — конфигурации инфраструктуры, мониторинга и локальный шаблон CI.
