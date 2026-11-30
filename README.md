# Аналіз вечірнього електроспоживання у Spark

Проєкт порівнює вечірнє споживання домогосподарств із тарифами Std і ToU.
Конвеєр: перевірка вимірювань → добові профілі → місячні профілі → порівняння тарифних груп. Основні обчислення містять три shuffle.
Вечірній інтервал — 17:00–21:00 UTC/GMT. До місячного порівняння допускаються домогосподарства з щонайменше 20 валідними днями.

## Вимоги
- Docker Desktop з підтримкою Docker Compose та Linux-контейнерів.
- Python 3.11 або новіший на основній системі.
- Достатньо пам’яті для контейнерів: ліміт Spark — 8 GiB, History Server — 1 GiB.
- Вільне місце для вхідних даних, проміжних Parquet і журналів запусків.

Spark 4.0.1 працює всередині Docker. Окремо встановлювати Spark або PySpark на Windows не потрібно.
Перед першим запуском завантажити образи:

```cmd
docker compose pull
```

Для демонстрації без інтернету образи та вибірка мають уже бути на комп’ютері.

## Дані

Джерело: [SmartMeter Energy Consumption Data in London Households](https://data.london.gov.uk/dataset/smartmeter-energy-consumption-data-in-london-households-vqm0d).
Ліцензія: Creative Commons Attribution; UK Power Networks.

Повний робочий вхід `smartmeter_parts_3gib.csv`:
- 3 222 105 449 байтів;
- 63 334 814 записів без заголовка;
- SHA-256: `ca644c55ddd1a176a725b57fb15ec3af5a5f7df5f5705e36aa7d3137c3df50b8`.

Це підмножина оригінального набору даних. Повний робочий CSV зберігається окремо від здаваного проєкту.
Демонстраційна вибірка: `data/demo/measurements.csv`, 482 697 записів, по 8 домогосподарств кожного тарифу.

## Основні команди

### Демонстрація на готовій вибірці

```cmd
python run_file.py history
docker compose run --rm --no-deps --service-ports spark --mode demo --partitions 4
```

Підготовка повного CSV для цього запуску не потрібна.
Очікуваний результат для наданої вибірки: 10 057 добових профілів, 338 місячних профілів та 48 групових результатів. У зафіксованому запуску обробка разом із діагностикою тривала приблизно 1,1 хвилини; час залежить від комп’ютера.

### Підготовка повного входу

Вказати шлях до наявного CSV:

```cmd
python run_file.py prepare --input "C:\data\smartmeter_parts_3gib.csv"
```

Команда підраховує записи, обчислює SHA-256 та створює manifest. Вона не завантажує й не змінює CSV.
Повторна перевірка контрольної суми:

```cmd
python run_file.py verify
```

### Повний запуск

```cmd
python run_file.py full --partitions 32
```

Очікуваний результат для зазначеного входу: 1 319 655 добових профілів, 44 526 місячних профілів та 54 групові результати.

### Експеримент: 32 проти 128 shuffle-розділів

```cmd
python run_file.py experiment
```

Виконуються два прогрівальні запуски та шість вимірюваних: по три на кожний варіант. Зберігаються всі вимірювання, медіани й перевірка узгодженості групових результатів.

### Перегляд журналів і зупинка

```cmd
python run_file.py history
python run_file.py stop
```

- Spark UI під час запуску: http://localhost:4040
- History Server для завершених запусків: http://localhost:18080

History Server показує плани, задачі та метрики. Конкретні аналітичні значення доступні у `groups.csv` і результатах Parquet.

## Додаткові команди

Замінити значення RUN_ID назвою папки потрібного завершеного повного запуску:

```cmd
set RUN_ID=назва_папки_запуску
```

Експорт п’яти домогосподарств кожного тарифу за січень 2013 року:

```cmd
docker compose run --rm --no-deps --entrypoint /opt/spark/bin/spark-submit spark --master local[4] /project/report_launch.py top --run-dir /evidence/runs/%RUN_ID% --month 2013-01 --top 5
```

Результат: `households_2013-01_top5.csv` у папці запуску. Ранжування — за часткою днів із переважно вечірнім споживанням, потім за середньою вечірньою часткою.
Створення демонстраційної вибірки з повного входу:

```cmd
set DATA_DIR=C:\data
if not exist data\demo mkdir data\demo
docker compose run --rm --no-deps --volume "%cd%\data\demo:/demo" --entrypoint /opt/spark/bin/spark-submit spark --master local[4] /project/report_launch.py demo --run-dir /evidence/runs/%RUN_ID% --input-root /input --output /demo --month 2013-01 --per-tariff 8 --seed 20261118
```

`DATA_DIR` має вказувати на папку з CSV, використаним у вибраному запуску. Скрипт зберігає всі доступні вимірювання відібраних домогосподарств і відмовляється перезаписувати наявну вибірку.

## Файли проєкту

| Файл | Призначення |
|---|---|
| `docker-compose.yml` | Образи, ресурси, монтування папок, Spark і History Server. |
| `run_file.py` | Основні команди: підготовка, перевірка, запуск, експеримент, History Server. |
| `data_prep.py` | Підрахунок записів, контрольні суми та manifest входу. |
| `execute.py` | Запуск Spark усередині контейнера, збереження журналу й отримання метрик. |
| `pipeline.py` | Основний конвеєр P0–P3, експорт результатів і діагностика. |
| `event_metrics.py` | Обробка Spark event logs, таблиці задач, stage-ів і фаз. |
| `report_launch.py` | Експорт top-N домогосподарств і створення демовибірки. |
| `local_settings.json` | Локальний шлях до повного входу; створюється командою `prepare`. |

## Папки та результати

- `data/full_manifest.json` — опис і контрольна сума повного входу.
- `data/smartmeter_parts_3gib.selection.json` — опис відбору робочого набору.
- `data/demo/` — демонстраційний CSV та його manifest.
- `evidence/events/` — журнали подій для History Server.
- `evidence/runs/<RUN_ID>/` — результати окремого запуску:
  - `groups.csv` — готова таблиця порівняння тарифних груп;
  - `results/monthly/`, `results/groups/` — результати P2 і P3 у Parquet;
  - `work/validated/`, `work/daily/` — проміжні результати P0 і P1;
  - `quality.json`, `rejected_rows/` — якість даних і відхилені рядки;
  - `key_distributions.json` — розподіли ключів;
  - `plans/`, `sql_plans.json` — фізичні плани;
  - `metrics.json`, `phase_map.csv`, `stages.csv`, `tasks_all.csv` — вимірювання;
  - `run.json`, `environment.json`, `spark_properties.json`, `console.log` — параметри та журнал запуску.
- `evidence/runs/experiment-*/` — протокол, `all_runs.csv`, `all_runs.json` і підсумковий `comparison.json`.

В експериментальних запусках розширена діагностика вимкнена, а папка `work/` після успішного виконання видаляється. 
Групові результати, метрики та журнали подій зберігаються.