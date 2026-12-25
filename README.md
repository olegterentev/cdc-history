# Практическая работа №2 · Справочник счетов

**[Отчёт](отчет.md)** · [Схема draw.io](architecture.drawio) · [Схема PNG](architecture.png) · [История счетов](results/history.csv)

Вариант 1. Как узнать владельца счёта на 1 марта, если с тех пор владелец и статус изменились? Потребитель читает WAL PostgreSQL, сохраняет события в Iceberg и строит таблицу SCD Type 2. Счета и имена учебные.

## Проверить уже полученный результат

В корне проекта выполните команду с Python 3.11 или новее. Для проверки CSV дополнительные пакеты не нужны.

```powershell
python verify.py
```

Скрипт сравнит 24 среза [событий](results/events.csv) и [версий](results/history.csv). [Вывод локального эксперимента](results/local.txt) содержит также повторное чтение пакета.

## Повторить на Windows

Локальный прогон выполнен с Python 3.13 и PostgreSQL 17.12. Понадобятся утилиты `initdb.exe`, `postgres.exe`, `pg_ctl.exe` и библиотека `pgoutput.dll` в дистрибутиве PostgreSQL. Скрипт создаёт временную учебную базу, без подключения к существующим базам.

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
$pgBin = 'C:\Program Files\PostgreSQL\17\bin'
.\.venv\Scripts\python.exe run_local.py $pgBin
python verify.py
```

Если PostgreSQL не установлен, ниже способ получить использованную для теста сборку через npm. Подставьте этот путь вместо стандартного `$pgBin` в командах выше.

```powershell
npm.cmd install --prefix .\work\pg --ignore-scripts --no-audit --no-fund @embedded-postgres/windows-x64@17.12.0-beta.19
$pgBin = Resolve-Path '.\work\pg\node_modules\@embedded-postgres\windows-x64\native\bin'
```

У каждого запуска `run_local.py` своя папка `work/iceberg-…` с каталогом SQLite, файлами Parquet и снимками. Учебная база живёт только до завершения двух запусков обработчика. Новая демонстрация обновит CSV в `results/`. Позиции WAL и время фиксации удаления могут отличаться от сохранённого примера.

## Запуск в Docker

Стенд проверен на Linux в [GitHub Actions](https://github.com/olegterentev/cdc-history/actions/runs/51807422008). [Первый запуск](results/docker/first.txt) обработал восемь событий. [Повторный запуск](results/docker/repeat.txt) на тех же томах не изменил CSV. В обеих проверках совпали все 24 среза. [Вывод docker ps](results/docker/ps.txt) и [результаты проверки](results/docker/check.txt) сохранены вместе с выгрузками.

```powershell
python prepare.py
docker compose config --quiet
docker compose run --build --rm job
docker ps
python verify.py work/docker-output
docker compose run --rm job
docker compose stop
```

`prepare.py` один раз генерирует случайный пароль в локальном `.env`. Порт базы наружу не публикуется. Сервис `job` запускает PostgreSQL как зависимость и ждёт его готовности. Повторный запуск на тех же томах проверяет, что уже обработанные транзакции не добавляются заново. Для нового эксперимента используйте отдельное имя проекта Compose. Храните `.env` вместе с локальными томами и не публикуйте его.

## Файлы

- [Настройка источника](sql/source.sql), [первая транзакция](sql/open.sql), [изменения](sql/changes.sql).
- [Разбор pgoutput v1](cdc.py) для фиксированной схемы и неизменяемого первичного ключа. Неподдерживаемые сообщения прерывают обработку до подтверждения.
- [Загрузка и проверки](pipeline.py), [интервалы SCD Type 2](sql/history.sql), [получение среза](sql/as_of.sql).
- [Первоначальное условие](https://github.com/m1705161/p2/blob/main/задание.md).
