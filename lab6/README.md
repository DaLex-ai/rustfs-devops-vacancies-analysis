# ДЗ 6 — Lakehouse (DevOps, вариант 11)

Данные: исходный CSV из ДЗ 3 (229 388 строк). RustFS хранит Iceberg data/metadata, SQLite — каталог. PyIceberg выполняет чтение и запись таблиц; Spark 4.0.1 (local[2]) выполняет преобразования, комбинации и точные медианы. Данные передаются из Iceberg в Spark порциями Arrow. Это обходит несовместимость локального Hadoop NativeIO на Windows; фильтрация всех порций выполняется в Spark.

## Запуск (PowerShell)
```powershell
cd C:\rustfs-lab\devops-hw-lab6
docker compose -f C:\rustfs-lab\compose.yaml up -d
py -3.11 -m venv .venv
.\.venv\Scripts\python -m pip install -r lab6\requirements.txt
.\.venv\Scripts\python -m pytest lab6 -q
.\.venv\Scripts\python -u lab6\pipeline.py
.\.venv\Scripts\python lab6\verify.py
.\.venv\Scripts\python lab6\report.py
```
Java 21; исходный CSV по умолчанию C:\rustfs-lab\dataset\vacancies.csv. Переменные VACANCIES_CSV, ICEBERG_CATALOG, ICEBERG_NAMESPACE, ICEBERG_BUCKET, S3_ENDPOINT, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY позволяют изменить конфигурацию. Ключи по умолчанию читаются из локального compose.yaml, не выводятся в отчёт. Новый полный запуск с сохранением прежних данных: задайте новое ICEBERG_NAMESPACE. Не удаляйте снапшоты.

## Методика
* Сегмент — точное совпадение role после trim. Навыки через ;, trim, удаление пустых и дубликатов, сортировка.
* Зарплата — середина интервала либо единственная граница. RUB/RUR напрямую; USD/EUR/BYR — официальный курс Банка России на дату публикации, BYR интерпретирован как актуальный BYN для 2023–2024. Курс переносится с последней доступной даты. Исходные ставки сохраняются в results/exchange_rates.csv.
* Для gross=true применяется приближённый НДФЛ резидента 2023–2024, 13% до 5 млн руб. годового дохода, 15% выше; годовой доход оценивается как 12 месячных зарплат. Индивидуальные вычеты и прочие доходы неизвестны.
* Некорректные зарплаты становятся null; вакансия сохраняется, если идентификатор и дата корректны. Проверки качества отдельно подсчитывают нарушения.
* Сверка выполняется по всем стекам и отдельно на старой зарплатной выборке (RUB net only). Топ-10 по числу вакансий, при равенстве — лексикографически.
* Витрина threshold=30 получает настоящий Iceberg tag hw3, затем overwrite threshold=10. Порог применяется к числу известных зарплат, не ко всем вакансиям.
* В results — фактические топы, проверки, партиции, снапшоты, refs, объекты RustFS, чтение двух версий и сверка.

## Источники
- PyIceberg API: https://py.iceberg.apache.org/api/ (snapshot tags, scans, append/overwrite).
- Банк России: https://www.cbr.ru/development/dws/ (исторические курсы).
- Ставки НДФЛ до 2025 г.: https://www.nalog.gov.ru/html/sites/www.rn70.nalog.ru/SMI/Izm_2025.pdf
