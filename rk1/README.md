# РК1: физический план и стадии Spark

Ветка rk-1 основана на lab-6. Использована существующая hw6.silver в Iceberg и ветка пар из lab6/pipeline.py.

## Запуск (PowerShell)

```powershell
cd C:\rustfs-lab
docker compose up -d rustfs
cd devops-hw-lab6
.\.venv\Scripts\python.exe -m pip install jupyterlab nbclient
.\.venv\Scripts\python.exe -m jupyterlab
```

Открыть rk1/rk1_spark_pairs.ipynb. Выбрать Python из .venv и выполнить Run All в новом ядре. Первая ячейка автоматически находит установленную JDK на Windows, настраивает JAVA_HOME и выводит локальный адрес Spark UI (обычно http://127.0.0.1:4040); Job ID — после toArrow. В Spark UI Jobs открыть соответствующий Job, раскрыть DAG Visualization.

В VS Code: открыть корень проекта, выбрать интерпретатор .venv/Scripts/python.exe и ядро ноутбука, запустить все ячейки. Если расширения Python/Jupyter отсутствуют, воспользоваться JupyterLab.

## Автоматическая проверка

```powershell
.\.venv\Scripts\python.exe rk1\run_check.py
```

Запускает весь ноутбук в отдельном ядре и сохраняет фактические выводы. После завершения ядро закрывается, поэтому для записи нужен интерактивный запуск.

## Артефакты

- physical_plan.txt — полный вывод explain(formatted).
- stages.svg — диаграмма стадий по данным Spark UI.
- spark_job.html — исходный HTML страницы Job (без статических ресурсов Spark; для интерактивного вида нужен работающий UI).
- spark_metrics.json — ответы Spark UI API по Job и Stages.
- summary.json — параметры, результаты и сверка.

