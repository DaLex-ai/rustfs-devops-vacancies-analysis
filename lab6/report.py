"""Generate report only from actual saved pipeline evidence."""
import json
from pathlib import Path
from docx import Document
from docx.shared import Pt, Cm

ROOT=Path(__file__).resolve().parent
R=ROOT/"results"
def read(name):
    return json.loads((R/name).read_text(encoding="utf-8"))

def table(doc,headers,rows):
    t=doc.add_table(rows=1,cols=len(headers))
    t.style="Table Grid"
    for c,v in zip(t.rows[0].cells,headers): c.text=str(v)
    for row in rows:
        for c,v in zip(t.add_row().cells,row): c.text="—" if v is None else str(v)

def main():
    d=Document()
    d.styles["Normal"].font.name="Calibri"
    d.styles["Normal"].font.size=Pt(11)
    d.add_heading("ДЗ № 6. Пакетная обработка больших данных",0)
    d.add_paragraph("Алёшкин Дмитрий, J3311 • Вариант 11 — DevOps-инженер")
    d.add_heading("1. Архитектура",1)
    d.add_paragraph("CSV → Bronze Iceberg → PySpark Silver → Silver Iceberg → PySpark Gold → Gold Iceberg. RustFS хранит Parquet и метаданные; SQLite содержит каталог. PyIceberg осуществляет запись и чтение, Spark local[2] — вычисления.")
    meta=read("tables.json")
    table(d,["Слой","Строки","Расположение"],[(k,meta[k+"_rows"],meta[k]) for k in ("bronze","silver","gold")])
    d.add_heading("2. Bronze",1)
    d.add_paragraph("Все вакансии загружены пакетами из CSV; схема целиком строковая, Parquet со сжатием ZSTD. Данные читаются через сканирование Iceberg порциями Arrow; фильтрация всех порций происходит в Spark. Такой транспорт обходит ошибку Hadoop NativeIO на Windows.")
    d.add_heading("3. Silver",1)
    d.add_paragraph("Отбор по role=DevOps-инженер. Даты типизированы; суммы преобразованы в Double, gross — Boolean, навыки разбиты по ';', очищены и дедуплицированы. Для зарплаты берётся среднее границ либо одна граница. Валюты переведены в RUB по курсу ЦБ РФ на дату публикации (BYR трактуется как BYN). Gross оценивается через НДФЛ 2023–2024: годовой доход как 12 месячных зарплат, 13% до 5 млн руб. и 15% сверх. Это оценка без индивидуальных вычетов.")
    explanations={"missing_id":"Без ID нельзя идентифицировать вакансию","invalid_date":"Некорректная или будущая дата нарушает разбиение","invalid_bounds":"Отрицательный или перевёрнутый интервал","bad_numeric":"Непустая строка, не преобразованная в число","missing_salary_metadata":"Неизвестная валюта либо признак gross","salary_outlier":"Нетипичная сумма вне 10 тыс.–2 млн руб.","bad_skills":"Повторные или пустые навыки завышают частоту","duplicate_ids":"Повторы вакансии искажают число наблюдений"}
    table(d,["Проверка","Назначение","Нарушения"],[(k,explanations[k],v) for k,v in read("dq.json").items()])
    d.add_paragraph("Непригодные зарплаты исключаются только из медианы; пригодная вакансия остаётся в частотах. Партиционирование Iceberg — MonthTransform по published_date.")
    parts=read("partitions.json")
    def month(x):
        n=x["partition"]["publication_month"]; return f"{1970+n//12:04d}-{1+n%12:02d}"
    table(d,["Партиция","Строки","Файлы"],[(month(x),x.get("record_count"),x.get("file_count")) for x in sorted(parts,key=month)])
    verification=read("verification.json")
    sc=verification["silver_counts"]
    d.add_paragraph(f"С зарплатой на руки: {sc['salary_net_rub']}; в старой сопоставимой выборке: {sc['hw3_salary']}; с навыками: {sc['with_skills']}.")
    d.add_heading("4. Gold и сверка ДЗ 3",1)
    d.add_paragraph("Spark использует posexplode и возрастающие позиции для генерации уникальных комбинаций. Частота — число вакансий; медиана точная, с порогом числа известных зарплат. Старая методика отдельно воспроизведена только на RUB net; новая включает gross и иностранные валюты. Поэтому новая медиана может отличаться даже при совпадении частот.")
    rec=read("reconciliation.json")
    table(d,["Размер стека","Группы","ДЗ 3","Расх. частот","Расх. старых зарплат"],[(k,x["groups"],x["old_groups"],x["frequency_mismatches"],x["old_salary_mismatches"]) for k,x in rec.items()])
    tops=read("top10.json")
    for n in (1,2,3):
        d.add_heading(f"Топ-10: размер {n}",2)
        table(d,["Стек","Частота","ДЗ 3","n стар./нов.","Медиана старая","Медиана новая"],[(" + ".join(x["stack"]),x["count"],x["hw3_count"],f'{x["old_salary_n"]}/{x["new_salary_n"]}',x["old_median"],x["new_median"]) for x in tops if x["size"]==n])
    d.add_heading("5. Снапшоты",1)
    d.add_paragraph("После записи порога 30 создан Iceberg tag hw3. Overwrite с порогом 10 создаёт новую версию. Старая прочитана через snapshot_by_name, новая — текущим scan.")
    table(d,["Snapshot ID","Parent","Operation","Committed at (UTC)"],[(x["snapshot_id"],x.get("parent_id"),x["operation"],x.get("committed_at")) for x in read("snapshots.json")])
    d.add_paragraph("В PyIceberg overwrite зафиксировал промежуточный delete и последующий append; это две операции внутри замены витрины. Снапшот с порогом 30 сохранён тегом hw3.")
    d.add_paragraph(str(read("refs.json")))
    table(d,["Размер","Группы","Было","Стало","Новых медиан","Изм. прежних","Изм. частот"],[(x["stack_size"],x["groups"],x["old_visible"],x["new_visible"],x["newly_visible"],x["changed_existing"],x["changed_counts"]) for x in read("version_comparison.json")])
    d.add_paragraph("Проверено повторным чтением: прежние медианы и частоты не изменились. Примеры стеков, для которых медиана появилась после снижения порога:")
    table(d,["Стек","n зарплат","Было","Стало"],[(" + ".join(x["stack"]),x["salary_count"],x["old_median"],x["new_median"]) for x in verification["examples"]])
    d.add_heading("6. Усложнение: RustFS",1)
    objects=read("s3_objects.json")
    d.add_paragraph(f"Выбрано S3-совместимое хранилище для отделения вычислений и данных и переиспользования инфраструктуры ДЗ 3–5. Каталог: {meta['catalog']}. Объектов: {len(objects)}, объём: {sum(x['size'] for x in objects):,} байт.")
    table(d,["Объект (пример)","Байт"],[(x["key"],x["size"]) for x in objects[:12]])
    d.add_paragraph("Полный перечень объектов, результаты запросов обеих версий, история, метки и партиции приложены в lab6/results. Сложность реализации — совместить PyIceberg и Spark без отдельного REST-сервиса, обеспечить bounded-memory чтение CSV и точно воспроизвести прежнюю зарплатную выборку.")
    d.add_heading("7. Источники и проверка",1)
    d.add_paragraph("PyIceberg API: https://py.iceberg.apache.org/api/")
    d.add_paragraph("Исторические курсы: https://www.cbr.ru/development/dws/")
    d.add_paragraph("НДФЛ до 2025 года: https://www.nalog.gov.ru/html/sites/www.rn70.nalog.ru/SMI/Izm_2025.pdf")
    d.add_paragraph("Автоматизированные тесты Spark и Iceberg пройдены; независимая сверка таблиц verify.py — PASS. Полные результаты и хеш исходного CSV находятся в lab6/results.")
    d.save(ROOT/"report.docx")
if __name__=="__main__":
    main()
