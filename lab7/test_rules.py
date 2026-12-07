from rules import classify

def test_grade():
    assert classify("Senior DevOps", "") == ("senior", "не указано")
    assert classify("Младший инженер", "")[0] == "junior"
    assert classify("DevOps", "Ищем мидла")[0] == "middle"
    assert classify("DevOps", "Linux Kubernetes")[0] == "unknown"

def test_format():
    assert classify("DevOps", "Работа удалённая")[1] == "удалённо"
    assert classify("DevOps", "Гибридный формат, офис")[1] == "гибрид"
    assert classify("DevOps", "Работа в офисе")[1] == "офис"
