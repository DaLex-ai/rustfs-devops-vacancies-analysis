import re
import time

def classify(name, description):
    text = name.lower() + " " + description.lower()
    grade = "unknown"
    for label, pattern in [
        ("lead", r"\b(?:lead|teamlead|тимлид\w*|ведущ\w*|руководител\w*)\b"),
        ("senior", r"\b(?:senior|сеньор\w*|старш\w*)\b"),
        ("middle", r"\b(?:middle|мидл\w*|средн\w+\s+уровн\w*)\b"),
        ("junior", r"\b(?:junior|джун\w*|младш\w*|начинающ\w*|стаж[её]р\w*)\b"),
    ]:
        if re.search(pattern, name.lower()):
            grade = label
            break
    if grade == "unknown":
        for label, pattern in [
            ("lead", r"\b(?:lead|тимлид\w*|ведущ\w*)\b"),
            ("senior", r"\b(?:senior|сеньор\w*|старш\w*)\b"),
            ("middle", r"\b(?:middle|мидл\w*)\b"),
            ("junior", r"\b(?:junior|джун\w*|младш\w*|стаж[её]р\w*)\b"),
        ]:
            if re.search(pattern, text):
                grade = label
                break
    fmt = "не указано"
    for label, pattern in [
        ("гибрид", r"\b(?:гибрид\w*|hybrid)\b"),
        ("удалённо", r"\b(?:удал[её]н\w*|remote|дистанцион\w*)\b"),
        ("офис", r"\b(?:офис\w*|on-site|onsite)\b"),
    ]:
        if re.search(pattern, text):
            fmt = label
            break
    return grade, fmt

def infer(name, description):
    time.sleep(1.5)
    return classify(name, description)
