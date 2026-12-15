"""Conservative text rules; an ambiguous signal is not a definite grade."""
import re

MODEL_NAME = "regex-morph-v2"
DELAY_SECONDS = 1.0


def normalize(text):
    return (text or "").casefold().replace("ё", "е")


GRADE = {
    "lead": r"team[ -]?lead|tech[ -]?lead|lead|тимлид\w*|техлид\w*|лид(?!ер)\w*|ведущ\w*|руководител\w*\s+команд\w*",
    "senior": r"senior|sr\.?|сеньор\w*|синьор\w*|старш\w*",
    "middle": r"middle|mid\.?|мидл\w*|миддл\w*|средн\w+\s+уровн\w*",
    "junior": r"junior|jr\.?|джун\w*|младш\w*|начинающ\w*",
}
ROLE = r"(?:[a-zа-я0-9+.#-]+[ -]+){0,3}(?:разработчик\w*|программист\w*|инженер\w*|специалист\w*|developer\w*|engineer\w*)"
HIRING = r"(?:ищем|ищет|требуется|требуются|приглашаем|нанимаем|нужен|нужна|нужны|looking for|hiring|we need)\s+"


def grade_hits(text):
    return {grade for grade, pattern in GRADE.items() if re.search(rf"(?<!\w)(?:{pattern})(?!\w)", text)}


def classify_grade(name, description):
    title = normalize(name)
    hits = grade_hits(title)
    if hits:
        return next(iter(hits)) if len(hits) == 1 else "unknown"
    # Only interpret role/grade declarations or explicit recruitment statements;
    # references to colleagues, mentoring and growth are not the vacancy grade.
    body = normalize(description)
    hits = set()
    for clause in re.split(r"[.!?;\n]+|(?<=\s)•", body):
        if re.search(r"\b(?:не\s+(?:ищем|требуется|нужен)|взаимодейств\w*|ментор\w*|наставник\w*|рост\w*|обучен\w*|под\s+руководством|в\s+команде\s+есть)\b", clause):
            continue
        for grade, pattern in GRADE.items():
            token = rf"(?<!\w)(?:{pattern})(?!\w)"
            if re.search(rf"\b{HIRING}(?:\w+[ -]+){{0,3}}{token}", clause) or re.search(rf"\b(?:грейд|уровень|grade|level)\s*[:–—-]?\s*{token}", clause) or re.match(rf"\s*{token}[ /-]+{ROLE}", clause):
                hits.add(grade)
    return next(iter(hits)) if len(hits) == 1 else "unknown"


FORMAT = {
    "гибрид": r"\b(?:гибридн\w*\s+(?:формат\w*|график\w*|режим\w*|работ\w*|занятост\w*)|гибрид(?!\w)|hybrid(?:\s+(?:work|schedule|format|mode))?|частичн\w*\s+удаленн\w*|офис\s*(?:и|/)\s*удаленн\w*)\b",
    "удалённо": r"\b(?:удаленно|удаленк\w*|удаленн\w*\s+(?:работ\w*|формат\w*|режим\w*|график\w*|занятост\w*)|дистанционн\w*\s+(?:работ\w*|формат\w*|режим\w*)|remote(?:ly)?|(?:работ\w*|работать)\s+из\s+дома|работ\w*\s+на\s+дому)\b",
    "офис": r"\b(?:работ\w*\s+(?:только\s+)?в\s+офис\w*|офисн\w*\s+(?:формат\w*|работ\w*|режим\w*|график\w*)|(?:в\s+)?офис\w*|on[ -]?site|очно)\b",
}
NEG_BEFORE = re.compile(r"(?:\bне\s+(?:предусмотрен\w*\s+|возможн\w*\s+|предлага\w*\s+|допуска\w*\s+)?|\bбез\s+|\bникакой\s+)$")
NEG_AFTER = re.compile(r"^\s*(?:[—–:-]\s*)?(?:не\s+(?:предусмотрен\w*|возмож\w*|допуска\w*|предлага\w*|рассматрива\w*|доступ\w*)|невозмож\w*|исключен\w*|отсутству\w*)\b")


def classify_work_format(description):
    text = normalize(description)
    hits = set()
    for clause in re.split(r"[.!?;\n]+|(?<=\s)•", text):
        for fmt, pattern in FORMAT.items():
            for match in re.finditer(pattern, clause):
                before, after = clause[:match.start()], clause[match.end():]
                if NEG_BEFORE.search(before) or NEG_AFTER.search(after):
                    continue
                if fmt == "офис" and re.search(r"\b(?:головн\w*|центральн\w*|зарубежн\w*|клиентск\w*)\s+$", before):
                    continue
                if fmt == "удалённо" and re.search(r"^\s+(?:доступ\w*|сервер\w*|управлен\w*|команд\w*)\b", after):
                    continue
                hits.add(fmt)
    # A directly stated hybrid schedule takes priority. An explicit remote
    # option is more informative than a generic mention of an office address.
    return next((fmt for fmt in ("гибрид", "удалённо", "офис") if fmt in hits), "не указано")
