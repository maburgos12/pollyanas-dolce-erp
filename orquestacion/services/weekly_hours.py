"""Ground a local model's weekly-hours interpretation in the sender's text."""
import re
from itertools import product

from unidecode import unidecode

WEEKDAYS = ('lunes', 'martes', 'miercoles', 'jueves', 'viernes', 'sabado', 'domingo')
DAY = re.compile(r'\b(' + '|'.join(WEEKDAYS) + r'|sabados|domingos)\b')
ALL = re.compile(r'\b(?:todos los dias|cada dia|a diario|toda la semana)\b')
WORKWEEK = re.compile(r'\bentre semana\b')
WEEKEND = re.compile(r'\bfines? de semana\b')
DATED = re.compile(r'\b(?:hoy|(?<!de la )manana|esta semana|este mes|proxim[oa]|temporal)\b'
                   r'|\b20\d{2}\b|\b\d{1,2}/\d{1,2}\b'
                   r'|\b\d{1,2} de (?:enero|febrero|marzo|abril|mayo|junio|julio|agosto|septiembre|octubre|noviembre|diciembre)\b'
                   r'|\b(?:del|el) (?:dia )?\d{1,2}(?![\d:])')
CLOCK = re.compile(r'(?<![\w:])(\d{1,2})(?::([0-5]\d))?'
                   r'(?:\s*([ap])\.?\s*m\.?|\s+de la (manana|tarde|noche))?(?![\w:])')
CLOSED = re.compile(r'\b(?:cerrad[oa]s?|cierre total|descansa)\b')
UNSUPPORTED = re.compile(r'\b(?:no|quizas|tal vez|posiblemente|feriados?|festivos?|dias habiles|solo esta vez|todas las sucursales)\b')


def normalized(text):
    return ' '.join(unidecode(text).casefold().split())


def weekly_candidate(text):
    text = normalized(text)
    return not DATED.search(text) and bool(
        ALL.search(text) or WORKWEEK.search(text) or WEEKEND.search(text)
        or len(DAY.findall(text)) >= 2
        or re.search(r'\b(?:cada|los) ' + DAY.pattern, text)
        or re.search(r'\b(?:sabados|domingos)\b', text)
    )


def validate_reply(text, result):
    source = normalized(text)
    if not isinstance(result, dict) or set(result) != {'branch', 'groups'}:
        raise ValueError('invalid_output')
    branch, groups = result['branch'], result['groups']
    if branch is None and groups == []:
        return
    if (not isinstance(branch, str) or not 1 <= len(branch.strip()) <= 80
            or not re.search(rf'(?<!\w){re.escape(normalized(branch))}(?!\w)', source)
            or not isinstance(groups, list) or not 1 <= len(groups) <= 7):
        raise ValueError('invalid_output')
    for group in groups:
        if (not isinstance(group, dict) or set(group) != {'days', 'clause'}
                or any(not isinstance(s, str) or not 1 <= len(s.strip()) <= 240 for s in group.values())):
            raise ValueError('invalid_output')
        source_span(source, normalized(group['clause']), normalized(group['days']))


def day_set(text):
    if ALL.search(text):
        return set(range(7))
    if WORKWEEK.search(text):
        return set(range(5))
    if WEEKEND.search(text):
        return {5, 6}
    found = list(DAY.finditer(text))
    indexes = [WEEKDAYS.index(m[1] if m[1] in WEEKDAYS else m[1][:-1]) for m in found]
    result = set(indexes)
    for first, second, start, end in zip(found, found[1:], indexes, indexes[1:]):
        if text[first.end():second.start()].strip() in {'a', 'al', 'hasta'}:
            result.update(range(start, end + 1) if start <= end else (*range(start, 7), *range(end + 1)))
    return result


def clock_options(match):
    raw, minute, meridiem, part = match.groups()
    hour = int(raw)
    minute = int(minute or 0)
    if hour > 23 or ((meridiem or part) and not 1 <= hour <= 12):
        return ()
    if meridiem or part:
        pm = meridiem == 'p' if meridiem else part != 'manana'
        return (hour % 12 * 60 + (720 if pm else 0) + minute,)
    if hour == 0 or hour > 12 or raw.startswith('0'):
        return (hour * 60 + minute,)
    morning = hour % 12 * 60 + minute
    return morning, morning + 720


def window_from_clause(clause):
    clocks = list(CLOCK.finditer(clause))
    if CLOSED.search(clause):
        if not clocks:
            return {'closed_all_day': True, 'time_windows': []}
        raise ValueError('El mismo bloque indica cierre total y horas de atención.')
    if len(clocks) != 2:
        raise ValueError('Indica una apertura y un cierre para cada bloque semanal.')
    options = [(start, end) for start, end in product(*(clock_options(m) for m in clocks)) if start < end]
    if len(options) != 1:
        raise ValueError('Aclara solo las horas ambiguas con a. m. o p. m., o en formato de 24 horas.')
    start, end = options[0]
    return {'closed_all_day': False, 'time_windows': [
        {'open': f'{start // 60:02d}:{start % 60:02d}', 'close': f'{end // 60:02d}:{end % 60:02d}'},
    ]}


def source_span(source, clause, label):
    clauses = list(re.finditer(rf'(?<!\w){re.escape(clause)}(?!\w)', source))
    labels = list(re.finditer(rf'(?<!\w){re.escape(label)}(?!\w)', source))
    direct = [(c.start(), c.end()) for c in clauses
              if any(c.start() <= d.start() and d.end() <= c.end() for d in labels)]
    if len(direct) == 1:
        return direct[0]
    if not direct:
        # Match complete source clock tokens even if the model omits connecting words.
        clocks = list(CLOCK.finditer(source))
        pair = [m.groups() for m in CLOCK.finditer(clause)]
        if len(pair) == 2 and not CLOSED.search(clause):
            anchors = [(first.start(), last.end()) for first, last in zip(clocks, clocks[1:])
                       if [first.groups(), last.groups()] == pair]
        elif not pair and CLOSED.search(clause):
            anchors = [m.span() for m in CLOSED.finditer(source)]
        else:
            anchors = []
        candidates = set()
        for (left, right), day in product(anchors, labels):
            start, end = min(left, day.start()), max(right, day.end())
            span = source[start:end]
            if (day_set(span) == day_set(label)
                    and [m.groups() for m in CLOCK.finditer(span)] == pair
                    and bool(CLOSED.search(span)) == bool(CLOSED.search(clause))):
                candidates.add((start, end))
        if len(candidates) == 1:
            return candidates.pop()
    raise ValueError('invalid_output')


def compile_reply(text, result):
    validate_reply(text, result)
    source = normalized(text)
    if not result['branch'] or not weekly_candidate(text) or UNSUPPORTED.search(source) or source.endswith('?'):
        raise ValueError('Confirma qué días se repiten cada semana y en cuál sucursal.')
    spans, exceptions, default, covered = [], [], None, set()
    for group in result['groups']:
        clause, label = (normalized(group[key]) for key in ('clause', 'days'))
        start, end = source_span(source, clause, label)
        if any(start < right and left < end for left, right in spans):
            raise ValueError('No pude distinguir los bloques semanales del mensaje.')
        spans.append((start, end))
        if any(clock.start() < end and start < clock.end()
               and not (start <= clock.start() and clock.end() <= end)
               for clock in CLOCK.finditer(source)):
            raise ValueError('No pude confirmar el indicador de a. m. o p. m. de una hora.')
        clause = source[start:end]
        days = day_set(label)
        if not days or days != day_set(clause) or set(DAY.findall(label)) != set(DAY.findall(clause)):
            raise ValueError('No pude confirmar los días de uno de los bloques semanales.')
        window = window_from_clause(clause)
        if ALL.search(label):
            if default:
                raise ValueError('Hay más de un horario general para la misma semana.')
            default = window
        else:
            if covered.intersection(days):
                raise ValueError('Hay horarios que se superponen en los mismos días.')
            covered.update(days)
            exceptions.append((sorted(days), window))
    remaining = ''.join(' ' if any(left <= index < right for left, right in spans) else char
                        for index, char in enumerate(source))
    if CLOCK.search(remaining) or CLOSED.search(remaining) or day_set(remaining):
        raise ValueError('Quedaron días u horas del mensaje sin interpretar.')
    base_days = sorted(set(range(7)) - covered)
    return [(base_days, default), *exceptions] if default and base_days else exceptions
