"""Conservative text grammar: consume the whole instruction or ask for clarification."""
import re
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from core.models import Sucursal
from horarios_especiales.models import SucursalPlataformaExterna, normalize_text
from horarios_especiales.services.branch_resolution import resolve_branch_token, split_branch_tokens
from horarios_especiales.services.command_parser import MONTHS, _parse_time_value
from horarios_especiales.services.rules import MAX_BRANCHES, validate_rules

WEEKDAYS = ('lunes', 'martes', 'miercoles', 'jueves', 'viernes', 'sabado', 'domingo')
TARGET_CODES = ('MATRIZ', 'PAYAN', 'LAS_GLORIAS', 'PLAZA_NIO', 'COLOSIO', 'LEYVA', 'EL_TUNEL', 'BAMOA', 'GUAMUCHIL', 'SINALOA_LEYVA', 'NARANJO')
DATE = r'(?:\d{4}-\d{2}-\d{2}|\d{1,2} de [a-z]+(?: de \d{4})?|hoy|manana)'
TIME = r'\d{1,2}(?::\d{2})?\s*(?:am|pm)?'
EXAMPLES = 'Ejemplos: Todas hoy cerradas; Plaza Nio mañana de 1 pm a 9 pm; Túnel todos los miércoles cerrado. Envía la instrucción completa.'
WEEKDAY_TOKEN = rf'(?:{"|".join(WEEKDAYS)})'
HOUR_WORDS = ('una', 'dos', 'tres', 'cuatro', 'cinco', 'seis', 'siete', 'ocho', 'nueve', 'diez', 'once', 'doce')
RELATIVE_DAY = rf'(?P<day>hoy|manana)(?: (?P<weekday>{WEEKDAY_TOKEN}))?'
CLOSING_TIME = rf'(?P<hour>\d{{1,2}}(?::\d{{2}})?|{"|".join(HOUR_WORDS)})(?:\s*(?P<meridiem>am|pm|de la manana|de la tarde|de la noche))?'
WEEKLY_HOURS_BLOCK = re.compile(
    rf'\b(?:de |los |cada )?({WEEKDAY_TOKEN})(?: a ({WEEKDAY_TOKEN}))? '
    rf'(?:de )?({TIME}) a ({TIME})(?=$|[\s,;])'
)


class DailyClosingNeedsClarification(ValueError):
    pass


def possible_times(clock):
    clock = clock.strip()
    if clock.isdecimal() and 1 <= int(clock) <= 12:
        return [_parse_time_value(clock + suffix) for suffix in ('am', 'pm')]
    return [_parse_time_value(clock)]


def parse_weekly_hours_blocks(text, today):
    matches = list(WEEKLY_HOURS_BLOCK.finditer(text))
    if len(matches) < 2 or matches[-1].end() != len(text):
        return None
    if any(text[left.end():right.start()].strip() not in {'y', ',', ', y', ';'}
           for left, right in zip(matches, matches[1:])):
        return None

    rules = []
    covered = set()
    for match in matches:
        first, last, opening, closing = match.groups()
        first_day = WEEKDAYS.index(first)
        last_day = WEEKDAYS.index(last or first)
        days = list(range(first_day, last_day + 1))
        if not days or covered.intersection(days):
            raise ValueError('Los bloques semanales deben tener días distintos y rangos de lunes a domingo en orden.')
        covered.update(days)
        rules.append({'kind': 'weekly', 'start_date': today.isoformat(), 'weekdays': days,
                      'closed_all_day': False, 'time_windows': [
                          {'open': _parse_time_value(opening), 'close': _parse_time_value(closing)},
                      ]})
    return text[:matches[0].start()].strip(), validate_rules(rules)


def parse_daily_closing(text, today, *, strict_branches):
    from horarios_especiales.services.effective_hours import read_effective_hours

    change = re.fullmatch(rf'{RELATIVE_DAY} (?P<branch>.+?) cierra a las {CLOSING_TIME}', text)
    if not change:
        change = re.fullmatch(rf'(?P<branch>.+?) {RELATIVE_DAY} cierra a las {CLOSING_TIME}', text)
    if not change:
        change = re.fullmatch(rf'(?P<branch>.+?) cierra {RELATIVE_DAY} a las {CLOSING_TIME}', text)
    if not change:
        return None
    day = today + timedelta(days=change['day'] == 'manana')
    if change['weekday'] and change['weekday'] != WEEKDAYS[day.weekday()]:
        raise DailyClosingNeedsClarification('El día de semana no coincide con la fecha.')
    ids = resolve_instruction_branches(change['branch'], day, strict_branches=strict_branches)
    if len(ids) != 1:
        raise ValueError('Indica una sola sucursal para ajustar la hora de cierre.')
    code = Sucursal.objects.values_list('codigo', flat=True).get(pk=ids[0])
    hours = read_effective_hours(code, day)
    effective = hours['effective']
    if effective['status'] == 'VERIFIED':
        windows = effective['windows']
    elif effective['status'] == 'REGULAR_ONLY' and hours['regular']['status'] == 'VERIFIED':
        windows = hours['regular']['windows']
    else:
        windows = []
    if not windows:
        raise DailyClosingNeedsClarification('No hay un horario vigente abierto para ese día. Indica apertura y cierre.')
    hour = change['hour']
    if hour in HOUR_WORDS:
        hour = str(HOUR_WORDS.index(hour) + 1)
    meridiem = {'de la manana': 'am', 'de la tarde': 'pm', 'de la noche': 'pm'}.get(change['meridiem'], change['meridiem'])
    times = possible_times(hour + (meridiem or ''))
    close_times = [clock for clock in times if clock > windows[-1]['open']]
    if len(close_times) != 1:
        raise DailyClosingNeedsClarification('Confirma la hora de cierre con a. m. o p. m. o indica el horario completo.')

    rules = validate_rules([{'kind': 'date', 'start_date': day.isoformat(), 'closed_all_day': False,
                             'time_windows': [*windows[:-1], {'open': windows[-1]['open'], 'close': close_times[0]}]}])
    return ids, rules


def parse_instruction(text, timestamp, *, strict_branches=False):
    if not isinstance(text, str) or not 1 <= len(text) <= 2000:
        raise ValueError(EXAMPLES)
    today = datetime.fromtimestamp(timestamp, ZoneInfo('America/Mazatlan')).date()
    remaining = re.sub(r'\b([ap])\.\s*m\.?', r'\1m', normalize_text(text).strip(' .'))
    daily_closing = parse_daily_closing(remaining, today, strict_branches=strict_branches)
    if daily_closing:
        return daily_closing
    front_period = re.fullmatch(
        rf'(?:habra un horario temporal |horario temporal )?{GROUP_PERIOD}[:,]? (?P<branch>.+?) abre(?:n)? de (?P<opening>{TIME}) a (?P<closing>{TIME})',
        remaining,
    )
    if front_period:
        start, end = front_period['start'], front_period['end']
        if start.isdecimal():
            month = re.fullmatch(r'\d{1,2}( de [a-z]+(?: de \d{4})?)', end)
            if not month:
                raise ValueError('Indica el mes de inicio y de fin.')
            start += month[1]
        remaining = (f"{front_period['branch']} del {start} al {end} "
                     f"de {front_period['opening']} a {front_period['closing']}")
    weekly_blocks = parse_weekly_hours_blocks(re.sub(r'\b(sabado|domingo)s\b', r'\1', remaining), today)
    if weekly_blocks:
        branch, rules = weekly_blocks
        ids = resolve_instruction_branches(branch, today, strict_branches=True)
        if len(ids) != 1:
            raise ValueError('Indica una sola sucursal para combinar bloques semanales.')
        return ids, rules

    def parse_day(value):
        if value in ('hoy', 'manana'):
            return today + timedelta(days=value == 'manana')
        if re.fullmatch(r'\d{4}-\d{2}-\d{2}', value):
            return date.fromisoformat(value)
        match = re.fullmatch(r'(\d{1,2}) de ([a-z]+)(?: de (\d{4}))?', value)
        return date(int(match[3] or today.year), MONTHS.get(match[2], 0), int(match[1]))

    dated_closure = re.fullmatch(rf'(.+?) (cerrad[oa]s?) (el )?({DATE})', remaining)
    if dated_closure:
        remaining = f'{dated_closure[1]} el {dated_closure[4]} {dated_closure[2]}'

    closed = re.search(r'\s+(?:cerrad[oa]s?(?: todo el dia)?)$', remaining)
    window = re.search(rf'\s+(?:de\s+({TIME})\s+a\s+({TIME})|(?:abre|abrira|abriran)\s+(?:a las\s+)?({TIME})\s+y\s+(?:cierra|cerrara|cerraran)\s+(?:a las\s+)?({TIME}))$', remaining)
    if closed:
        rule = {'closed_all_day': True, 'time_windows': []}
        remaining = remaining[:closed.start()]
    elif window:
        windows = [(opening, closing) for opening in possible_times(window[1] or window[3])
                   for closing in possible_times(window[2] or window[4]) if opening < closing]
        if len(windows) != 1:
            raise ValueError('Confirma apertura y cierre con a. m. o p. m.')
        opening, closing = windows[0]
        rule = {'closed_all_day': False, 'time_windows': [{'open': opening, 'close': closing}]}
        remaining = remaining[:window.start()]
    else:
        raise ValueError('Indica cerrado todo el día o apertura y cierre con am/pm o HH:MM. ' + EXAMPLES)
    weekday = rf'(?:{WEEKDAY_TOKEN}|sabados|domingos)'
    weekly = re.search(
        rf'\s+(?:(?P<marker>todos los|los|cada)\s+|(?=(?:sabados|domingos)\b))'
        rf'(?P<days>{weekday}(?:\s*(?:,|y)\s*{weekday})*)'
        rf'(?:\s+desde\s+(?P<start>{DATE}))?(?:\s+hasta\s+(?P<end>{DATE}))?$', remaining,
    )
    period = re.search(rf'\s+del\s+({DATE})\s+al\s+({DATE})$', remaining)
    single = re.search(rf'\s+(?:el\s+)?(?:({"|".join(WEEKDAYS)})\s+)?({DATE})$', remaining)
    bare_weekend = weekly is not None and weekly['marker'] is None
    if weekly:
        start = parse_day(weekly['start']) if weekly['start'] else today
        days = re.sub(r'\b(sabado|domingo)s\b', r'\1', weekly['days'])
        rule.update(kind='weekly', start_date=start.isoformat(), weekdays=[
            i for i, day in enumerate(WEEKDAYS) if re.search(rf'\b{day}\b', days)
        ])
        if weekly['end']:
            rule['end_date'] = parse_day(weekly['end']).isoformat()
        remaining = remaining[:weekly.start()]
    elif period:
        rule.update(kind='range', start_date=parse_day(period[1]).isoformat(), end_date=parse_day(period[2]).isoformat())
        remaining = remaining[:period.start()]
    elif single:
        day = parse_day(single[2])
        if single[1] and WEEKDAYS[day.weekday()] != single[1]:
            raise ValueError('El día de semana no coincide con la fecha.')
        rule.update(kind='date', start_date=day.isoformat())
        remaining = remaining[:single.start()]
    else:
        raise ValueError('Falta una fecha o recurrencia inequívoca. ' + EXAMPLES)
    validate_rules([rule])
    ids = resolve_instruction_branches(remaining, date.fromisoformat(rule['start_date']),
                                       strict_branches=strict_branches or bare_weekend)
    if bare_weekend and len(ids) != 1:
        raise ValueError('Indica una sola sucursal para esta recurrencia.')
    return ids, [rule]


def resolve_instruction_branches(remaining, reference_date, *, strict_branches):
    configs = SucursalPlataformaExterna.objects.filter(platform=SucursalPlataformaExterna.PLATFORM_GOOGLE, is_active=True, sucursal__codigo__in=TARGET_CODES).exclude(external_location_name='')
    allowed = set(configs.values_list('sucursal_id', flat=True))
    if remaining in ('todas', 'todas las sucursales'):
        if len(allowed) != len(TARGET_CODES):
            raise ValueError('Falta configuración Google de alguna de las sucursales. No se preparó una selección parcial.')
        ids = sorted(allowed)
    else:
        ids = []
        for token in split_branch_tokens(remaining):
            matches, errors = resolve_branch_token(token, reference_date=reference_date)
            if errors or len(matches) != 1 or matches[0].branch.pk not in allowed or (strict_branches and matches[0].matched_by not in {'codigo_exacto', 'nombre_exacto', 'alias_exacto'}):
                raise ValueError('Sucursal no configurada o ambigua. ' + EXAMPLES)
            ids.append(matches[0].branch.pk)
    if not ids or len(ids) > MAX_BRANCHES or len(set(ids)) != len(ids):
        raise ValueError('Indica sucursales únicas con Google configurado.')
    return ids

GROUP_SEPARATOR = r'\b(?:excepto|salvo|(?:en|con)\s+excepcion de)\s+'
GROUP_PERIOD = rf'\bdel (?:dia )?(?P<start>{DATE}|\d{{1,2}}) al (?:dia )?(?P<end>{DATE})\b'
GROUP_THIS_WEEK = r'(?:por|durante)\s+esta semana'
GROUP_HOURS = rf'(?:abiert[oa]s?\s+)?(?:de(?:sde(?: las)?)?\s+)?({TIME})\s*(?:\ba\b|[-–—])\s*({TIME})'
NOTICE_INTRO = (
    r'^(?:aviso importante\s+)?'
    r'(?:priorizando la integridad de nuestro equipo de trabajo y de quienes nos visitan,?\s+)?'
    r'les informamos que durante esta semana contaremos con un horario temporal de atencion[.:]?\s+'
)
NOTICE_END = r'\s+seguimos atendiendo sus pedidos con el gusto de siempre dentro de este horario[.!]?\s+[¡!]?gracias por su comprension[!.]*$'


def parse_grouped_instruction(text, timestamp):
    """Return a bounded, fully consumed schedule for the general group and exceptions."""
    if not isinstance(text, str) or not 1 <= len(text) <= 2000:
        return None
    normalized = normalize_text(text).strip(' .')
    if not re.search(GROUP_SEPARATOR, normalized):
        return None
    today = datetime.fromtimestamp(timestamp, ZoneInfo('America/Mazatlan')).date()
    normalized, notice = re.subn(NOTICE_INTRO, '', normalized, count=1)
    if notice:
        normalized = re.sub(NOTICE_END, '', normalized)
    else:
        normalized = re.sub(r'^aviso importante[.:]?\s+', '', normalized)
    period = (
        re.search(rf'\s+(?:por esta semana\s+)?{GROUP_PERIOD}$', normalized)
        or re.match(rf'(?:horario temporal\s+)?{GROUP_PERIOD}[:,]?\s+', normalized)
    )
    if period:
        start = period['start']
        end = period['end']
        if start.isdecimal():
            month = re.fullmatch(r'\d{1,2} (de [a-z]+(?: de \d{4})?)', end)
            if not month:
                raise ValueError('Indica el mes de inicio del periodo.')
            start = f'{start} {month[1]}'
        normalized = (normalized[:period.start()] + normalized[period.end():]).strip()
    elif notice or re.search(rf'\s+{GROUP_THIS_WEEK}$', normalized):
        normalized = re.sub(rf'\s+{GROUP_THIS_WEEK}$', '', normalized)
        monday = today - timedelta(days=today.weekday())
        start, end = monday.isoformat(), (monday + timedelta(days=6)).isoformat()
    else:
        raise ValueError('Indica la fecha de inicio y fin, o escribe «durante esta semana» para el periodo de lunes a domingo.')
    chunks = re.split(GROUP_SEPARATOR, normalized)
    if not 2 <= len(chunks) <= 10:
        raise ValueError('Indica un horario general y hasta nueve grupos de excepciones.')

    def parse_chunk(chunk, general=False):
        match = re.fullmatch(rf'(.+?)\s+{GROUP_HOURS}', chunk.strip(' ,;:.'))
        if not match:
            raise ValueError('Indica apertura y cierre para el horario general y cada grupo de excepciones.')
        branches = match[1]
        if general and branches not in ('todas', 'todas las sucursales'):
            raise ValueError('Para usar excepciones, empieza con «Todas las sucursales» y su horario general.')
        canonical = f'{branches} del {start} al {end} de {match[2]} a {match[3]}'
        return parse_instruction(canonical, timestamp, strict_branches=True)

    all_ids, [base_rule] = parse_chunk(chunks[0], general=True)
    if (date.fromisoformat(base_rule['end_date']) - date.fromisoformat(base_rule['start_date'])).days >= 31:
        raise ValueError('Los avisos con grupos de horarios admiten hasta 31 días. Indica un periodo más corto.')
    exceptions = set()
    rules = []
    for chunk in chunks[1:]:
        ids, [rule] = parse_chunk(chunk)
        if set(ids) & exceptions:
            raise ValueError('Cada sucursal puede aparecer en un solo grupo de excepciones.')
        exceptions.update(ids)
        rules.append({**rule, 'branch_ids': sorted(ids)})
    default_ids = sorted(set(all_ids) - exceptions)
    if not default_ids:
        raise ValueError('Indica al menos una sucursal que conserve el horario general.')
    return all_ids, [{**base_rule, 'branch_ids': default_ids}, *rules]
