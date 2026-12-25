"""Build dated closing changes from confirmed opening windows."""
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import date

from horarios_especiales.models import SucursalPlataformaExterna
from horarios_especiales.services.effective_hours import _windows
from horarios_especiales.services.rules import resolve_approved_rule
from integraciones.services.google_business_profile.client import GoogleBusinessProfileClient


def _clock(value):
    hours, minutes = value.get('hours', 0), value.get('minutes', 0)
    if type(hours) is not int or type(minutes) is not int or not 0 <= hours < 24 or not 0 <= minutes < 60:
        raise ValueError('Hora de Google inválida.')
    if value.get('seconds', 0) or value.get('nanos', 0):
        raise ValueError('El horario requiere precisión de minutos.')
    return f'{hours:02d}:{minutes:02d}'


def _google_windows(location, day):
    weekday = ('MONDAY', 'TUESDAY', 'WEDNESDAY', 'THURSDAY', 'FRIDAY', 'SATURDAY', 'SUNDAY')[day.weekday()]
    specials = location.get('specialHours', {}).get('specialHourPeriods', [])
    for period in specials:
        raw = period.get('startDate', {})
        start = date(raw['year'], raw['month'], raw['day'])
        raw_end = period.get('endDate') or raw
        end = date(raw_end['year'], raw_end['month'], raw_end['day'])
        if start <= day <= end:
            raise ValueError('Google tiene un horario especial ese día.')
    periods = location.get('regularHours', {}).get('periods', [])
    if any(period.get('openDay') != weekday and period.get('closeDay') == weekday for period in periods):
        raise ValueError('El horario cruza la medianoche.')
    windows = []
    for period in periods:
        if period.get('openDay') != weekday:
            continue
        if period.get('closeDay') != weekday:
            raise ValueError('El horario cruza la medianoche.')
        windows.append({'open': _clock(period['openTime']), 'close': _clock(period['closeTime'])})
    return sorted(windows, key=lambda window: window['open'])


def closing_rules(ids, day, close):
    target = date.fromisoformat(day)
    configs = {row.sucursal_id: row for row in SucursalPlataformaExterna.objects.filter(
        sucursal_id__in=ids, is_active=True, platform=SucursalPlataformaExterna.PLATFORM_GOOGLE,
    ).select_related('sucursal')}
    if set(configs) != set(ids):
        raise ValueError('Falta la ficha de Google de alguna sucursal.')

    def read(config):
        try:
            client = GoogleBusinessProfileClient(timeout_seconds=4)
            current = client.get_location(location_name=config.external_location_name)
            return _google_windows(current, target)
        except Exception:
            return None

    with ThreadPoolExecutor(max_workers=6) as pool:
        current_windows = list(pool.map(read, configs.values()))
    groups = defaultdict(list)
    for config, windows in zip(configs.values(), current_windows):
        branch = config.sucursal
        approved = resolve_approved_rule(branch, target)
        if (not windows or _windows(windows, False) is None
                or approved and (approved['status'] != 'VERIFIED' or approved.get('windows') != windows)):
            raise ValueError(f'No pude verificar la apertura vigente de {branch.nombre}.')
        if close <= windows[-1]['open']:
            raise ValueError(f'El cierre debe ser posterior a la última apertura de {branch.nombre}.')
        windows[-1]['close'] = close
        groups[tuple((window['open'], window['close']) for window in windows)].append(branch.pk)
    return [
        {'kind': 'range', 'start_date': day, 'end_date': day, 'closed_all_day': False,
         'time_windows': [{'open': opens, 'close': closes} for opens, closes in windows],
         'branch_ids': sorted(branch_ids)}
        for windows, branch_ids in groups.items()
    ]
