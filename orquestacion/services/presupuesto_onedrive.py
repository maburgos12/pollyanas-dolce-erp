"""Lector acotado del presupuesto; rclone mantiene OAuth fuera de código y logs."""
import configparser
import json
import os
from pathlib import Path
import stat
import subprocess

from django.conf import settings
from django.core.exceptions import ValidationError

from rentabilidad.services_referencia_presupuesto import MAX_ARCHIVO, PROPIETARIO

REMOTO = 'presupuesto_erp'
LIBROS = (PROPIETARIO, 'PROYECCIÓN VENTAS 2027.xlsx', 'PRESUPUESTO DE GASTOS VENTAS 2027.xlsx',
          'PRESUPUESTO NÓMINA 2027.xlsx', 'PRESUPUESTO ADMINISTRACIÓN 2027.xlsx',
          'PRESUPUESTO PRODUCCIÓN 2027.xlsx', 'PRESUPUESTO LOGÍSTICA 2027.xlsx', 'COMPRAS COSTO 2027.xlsx')


def _privado(path):
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o600:
        raise ValidationError('La conexión OneDrive requiere archivo privado0600 del usuario de aplicación.')


class LectorOneDrive:
    def __init__(self):
        self.raiz = Path(settings.BASE_DIR) / 'storage/private/presupuesto_onedrive'
        self.config = self.raiz / 'rclone.conf'
        self.binario = self.raiz / 'rclone'
        try:
            parent = self.raiz.lstat()
            if not stat.S_ISDIR(parent.st_mode) or parent.st_uid != os.geteuid() or stat.S_IMODE(parent.st_mode) != 0o700:
                raise ValidationError('La carpeta de conexión debe ser privada0700 del usuario de aplicación.')
            _privado(self.config)
            config = configparser.ConfigParser(interpolation=None)
            config.read(self.config)
            remoto = config[REMOTO]
            if (remoto.get('type') != 'onedrive' or remoto.get('drive_type') != 'personal'
                    or set(remoto.get('access_scopes', '').split()) != {'Files.Read', 'offline_access'}
                    or not remoto.get('root_folder_id') or not remoto.get('drive_id')):
                raise ValidationError('Conexión sin carpeta identificada o con permisos diferentes de lectura.')
            self.carpeta_id = remoto['root_folder_id']
        except (OSError, KeyError, configparser.Error) as exc:
            raise ValidationError('OneDrive aún no está vinculado en este servidor.') from exc

    def _run(self, *args):
        try:
            result = subprocess.run([str(self.binario), '--config', str(self.config), '--contimeout', '5s',
                '--timeout', '10s', '--retries', '1', '--low-level-retries', '1', '--max-duration', '20s',
                *args], capture_output=True, timeout=25, check=False)
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise ValidationError('OneDrive no disponible; se conserva el presupuesto anterior.') from exc
        if result.returncode:
            # stderr puede contener URLs autenticadas; no se devuelve al historial o al navegador.
            raise ValidationError('OneDrive rechazó la lectura; revisar conexión, sin cambiar de cuenta.')
        return result.stdout

    def inventario(self):
        filtros = [arg for nombre in LIBROS for arg in ('--include', '/' + nombre)]
        raw = self._run('lsjson', REMOTO + ':', '--files-only', '--hash', '--max-depth', '1', *filtros)
        if len(raw) > 1_000_000:
            raise ValidationError('El índice de la carpeta supera el límite permitido.')
        try:
            filas = json.loads(raw)
            indice = {}
            for f in filas:
                if f.get('Name') not in LIBROS:
                    continue
                if (f['Name'] in indice or not f.get('ID') or type(f.get('Size')) is not int
                        or not 0 < f['Size'] <= MAX_ARCHIVO or not isinstance(f.get('ModTime'), str)):
                    raise ValueError('Identidad o tamaño inválido')
                indice[f['Name']] = {k: f.get(k) for k in ('ID', 'Size', 'ModTime', 'Hashes')}
            if set(indice) != set(LIBROS):
                raise ValueError('Faltan libros propietarios')
            return indice
        except (ValueError, TypeError, AttributeError, KeyError) as exc:
            raise ValidationError('No se acreditaron los ocho libros propietarios en la carpeta de origen.') from exc

    def leer(self, *, identidades):
        antes = self.inventario()
        if {n: d['ID'] for n, d in antes.items()} != identidades:
            raise ValidationError('Cambió la identidad de un libro; no se sustituye por un archivo con el mismo nombre.')
        datos = self._run('cat', REMOTO + ':' + PROPIETARIO, '--head', str(MAX_ARCHIVO + 1))
        despues = self.inventario()
        if antes != despues or len(datos) != antes[PROPIETARIO]['Size'] or len(datos) > MAX_ARCHIVO:
            raise ValidationError('Los libros cambiaron durante la lectura; se conserva la versión anterior.')
        return datos, {'carpeta_id': self.carpeta_id, 'archivos': antes}
