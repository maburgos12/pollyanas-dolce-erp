"""Recuperación GPS del JavaScript real, sin capturas ni ubicaciones operativas."""
import subprocess

from django.conf import settings
from django.test import SimpleTestCase


class UbicacionPwaTests(SimpleTestCase):
    def test_recuperacion_al_volver_a_safari(self):
        result = subprocess.run(
            ["node", "logistica/tests_ubicacion_pwa_harness.js"],
            cwd=settings.BASE_DIR, text=True, capture_output=True, timeout=30,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
