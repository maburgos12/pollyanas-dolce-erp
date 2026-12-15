from pathlib import Path
import subprocess
from django.test import SimpleTestCase


class RegresoPwaTests(SimpleTestCase):
    def test_regreso_real_sobrevive_fallo_y_se_confirma_antes_de_limpiar(self):
        result = subprocess.run(
            ["node", str(Path(__file__).with_name("tests_regreso_pwa_harness.js"))],
            capture_output=True, text=True, timeout=30,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
