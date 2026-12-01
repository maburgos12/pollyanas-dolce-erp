from pathlib import Path
import subprocess

from django.test import SimpleTestCase


class PwaPhotoUploadTests(SimpleTestCase):
    def test_camera_photo_bytes_are_materialized_before_upload(self):
        result = subprocess.run(
            ["node", str(Path(__file__).with_name("tests_fotos_pwa_harness.js"))],
            capture_output=True, text=True, timeout=20,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
