import unittest
from unittest.mock import patch

from django.db import models
from django.db.migrations.executor import MigrationExecutor
from django.db.migrations.state import ModelState, ProjectState

from scripts.migration_test_executor import MigrationTestExecutor


class MigrationStateCacheTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        from django.conf import settings
        if not settings.configured:
            settings.configure(INSTALLED_APPS=[], SECRET_KEY="isolated-state-test")
            import django
            django.setup()

    def test_success_discards_only_rendered_cache_and_rebuilds_equivalent_models(self):
        state = ProjectState()
        state.add_model(ModelState("example", "Item", [("id", models.AutoField(primary_key=True))]))
        old_apps = state.apps
        old_models = state.models
        executor = object.__new__(MigrationTestExecutor)
        migration = object()
        with patch.object(MigrationExecutor, "unapply_migration", return_value=state) as unapply:
            self.assertIs(executor.unapply_migration(state, migration), state)
        self.assertNotIn("apps", state.__dict__)
        unapply.assert_called_once_with(state, migration, fake=False)
        self.assertIs(state.models, old_models)
        self.assertIsNot(state.apps, old_apps)
        self.assertEqual(
            state.apps.get_model("example", "Item")._meta.get_field("id").deconstruct(),
            old_apps.get_model("example", "Item")._meta.get_field("id").deconstruct(),
        )

    def test_failure_preserves_state_and_propagates_original_error(self):
        state = ProjectState()
        old_apps = state.apps
        executor = object.__new__(MigrationTestExecutor)
        with patch.object(MigrationExecutor, "unapply_migration", side_effect=RuntimeError("atomic rollback")):
            with self.assertRaisesRegex(RuntimeError, "atomic rollback"):
                executor.unapply_migration(state, object())
        self.assertIs(state.apps, old_apps)
