"""Migration executor used only by historical-schema tests."""
from django.db.migrations.executor import MigrationExecutor


class MigrationTestExecutor(MigrationExecutor):
    def unapply_migration(self, state, migration, fake=False):
        result = super().unapply_migration(state, migration, fake=fake)
        # shortcut: Django 5.0.1 re-renders unrelated models after reversal; revalidate on Django upgrades.
        state.__dict__.pop("apps", None)
        return result
