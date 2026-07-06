from django.core.management.base import BaseCommand

from monitoring.services.ai_models import ensure_registry
from monitoring.services.demo_data import ensure_demo_data, ensure_demo_users, ensure_integration_events
from monitoring.services.tuning import ensure_tuning_results


class Command(BaseCommand):
    help = 'Create demo users, HDFS-compatible files, integration records, and tuning results.'

    def add_arguments(self, parser):
        parser.add_argument('--force', action='store_true', help='Regenerate demo CSV/model/tuning/integration data.')

    def handle(self, *args, **options):
        force = options['force']
        ensure_demo_users()
        ensure_registry(force=force)
        ensure_demo_data(force=force)
        ensure_integration_events(force=force)
        ensure_tuning_results(force=force)
        self.stdout.write(self.style.SUCCESS('Demo data ready. Users: admin/admin123456, forest_user/forest123456'))
