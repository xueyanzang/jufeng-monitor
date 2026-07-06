from datetime import datetime

from django.core.cache import cache
from django.core.management.base import BaseCommand

from monitoring.services.mapreduce import run_all_jobs


class Command(BaseCommand):
    help = '运行全部 MapReduce 作业并刷新 analytics 页面的可视化缓存'

    def handle(self, *args, **options):
        self.stdout.write(f'[{datetime.now():%H:%M:%S}] 开始执行 MapReduce ...')
        results = run_all_jobs()
        rows_cache = {k: v.rows for k, v in results.items()}
        cache.set('analytics_job_rows', rows_cache, 3600)
        cache.set('analytics_computed_at', datetime.now().strftime('%Y-%m-%d %H:%M'), 3600)
        self.stdout.write(f'[{datetime.now():%H:%M:%S}] 完成，共 {len(results)} 个作业。')
