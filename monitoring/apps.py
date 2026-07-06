import sys

from django.apps import AppConfig


# 不在请求中执行的管理命令列表（这些命令不需要种子数据）
_SKIP_CMDS = frozenset({
    'makemigrations', 'migrate', 'collectstatic', 'test',
    'shell', 'check', 'showmigrations', 'sqlmigrate',
    'createsuperuser', 'changepassword', 'flush',
    'dumpdata', 'loaddata',
})


def _is_server_process() -> bool:
    """判断当前进程是否是实际处理请求的进程（而非 makemigrations 等管理命令）。"""
    import os
    argv1 = sys.argv[1] if len(sys.argv) > 1 else ''
    if argv1 in _SKIP_CMDS:
        return False
    # Django autoreloader 的外层 watcher 进程：RUN_MAIN 未设置，但 argv1 == 'runserver'
    # 内层子进程：RUN_MAIN='true'
    if argv1 == 'runserver' and os.environ.get('RUN_MAIN') != 'true':
        return False
    return True


class MonitoringConfig(AppConfig):
    default_auto_field = 'django.db.models.BigAutoField'
    name = 'monitoring'

    def ready(self):
        # ① WAL 模式：通过 connection_created 信号设置，每个新连接生效，无需直接访问 DB
        from django.db.backends.signals import connection_created

        def _set_wal(sender, connection, **kwargs):
            if connection.vendor == 'sqlite':
                with connection.cursor() as cur:
                    cur.execute('PRAGMA journal_mode=WAL;')
                    cur.execute('PRAGMA synchronous=NORMAL;')
                # SQLite < 3.38 没有内置 JSON_VALID()，注册 Python 实现以兼容 JSONField
                import json as _json
                def _json_valid(s):
                    if s is None:
                        return 0
                    try:
                        _json.loads(s)
                        return 1
                    except (ValueError, TypeError):
                        return 0
                connection.connection.create_function('JSON_VALID', 1, _json_valid)

        connection_created.connect(_set_wal)

        # ② migrate 完成后自动种子（post_migrate 是 Django 推荐的 DB 初始化时机）
        from django.db.models.signals import post_migrate

        def _seed_after_migrate(sender, **kwargs):
            _run_seed()

        post_migrate.connect(_seed_after_migrate, sender=self)

        # ③ runserver / gunicorn 启动时补种（针对已完成 migrate 但未重新 migrate 的场景）
        if not _is_server_process():
            return

        import threading
        # 在后台线程中执行，避免阻塞进程启动并消除 AppConfig.ready() DB 访问警告
        t = threading.Thread(target=_run_seed, daemon=True)
        t.start()


def _run_seed():
    """幂等种子函数：已有数据时为空操作。"""
    try:
        from monitoring.services.demo_data import (
            ensure_demo_data,
            ensure_demo_users,
            ensure_integration_events,
        )
        from monitoring.services.tuning import ensure_tuning_results
        ensure_demo_users()
        ensure_demo_data()
        ensure_integration_events()
        ensure_tuning_results()
    except Exception:
        pass
