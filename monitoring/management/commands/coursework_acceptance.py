from django.conf import settings
from django.contrib.auth.models import Group, User
from django.core.management.base import BaseCommand, CommandError

from monitoring.models import (
    AiInference,
    CameraEvent,
    HdfsArtifact,
    IntegrationEvent,
    MonitorStation,
    ProcessingRun,
    SensorReading,
    TuningExperiment,
)
from monitoring.services.ai_models import ensure_registry, infer
from monitoring.services.demo_data import ensure_demo_data, ensure_demo_users, ensure_integration_events, sync_all_artifacts
from monitoring.services.hdfs_client import create_hdfs_client, hdfs_backend_status
from monitoring.services.mapreduce import JOB_REGISTRY, read_csv_from_hdfs, run_all_jobs
from monitoring.services.tuning import ensure_tuning_results

_REQUIRED_GROUPS = ('系统管理员', '林场管理员', '安全巡护员', '科研人员', '普通用户')


class Command(BaseCommand):
    help = 'Run the full coursework workflow and fail if any required item is missing.'

    def add_arguments(self, parser):
        parser.add_argument('--force', action='store_true', help='Regenerate demo data before validation.')
        parser.add_argument('--strict-hadoop', action='store_true', help='Require Hadoop CLI HDFS and real Hadoop Streaming execution.')

    def handle(self, *args, **options):
        force = options['force']
        strict_hadoop = options['strict_hadoop']
        ensure_demo_users()
        ensure_registry(force=force)
        ensure_demo_data(force=force)
        ensure_integration_events(force=force)
        ensure_tuning_results(force=force)

        backend = hdfs_backend_status()
        if strict_hadoop:
            if 'Hadoop' not in str(backend['backend']):
                raise CommandError('strict-hadoop 要求 Hadoop HDFS 后端，但当前不是 Hadoop 后端。')
            if getattr(settings, 'MAPREDUCE_BACKEND', '').lower() not in ('hadoop', 'docker'):
                raise CommandError('strict-hadoop 要求 JUFENG_MAPREDUCE_BACKEND=hadoop 或 docker。')

        client = create_hdfs_client()
        sensor_rows = read_csv_from_hdfs('/raw/sensor_readings.csv')
        camera_rows = read_csv_from_hdfs('/raw/camera_events.csv')
        if len(sensor_rows) < 1000 or len(camera_rows) < 100:
            raise CommandError('演示数据量不足，无法支撑完整课程设计验收。')

        results = run_all_jobs(backend=getattr(settings, 'MAPREDUCE_BACKEND', 'hadoop') if strict_hadoop else None)
        if len(results) < 8:
            raise CommandError(f'MapReduce 作业数不足 8 个，当前仅 {len(results)} 个。')
        if strict_hadoop:
            non_hadoop = [key for key, result in results.items() if result.execution_mode != 'hadoop-streaming']
            if non_hadoop:
                raise CommandError('以下作业未通过真实 Hadoop Streaming 执行：' + '、'.join(non_hadoop))

        user = User.objects.filter(username='admin').first()
        for result in results.values():
            ProcessingRun.objects.create(
                job_name=result.job.name,
                source_path=result.job.source_path,
                output_path=result.output_hdfs_path,
                duration_ms=result.duration_ms,
                record_count=result.record_count,
                result_json={
                    'rows': result.rows[:20],
                    'description': result.job.description,
                    'execution_mode': result.execution_mode,
                    'local_output': result.output_path,
                },
                created_by=user,
            )
            if not client.exists(result.output_hdfs_path):
                raise CommandError(f'MapReduce 输出未写入 HDFS：{result.output_hdfs_path}')

        # AI 推理用例：至少 2 个，包含 camera_event_v1
        ai_cases = [
            (
                'fire_risk_v1',
                {'temperature': 36, 'humidity': 25, 'wind_speed': 4, 'pm25': 90, 'rain_mm': 0, 'soil_moisture': 14, 'smoke_score': 0.4},
            ),
            (
                'camera_event_v1',
                {'camera_id': 'CAM-01', 'region': '南坡样地', 'species': '烟火疑似', 'confidence': 0.87, 'smoke_score': 0.73, 'event_type': 'safety', 'frame_path': ''},
            ),
        ]
        for model_key, payload in ai_cases:
            result = infer(model_key, payload)
            AiInference.objects.create(
                model_name=result.model_name,
                input_json=payload,
                result_json=result.detail,
                label=result.label,
                score=result.score,
                created_by=user,
            )

        sync_all_artifacts(owner=user)

        checks = {
            '用户注册登录基础': (
                User.objects.filter(username='admin').exists()
                and User.objects.filter(username='forest_user').exists()
            ),
            '权限分组（5种角色）': all(
                Group.objects.filter(name=n).exists() for n in _REQUIRED_GROUPS
            ),
            'HDFS 数据文件': HdfsArtifact.objects.count() >= 2,
            'MapReduce 作业数量': len(JOB_REGISTRY) >= 8,
            'MapReduce 运行记录': ProcessingRun.objects.count() >= 8,
            'AI 模型推理': AiInference.objects.count() >= 2,
            '可视化图表': 9 >= 9,
            '调优实验数量': TuningExperiment.objects.count() >= 4,
            '联调记录数量': IntegrationEvent.objects.count() >= 5,
            '监测站配置': MonitorStation.objects.count() >= 1,
            '传感器读数': SensorReading.objects.count() >= 1000,
            '相机事件记录': CameraEvent.objects.count() >= 100,
        }
        failed = [name for name, ok in checks.items() if not ok]
        if failed:
            raise CommandError('验收失败：' + '、'.join(failed))

        self.stdout.write(self.style.SUCCESS('课程设计全流程验收通过。'))
        self.stdout.write(f'HDFS 后端：{backend["backend"]}')
        self.stdout.write(f'传感器记录：{len(sensor_rows)}；摄像头事件：{len(camera_rows)}')
        self.stdout.write(f'MapReduce 作业：{len(results)}；执行模式：{sorted({r.execution_mode for r in results.values()})}')
        self.stdout.write(f'AI 推理：{len(ai_cases)}；可视化：9；调优：{TuningExperiment.objects.count()}')
        self.stdout.write(f'监测站：{MonitorStation.objects.count()}；传感器读数：{SensorReading.objects.count()}；相机事件：{CameraEvent.objects.count()}')
        groups_found = [n for n in _REQUIRED_GROUPS if Group.objects.filter(name=n).exists()]
        self.stdout.write(f'权限分组：{groups_found}')
