import json
import subprocess
import sys
import tempfile
from pathlib import Path

from django.contrib.auth.models import Group, User
from django.core.management import call_command
from django.test import Client, TestCase, override_settings

from .models import CameraEvent, MonitorStation, SensorReading
from .services.ai_models import ensure_registry, infer
from .services.demo_data import ensure_demo_data, ensure_demo_users
from .services.hdfs_client import LocalHdfsClient
from .services.mapreduce import JOB_REGISTRY, run_all_jobs

_TMP = Path(tempfile.gettempdir())


@override_settings(
    HDFS_BACKEND='local',
    MAPREDUCE_BACKEND='local',
    LOCAL_HDFS_ROOT=_TMP / 'jufeng_monitor_test_hdfs',
    DEMO_DATA_ROOT=_TMP / 'jufeng_monitor_test_demo',
    MAPREDUCE_OUTPUT_ROOT=_TMP / 'jufeng_monitor_test_outputs',
)
class MonitoringWorkflowTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        # 创建 5 个权限分组 + admin/forest_user
        ensure_demo_users()
        # 测试用超级用户：加入系统管理员组以通过所有角色检查
        cls.user = User.objects.create_user('tester', password='tester123456')
        cls.user.groups.add(Group.objects.get(name='系统管理员'))
        ensure_registry(force=True)
        ensure_demo_data(owner=cls.user, force=True)

    # ── HDFS ─────────────────────────────────────────────────────────────────

    def test_hdfs_crud(self):
        client = LocalHdfsClient()
        client.put_text('/tmp/course_test.txt', 'hello hdfs')
        self.assertTrue(client.exists('/tmp/course_test.txt'))
        self.assertEqual(client.read_text('/tmp/course_test.txt'), 'hello hdfs')
        client.put_text('/tmp/course_test.txt', 'updated')
        self.assertEqual(client.read_text('/tmp/course_test.txt'), 'updated')
        client.delete('/tmp/course_test.txt')
        self.assertFalse(client.exists('/tmp/course_test.txt'))

    # ── MapReduce ─────────────────────────────────────────────────────────────

    def test_all_mapreduce_jobs_output_rows_and_hdfs_files(self):
        results = run_all_jobs()
        self.assertEqual(set(results), set(JOB_REGISTRY))
        for key, result in results.items():
            self.assertGreater(result.record_count, 0, key)
            self.assertGreater(len(result.rows), 0, key)
            self.assertTrue(LocalHdfsClient().exists(result.output_hdfs_path), result.output_hdfs_path)

    def test_hadoop_streaming_worker_mapper_reducer(self):
        worker = Path(__file__).resolve().parent.parent / 'scripts' / 'hadoop_streaming_worker.py'
        row = '2026-05-01 00:00:00,JF-01,南坡样地,35.0,30.0,800,80.0,14.0,4.0,0.0,75.0,高风险\n'
        mapper = subprocess.run(
            [sys.executable, str(worker), 'mapper', 'pm25_distribution'],
            input=row, text=True, capture_output=True, check=True,
        )
        self.assertIn('\t', mapper.stdout)
        reducer = subprocess.run(
            [sys.executable, str(worker), 'reducer', 'pm25_distribution'],
            input=mapper.stdout, text=True, capture_output=True, check=True,
        )
        result = json.loads(reducer.stdout.strip())
        self.assertEqual(result['category'], '轻度污染')
        self.assertEqual(result['count'], 1)

    # ── AI 推理 ───────────────────────────────────────────────────────────────

    def test_ai_inference_fire_risk(self):
        result = infer('fire_risk_v1', {
            'temperature': 36, 'humidity': 25, 'wind_speed': 4,
            'pm25': 90, 'rain_mm': 0, 'soil_moisture': 14, 'smoke_score': 0.4,
        })
        self.assertIn(result.label, {'中火险', '高火险', '极高火险'})

    def test_camera_event_v1_inference_creates_camera_event(self):
        """camera_event_v1 规则分类器：推理结果写入 CameraEvent 表，高 smoke_score 判高风险。"""
        before = CameraEvent.objects.count()
        result = infer('camera_event_v1', {
            'camera_id': 'CAM-01', 'region': '南坡样地',
            'species': '烟火疑似', 'confidence': 0.87,
            'smoke_score': 0.73, 'event_type': 'safety', 'frame_path': '',
        })
        self.assertIn('高风险', result.label)
        self.assertEqual(CameraEvent.objects.count(), before + 1,
                         'camera_event_v1 推理应写入一条 CameraEvent 记录')

    def test_camera_event_v1_wildlife_label(self):
        """低 smoke_score + wildlife 类型应返回野生动物标签。"""
        result = infer('camera_event_v1', {
            'camera_id': 'CAM-04', 'region': '溪流湿地',
            'species': '松鼠', 'confidence': 0.82,
            'smoke_score': 0.08, 'event_type': 'wildlife', 'frame_path': '',
        })
        self.assertIn('野生动物', result.label)

    def test_ai_form_rejects_bad_json(self):
        browser = Client()
        browser.login(username='tester', password='tester123456')
        response = browser.post('/ai/', {'model_key': 'fire_risk_v1', 'payload': '{bad'})
        self.assertContains(response, 'JSON 格式错误')

    # ── 新业务表 ──────────────────────────────────────────────────────────────

    def test_new_tables_populated(self):
        """Step 1 新增表在 ensure_demo_data 后均有数据。"""
        self.assertGreater(MonitorStation.objects.count(), 0, 'MonitorStation 无数据')
        self.assertGreater(SensorReading.objects.count(), 0, 'SensorReading 无数据')
        self.assertGreater(CameraEvent.objects.count(), 0, 'CameraEvent 无数据')

    def test_sensor_reading_fk_integrity(self):
        """每条 SensorReading 都关联到有效的 MonitorStation。"""
        orphans = SensorReading.objects.filter(station__isnull=True).count()
        self.assertEqual(orphans, 0, f'{orphans} 条 SensorReading 无关联站点')

    # ── 角色权限 ──────────────────────────────────────────────────────────────

    def test_five_role_groups_exist(self):
        """ensure_demo_users() 应创建 5 个权限分组。"""
        for name in ('系统管理员', '林场管理员', '安全巡护员', '科研人员', '普通用户'):
            self.assertTrue(Group.objects.filter(name=name).exists(), f'缺少分组：{name}')

    def test_normal_user_denied_restricted_pages(self):
        """普通用户访问受限页面应被重定向（302）。"""
        normal = User.objects.create_user('test_normal_role', password='pw123456')
        normal.groups.add(Group.objects.get(name='普通用户'))
        b = Client()
        b.login(username='test_normal_role', password='pw123456')
        # 允许访问
        self.assertEqual(b.get('/').status_code, 200)
        self.assertEqual(b.get('/analytics/').status_code, 200)
        # 拒绝访问（重定向到总览）
        for path in ('/hdfs/', '/processing/', '/ai/', '/tuning/', '/integration/'):
            resp = b.get(path)
            self.assertEqual(resp.status_code, 302, f'普通用户访问 {path} 应得到 302')

    def test_patrol_user_can_access_ai_but_not_hdfs(self):
        """安全巡护员可访问 AI 推理，但不能访问 HDFS 数据与 MapReduce。"""
        patrol = User.objects.create_user('test_patrol_role', password='pw123456')
        patrol.groups.add(Group.objects.get(name='安全巡护员'))
        b = Client()
        b.login(username='test_patrol_role', password='pw123456')
        self.assertEqual(b.get('/ai/').status_code, 200)
        self.assertEqual(b.get('/hdfs/').status_code, 302)
        self.assertEqual(b.get('/processing/').status_code, 302)
        self.assertEqual(b.get('/tuning/').status_code, 302)

    def test_researcher_can_access_hdfs_and_mapreduce(self):
        """科研人员可访问 HDFS 数据与 MapReduce，但不能访问性能调优。"""
        researcher = User.objects.create_user('test_researcher_role', password='pw123456')
        researcher.groups.add(Group.objects.get(name='科研人员'))
        b = Client()
        b.login(username='test_researcher_role', password='pw123456')
        self.assertEqual(b.get('/hdfs/').status_code, 200)
        self.assertEqual(b.get('/processing/').status_code, 200)
        self.assertEqual(b.get('/tuning/').status_code, 302)

    def test_manager_can_access_tuning_and_integration(self):
        """林场管理员可访问性能调优与联调测试，但不能访问验收状态。"""
        manager = User.objects.create_user('test_manager_role', password='pw123456')
        manager.groups.add(Group.objects.get(name='林场管理员'))
        b = Client()
        b.login(username='test_manager_role', password='pw123456')
        self.assertEqual(b.get('/tuning/').status_code, 200)
        self.assertEqual(b.get('/integration/').status_code, 200)
        self.assertEqual(b.get('/api/status/').status_code, 302)

    # ── 页面与 API ────────────────────────────────────────────────────────────

    def test_authenticated_pages_and_status_api(self):
        browser = Client()
        self.assertTrue(browser.login(username='tester', password='tester123456'))
        for path in ('/', '/hdfs/', '/processing/', '/ai/', '/tuning/', '/integration/'):
            response = browser.get(path)
            self.assertEqual(response.status_code, 200, path)
            self.assertNotContains(response, '锟')
        response = browser.get('/api/status/')
        self.assertEqual(response.status_code, 200)
        payload = response.json()
        self.assertGreaterEqual(payload['mapreduce_jobs'], 8)
        self.assertEqual(payload['visualizations'], 9)

    # ── 全流程验收命令 ────────────────────────────────────────────────────────

    def test_coursework_acceptance_command(self):
        call_command('coursework_acceptance', force=True)
