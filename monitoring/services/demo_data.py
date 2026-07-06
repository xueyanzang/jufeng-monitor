from __future__ import annotations

import csv
import math
import random
from datetime import datetime, timedelta
from pathlib import Path

from django.conf import settings
from django.contrib.auth.models import Group, User
from django.utils import timezone

from monitoring.models import CameraEvent, HdfsArtifact, IntegrationEvent, MonitorStation, SensorReading

from .hdfs_client import create_hdfs_client


TEAM_MEMBERS = [
    ('刘肇翔', '环境搭建、用户系统'),
    ('段雨含', 'HDFS 数据管理'),
    ('马圆航', 'MapReduce 数据处理'),
    ('刘可凡', 'AI 模型推理'),
    ('臧雪言', '数据可视化'),
    ('武圣祺', '集群参数调优'),
]


# station_id, name/region, longitude, latitude, altitude,
# temp_offset(℃), humidity_offset(%), wind_factor —— 用于刻画站点微气候差异
STATIONS = [
    ('JF-01', '南坡样地', 116.085, 40.048, 560, 3.0, 0, 1.0),    # 南坡向阳 +3℃
    ('JF-02', '主沟谷', 116.078, 40.052, 480, 0.0, 4, 0.7),
    ('JF-03', '山脊步道', 116.090, 40.061, 1080, -1.5, -5, 1.8),  # 山脊风速最高
    ('JF-04', '针阔混交林', 116.082, 40.055, 720, 0.0, 3, 0.9),
    ('JF-05', '防火瞭望点', 116.095, 40.063, 1100, -1.0, -3, 1.5),
    ('JF-06', '科普步道', 116.080, 40.050, 600, 0.5, 0, 0.9),
    ('JF-07', '溪流湿地', 116.075, 40.047, 450, -0.5, 10, 0.7),   # 溪流湿地 +10% 湿度
    ('JF-08', '实验苗圃', 116.083, 40.049, 520, 1.0, 3, 0.8),
]


def ensure_demo_users() -> None:
    groups = {}
    for name in ('系统管理员', '林场管理员', '安全巡护员', '科研人员', '普通用户'):
        groups[name], _ = Group.objects.get_or_create(name=name)
    if not User.objects.filter(username='admin').exists():
        admin = User.objects.create_superuser('admin', 'admin@example.com', 'admin123456')
        admin.groups.add(groups['系统管理员'])
    if not User.objects.filter(username='forest_admin').exists():
        u = User.objects.create_user('forest_admin', 'forest_admin@example.com', 'fadmin123456')
        u.groups.add(groups['林场管理员'])
    if not User.objects.filter(username='patrol_user').exists():
        u = User.objects.create_user('patrol_user', 'patrol@example.com', 'patrol123456')
        u.groups.add(groups['安全巡护员'])
    if not User.objects.filter(username='researcher').exists():
        u = User.objects.create_user('researcher', 'researcher@example.com', 'research123456')
        u.groups.add(groups['科研人员'])
    if not User.objects.filter(username='forest_user').exists():
        user = User.objects.create_user('forest_user', 'forest@example.com', 'forest123456')
        user.groups.add(groups['普通用户'])


def _seasonal_temp(doy: int) -> float:
    """冬季最低 -5℃、夏季最高 38℃ 的年温度曲线，按 day-of-year 计算。"""
    midpoint = (38 + (-5)) / 2          # 16.5
    amplitude = (38 - (-5)) / 2         # 21.5
    # 一年中第 196 天（约 7 月中旬）为最热
    return midpoint + amplitude * math.cos(2 * math.pi * (doy - 196) / 365)


def generate_sensor_rows(days: int = 30) -> list[dict[str, str]]:
    random.seed(20260530)
    start = datetime(2025, 1, 1, 0, 0, 0)
    step = timedelta(minutes=5)
    steps = days * 24 * 12  # 5 分钟一条 → 每天 288 条
    dryness = {row[0]: 0.0 for row in STATIONS}  # 连续晴天累积（单位：天）
    rows: list[dict[str, str]] = []
    for i in range(steps):
        ts = start + step * i
        doy = ts.timetuple().tm_yday
        seasonal = _seasonal_temp(doy)
        hour_frac = ts.hour + ts.minute / 60
        daily = 6.0 * math.cos(2 * math.pi * (hour_frac - 14) / 24)  # 14 时最热
        # 夏季降雨更频繁
        summer = max(0.0, math.cos(2 * math.pi * (doy - 196) / 365))
        rain_prob = 0.004 + 0.006 * summer
        for station_id, region, lon, lat, alt, t_off, h_off, w_fac in STATIONS:
            is_rain = random.random() < rain_prob
            rain_mm = round(random.uniform(0.2, 9.0), 1) if is_rain else 0.0
            if is_rain:
                dryness[station_id] = 0.0  # 降雨清零
            else:
                dryness[station_id] += 5 / (60 * 24)  # 每 5 分钟累加

            temperature = seasonal + daily + t_off - alt * 0.004 + random.uniform(-1.5, 1.5)
            humidity = max(8, min(100, 70 - temperature * 0.6 + h_off + rain_mm * 1.5 + random.uniform(-6, 6)))
            wind_speed = max(0.2, random.gauss(2.0, 0.7) * w_fac)
            light = max(0, 980 - max(0, abs(hour_frac - 14) - 2) * 110 + random.uniform(-120, 120))
            pm25 = max(5, random.gauss(33, 12) + (8 if region in ('主沟谷', '防火瞭望点') else 0))
            soil_moisture = max(6, min(48, 32 - temperature * 0.2 + rain_mm * 1.6 + h_off * 0.3 + random.uniform(-3, 3)))
            dry_bonus = min(22, dryness[station_id] * 1.6)  # 火险累积效应
            fire_risk = (
                temperature * 1.1
                + wind_speed * 5
                + pm25 * 0.3
                - humidity * 0.45
                - rain_mm * 3
                - soil_moisture * 0.25
                + dry_bonus
            )
            fire_risk = max(0, min(100, fire_risk))
            if fire_risk >= 72:
                alert = '高风险'
            else:
                alert = '中风险' if fire_risk >= 55 else '正常'
            row = {
                'timestamp': ts.strftime('%Y-%m-%d %H:%M:%S'),
                'station_id': station_id,
                'region': region,
                'temperature': f'{temperature:.1f}',
                'humidity': f'{humidity:.1f}',
                'light_lux': f'{light:.0f}',
                'pm25': f'{pm25:.1f}',
                'soil_moisture': f'{soil_moisture:.1f}',
                'wind_speed': f'{wind_speed:.1f}',
                'rain_mm': f'{rain_mm:.1f}',
                'fire_risk': f'{fire_risk:.1f}',
                'alert_level': alert,
            }
            # 0.5% 缺失值 + 0.3% 异常值
            roll = random.random()
            if roll < 0.005:
                field = random.choice(['temperature', 'humidity', 'pm25', 'soil_moisture', 'wind_speed'])
                row[field] = ''
            elif roll < 0.008:
                field = random.choice(['temperature', 'humidity', 'pm25', 'wind_speed', 'fire_risk'])
                row[field] = f'{random.choice([-999.0, 999.0, 9999.0]):.1f}'
            rows.append(row)
    return rows


# 物种昼夜节律：返回某物种在给定小时的相对出现权重倍数
def _circadian_weight(species: str, hour: int) -> float:
    day = 1.0 if 7 <= hour <= 17 else 0.25       # 昼行性
    night = 1.0 if hour <= 5 or hour >= 19 else 0.25  # 夜行性
    dawn_dusk = 1.0 if hour in (5, 6, 7, 18, 19, 20) else 0.4  # 晨昏性
    table = {
        '雉鸡': day,
        '松鼠': day,
        '野兔': dawn_dusk,
        '刺猬': night,
        '人员': 1.0 if 8 <= hour <= 18 else 0.1,
        '未识别': 0.6,
    }
    return table.get(species, 0.5)


def generate_camera_rows(days: int = 7) -> list[dict[str, str]]:
    random.seed(20260601)
    start = datetime(2025, 1, 1, 0, 20, 0)
    cameras = [
        ('CAM-01', '南坡样地'),
        ('CAM-02', '山脊步道'),
        ('CAM-03', '针阔混交林'),
        ('CAM-04', '溪流湿地'),
    ]
    species = ['雉鸡', '松鼠', '野兔', '刺猬', '人员', '未识别']
    base_weights = [18, 22, 14, 9, 6, 4]
    rows: list[dict[str, str]] = []
    for i in range(days * 30):
        ts = start + timedelta(minutes=16 * i)
        camera, region = random.choice(cameras)
        # 在基础权重上叠加昼夜节律
        weights = [w * _circadian_weight(sp, ts.hour) for sp, w in zip(species, base_weights)]
        candidate = random.choices(species, weights=weights)[0]
        smoke_score = max(0, min(1, random.gauss(0.12, 0.09)))
        if random.random() < 0.035:
            candidate = '烟火疑似'
            smoke_score = random.uniform(0.68, 0.96)
        event_type = 'wildlife' if candidate not in ('人员', '未识别', '烟火疑似') else 'safety'
        # ⚠️ 列名固定：species/confidence/smoke_score/event_type/camera_id/region/timestamp
        rows.append({
            'timestamp': ts.strftime('%Y-%m-%d %H:%M:%S'),
            'camera_id': camera,
            'region': region,
            'species': candidate,
            'confidence': f'{random.uniform(0.62, 0.98):.2f}',
            'event_type': event_type,
            'smoke_score': f'{smoke_score:.2f}',
        })
    return rows


def write_csv(path: Path, rows: list[dict[str, str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('w', newline='', encoding='utf-8') as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def _to_float(value, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _parse_ts(value: str) -> datetime:
    naive = datetime.strptime(value, '%Y-%m-%d %H:%M:%S')
    return timezone.make_aware(naive, timezone.get_current_timezone())


def import_csv_to_database(sensor_path: Path, camera_path: Path, batch_size: int = 2000) -> dict:
    """将两个 CSV 分别批量写入 SensorReading / CameraEvent，先按 station_id 建好 MonitorStation。"""
    # 先清空旧业务数据，避免重复导入
    SensorReading.objects.all().delete()
    CameraEvent.objects.all().delete()

    # 1. 按 station_id 建好 MonitorStation（以 STATIONS 元数据为准）
    stations: dict[str, MonitorStation] = {}
    for station_id, region, lon, lat, alt, *_rest in STATIONS:
        station, _ = MonitorStation.objects.update_or_create(
            station_id=station_id,
            defaults={
                'name': region,
                'region': region,
                'longitude': lon,
                'latitude': lat,
                'altitude': alt,
            },
        )
        stations[station_id] = station

    # 2. SensorReading（约 84 万行，分批 bulk_create）
    sensor_count = 0
    with sensor_path.open('r', newline='', encoding='utf-8') as handle:
        batch: list[SensorReading] = []
        for row in csv.DictReader(handle):
            station = stations.get(row['station_id'])
            if station is None:  # 兼容 CSV 中出现未登记站点
                station = MonitorStation.objects.create(
                    station_id=row['station_id'],
                    name=row.get('region', row['station_id']),
                    region=row.get('region', ''),
                    longitude=0,
                    latitude=0,
                )
                stations[row['station_id']] = station
            batch.append(SensorReading(
                station=station,
                timestamp=_parse_ts(row['timestamp']),
                temperature=_to_float(row.get('temperature')),
                humidity=_to_float(row.get('humidity')),
                pm25=_to_float(row.get('pm25')),
                soil_moisture=_to_float(row.get('soil_moisture')),
                wind_speed=_to_float(row.get('wind_speed')),
                rain_mm=_to_float(row.get('rain_mm')),
                fire_risk=_to_float(row.get('fire_risk')),
                alert_level=row.get('alert_level', ''),
            ))
            if len(batch) >= batch_size:
                SensorReading.objects.bulk_create(batch, batch_size=batch_size)
                sensor_count += len(batch)
                batch = []
        if batch:
            SensorReading.objects.bulk_create(batch, batch_size=batch_size)
            sensor_count += len(batch)

    # 3. CameraEvent
    camera_count = 0
    with camera_path.open('r', newline='', encoding='utf-8') as handle:
        batch_cam: list[CameraEvent] = []
        for row in csv.DictReader(handle):
            batch_cam.append(CameraEvent(
                camera_id=row['camera_id'],
                region=row.get('region', ''),
                timestamp=_parse_ts(row['timestamp']),
                species=row['species'],
                confidence=_to_float(row.get('confidence')),
                event_type=row.get('event_type', ''),
                smoke_score=_to_float(row.get('smoke_score')),
            ))
            if len(batch_cam) >= batch_size:
                CameraEvent.objects.bulk_create(batch_cam, batch_size=batch_size)
                camera_count += len(batch_cam)
                batch_cam = []
        if batch_cam:
            CameraEvent.objects.bulk_create(batch_cam, batch_size=batch_size)
            camera_count += len(batch_cam)

    return {'stations': len(stations), 'sensor_rows': sensor_count, 'camera_rows': camera_count}


def sync_artifact(path: str, owner=None) -> HdfsArtifact:
    client = create_hdfs_client()
    info = client.describe(path)
    artifact, _ = HdfsArtifact.objects.update_or_create(
        path=info.path,
        defaults={
            'size': info.size,
            'content_type': info.content_type,
            'checksum': info.checksum,
            'owner': owner,
        },
    )
    return artifact


def sync_all_artifacts(owner=None) -> None:
    client = create_hdfs_client()
    seen = []
    for info in client.list_files():
        seen.append(info.path)
        HdfsArtifact.objects.update_or_create(
            path=info.path,
            defaults={
                'size': info.size,
                'content_type': info.content_type,
                'checksum': info.checksum,
                'owner': owner,
            },
        )
    if seen:
        HdfsArtifact.objects.exclude(path__in=seen).delete()


def ensure_demo_data(owner=None, force: bool = False) -> None:
    settings.DEMO_DATA_ROOT.mkdir(parents=True, exist_ok=True)
    sensor_path = settings.DEMO_DATA_ROOT / 'sensor_readings.csv'
    camera_path = settings.DEMO_DATA_ROOT / 'camera_events.csv'
    if force or not sensor_path.exists():
        write_csv(sensor_path, generate_sensor_rows())
    if force or not camera_path.exists():
        write_csv(camera_path, generate_camera_rows())

    client = create_hdfs_client()
    if force or not client.exists('/raw/sensor_readings.csv'):
        client.put_bytes('/raw/sensor_readings.csv', sensor_path.read_bytes())
    if force or not client.exists('/raw/camera_events.csv'):
        client.put_bytes('/raw/camera_events.csv', camera_path.read_bytes())
    sync_all_artifacts(owner=owner)

    # 将 CSV 批量导入业务数据表（仅首次或强制重置时执行，避免重复写入锁库）
    if force or not SensorReading.objects.exists():
        import_csv_to_database(sensor_path, camera_path)


def ensure_integration_events(force: bool = False) -> None:
    if force:
        IntegrationEvent.objects.all().delete()
    if IntegrationEvent.objects.exists():
        return
    events = [
        ('基础环境与账号', '刘肇翔', '通过', '首次迁移后缺少演示账号与角色分组。',
         '补充 seed_demo 命令，自动创建 admin/forest_user 与 5 个权限分组。'),
        ('HDFS 数据管理', '段雨含', '通过', '原始数据仅落本地磁盘，不满足分布式存储要求。',
         '接入 HDFS 兼容适配器，CSV 自动同步至 /raw 并登记 HdfsArtifact。'),
        ('MapReduce 数据处理', '马圆航', '通过', '仅本地聚合不符合课程对集群计算的要求。',
         '多个 MapReduce 作业支持 Hadoop Streaming，可在 Docker Hadoop 真集群运行。'),
        ('AI 推理与可视化', '刘可凡、臧雪言', '通过', '课程算力有限且统计尺度差异大。',
         '使用轻量模型 registry 完成可复现推理，视图层归一化后展示图表。'),
        ('集群参数调优', '武圣祺', '通过', '默认参数下作业耗时偏长。',
         '对分片大小与并行度做对照实验，记录 TuningExperiment 调优结论。'),
    ]
    for module, owner, result, issue, solution in events:
        IntegrationEvent.objects.create(module=module, owner_name=owner, result=result, issue=issue, solution=solution)
