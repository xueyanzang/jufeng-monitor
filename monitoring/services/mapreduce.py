from __future__ import annotations

import csv
import io
import json
import shlex
import shutil
import subprocess
import time
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from statistics import mean
from typing import Callable, Dict, Iterable, List, Tuple

from django.conf import settings

from .hdfs_client import create_hdfs_client

Mapper = Callable[[Dict[str, str]], Iterable[Tuple[str, dict]]]
Reducer = Callable[[str, List[dict]], dict]


@dataclass(frozen=True)
class MapReduceJob:
    key: str
    name: str
    source_path: str
    description: str
    mapper: Mapper
    reducer: Reducer
    sort_key: str = ''  # 明确声明排序字段，避免依赖 dict 插入顺序


@dataclass(frozen=True)
class JobResult:
    job: MapReduceJob
    rows: list[dict]
    output_path: str
    duration_ms: int
    record_count: int
    execution_mode: str
    output_hdfs_path: str


def _float(row: dict[str, str], key: str) -> float:
    return float(row.get(key) or 0)


def _is_valid_sensor_row(row: dict[str, str]) -> bool:
    """过滤物理上不合理的传感器数据行，避免异常值污染聚合结果。"""
    try:
        return (
            -30 <= float(row.get('temperature') or 0) <= 60
            and 0 <= float(row.get('humidity') or 0) <= 100
            and 0 <= float(row.get('pm25') or 0) <= 500
            and 0 <= float(row.get('fire_risk') or 0) <= 100
            and 0 <= float(row.get('wind_speed') or 0) <= 50
            and 0 <= float(row.get('soil_moisture') or 0) <= 100
        )
    except (ValueError, TypeError):
        return False


def _date(value: str) -> str:
    return value.split(' ')[0]


def _hour(value: str) -> str:
    return value.split(' ')[1][:2] + ':00'


def daily_weather_mapper(row: dict[str, str]):
    yield _date(row['timestamp']), {
        'temperature': _float(row, 'temperature'),
        'humidity': _float(row, 'humidity'),
        'pm25': _float(row, 'pm25'),
        'count': 1,
    }


def daily_weather_reducer(key: str, values: list[dict]) -> dict:
    return {
        'date': key,
        'avg_temperature': round(mean(v['temperature'] for v in values), 2),
        'avg_humidity': round(mean(v['humidity'] for v in values), 2),
        'avg_pm25': round(mean(v['pm25'] for v in values), 2),
        'samples': sum(v['count'] for v in values),
    }


def station_anomaly_mapper(row: dict[str, str]):
    anomaly = (
        _float(row, 'temperature') >= 34
        or _float(row, 'humidity') <= 35
        or _float(row, 'pm25') >= 75
        or _float(row, 'fire_risk') >= 70
    )
    if anomaly:
        yield row['station_id'], {'count': 1, 'region': row['region']}


def station_anomaly_reducer(key: str, values: list[dict]) -> dict:
    return {
        'station_id': key,
        'region': values[0]['region'],
        'anomaly_count': sum(v['count'] for v in values),
    }


def pm25_mapper(row: dict[str, str]):
    pm25 = _float(row, 'pm25')
    if pm25 <= 35:
        level = '优'
    elif pm25 <= 75:
        level = '良'
    elif pm25 <= 115:
        level = '轻度污染'
    else:
        level = '中重度污染'
    yield level, {'count': 1}


def count_reducer(key: str, values: list[dict]) -> dict:
    return {'category': key, 'count': sum(v['count'] for v in values)}


def fire_risk_mapper(row: dict[str, str]):
    yield row['region'], {'risk': _float(row, 'fire_risk'), 'count': 1}


def fire_risk_reducer(key: str, values: list[dict]) -> dict:
    avg_risk = mean(v['risk'] for v in values)
    return {
        'region': key,
        'avg_fire_risk': round(avg_risk, 2),
        'level': '高' if avg_risk >= 60 else ('中' if avg_risk >= 45 else '低'),
        'samples': sum(v['count'] for v in values),
    }


def hourly_mapper(row: dict[str, str]):
    yield _hour(row['timestamp']), {'count': 1}


def hourly_reducer(key: str, values: list[dict]) -> dict:
    return {'hour': key, 'records': sum(v['count'] for v in values)}


def species_mapper(row: dict[str, str]):
    yield row['species'], {'count': 1, 'confidence': _float(row, 'confidence')}


def species_reducer(key: str, values: list[dict]) -> dict:
    return {
        'species': key,
        'count': sum(v['count'] for v in values),
        'avg_confidence': round(mean(v['confidence'] for v in values), 2),
    }


def alert_mapper(row: dict[str, str]):
    yield row['alert_level'], {'count': 1}


def soil_mapper(row: dict[str, str]):
    yield row['region'], {
        'soil': _float(row, 'soil_moisture'),
        'rain': _float(row, 'rain_mm'),
        'count': 1,
    }


def soil_reducer(key: str, values: list[dict]) -> dict:
    return {
        'region': key,
        'avg_soil_moisture': round(mean(v['soil'] for v in values), 2),
        'rain_total': round(sum(v['rain'] for v in values), 2),
        'samples': sum(v['count'] for v in values),
    }


# ── 月度气象统计 ──────────────────────────────────────────────────────────────

def monthly_weather_mapper(row: dict[str, str]):
    month = row['timestamp'][:7]  # YYYY-MM
    yield month, {
        'temperature': _float(row, 'temperature'),
        'pm25': _float(row, 'pm25'),
        'rain': _float(row, 'rain_mm'),
        'fire_risk': _float(row, 'fire_risk'),
        'count': 1,
    }


def monthly_weather_reducer(key: str, values: list[dict]) -> dict:
    return {
        'month': key,
        'avg_temperature': round(mean(v['temperature'] for v in values), 2),
        'avg_pm25': round(mean(v['pm25'] for v in values), 2),
        'rain_total': round(sum(v['rain'] for v in values), 2),
        'avg_fire_risk': round(mean(v['fire_risk'] for v in values), 2),
        'samples': sum(v['count'] for v in values),
    }


# ── 站点综合指标汇总（用于雷达图） ──────────────────────────────────────────

def station_summary_mapper(row: dict[str, str]):
    yield row['station_id'], {
        'temperature': _float(row, 'temperature'),
        'humidity': _float(row, 'humidity'),
        'pm25': _float(row, 'pm25'),
        'fire_risk': _float(row, 'fire_risk'),
        'wind_speed': _float(row, 'wind_speed'),
        'region': row.get('region', ''),
        'count': 1,
    }


def station_summary_reducer(key: str, values: list[dict]) -> dict:
    return {
        'station_id': key,
        'region': values[0]['region'],
        'avg_temperature': round(mean(v['temperature'] for v in values), 2),
        'avg_humidity': round(mean(v['humidity'] for v in values), 2),
        'avg_pm25': round(mean(v['pm25'] for v in values), 2),
        'avg_fire_risk': round(mean(v['fire_risk'] for v in values), 2),
        'avg_wind_speed': round(mean(v['wind_speed'] for v in values), 2),
        'samples': sum(v['count'] for v in values),
    }


JOB_REGISTRY: dict[str, MapReduceJob] = {
    'daily_weather':    MapReduceJob('daily_weather',    '每日气象摘要',   '/raw/sensor_readings.csv', '按日期统计温度、湿度、PM2.5 与火险峰值。',                            daily_weather_mapper,   daily_weather_reducer,   sort_key='date'),
    'pm25_distribution':MapReduceJob('pm25_distribution','PM2.5 等级分布', '/raw/sensor_readings.csv', '按空气质量等级聚合样本量。',                                          pm25_mapper,            count_reducer,           sort_key='category'),
    'station_anomaly':  MapReduceJob('station_anomaly',  '站点异常统计',   '/raw/sensor_readings.csv', '统计各监测站高温、低湿、高PM2.5或高火险的异常次数。',                  station_anomaly_mapper, station_anomaly_reducer, sort_key='station_id'),
    'fire_risk':        MapReduceJob('fire_risk',        '区域火险等级',   '/raw/sensor_readings.csv', '按林区分组计算平均火险指数并评定等级。',                              fire_risk_mapper,       fire_risk_reducer,       sort_key='region'),
    'hourly':           MapReduceJob('hourly',           '小时采样量分布', '/raw/sensor_readings.csv', '统计各整点时段的传感器采样记录总数。',                                hourly_mapper,          hourly_reducer,          sort_key='hour'),
    'species':          MapReduceJob('species',          '物种识别统计',   '/raw/camera_events.csv',   '按物种汇总红外相机触发次数与平均置信度。',                            species_mapper,         species_reducer,         sort_key='species'),
    'alert':            MapReduceJob('alert',            '告警等级分布',   '/raw/sensor_readings.csv', '统计正常、中风险、高风险三级告警的样本量。',                          alert_mapper,           count_reducer,           sort_key='category'),
    'soil':             MapReduceJob('soil',             '土壤墒情汇总',   '/raw/sensor_readings.csv', '按林区统计平均土壤湿度与累计降雨量。',                                soil_mapper,            soil_reducer,            sort_key='region'),
    'monthly_weather':  MapReduceJob('monthly_weather',  '月度气象统计',   '/raw/sensor_readings.csv', '按月份汇总均温、PM2.5浓度、累计降雨量与月均火险指数，支持林场季度气象报告。', monthly_weather_mapper, monthly_weather_reducer, sort_key='month'),
    'station_summary':  MapReduceJob('station_summary',  '站点综合指标',   '/raw/sensor_readings.csv', '按站点统计温度、湿度、PM2.5、火险指数和风速五维均值，支持各监测点横向对比。', station_summary_mapper, station_summary_reducer, sort_key='station_id'),
}


def job_choices():
    return [(key, job.name) for key, job in JOB_REGISTRY.items()]


# ── CSV 追加工具 ──────────────────────────────────────────────────────────────

_SENSOR_FIELDS = [
    'timestamp', 'station_id', 'region',
    'temperature', 'humidity', 'light_lux',
    'pm25', 'soil_moisture', 'wind_speed',
    'rain_mm', 'fire_risk', 'alert_level',
]

_CAMERA_FIELDS = [
    'timestamp', 'camera_id', 'region',
    'species', 'confidence', 'event_type', 'smoke_score',
]


def _append_csv_row(hdfs_path: str, row: dict) -> None:
    """追加单行到 HDFS CSV 文件。本地后端直接以 'a' 模式写入；真实 HDFS 后端使用 -appendToFile。"""
    client = create_hdfs_client()
    fields = _SENSOR_FIELDS if 'sensor' in hdfs_path else _CAMERA_FIELDS
    buf = io.StringIO()
    csv.writer(buf).writerow([row.get(f, '') for f in fields])
    new_line = buf.getvalue()
    if hasattr(client, 'append_text'):
        client.append_text(hdfs_path, new_line)
    else:
        # 兜底：读回全文再覆盖写（仅在未实现 append_text 的后端触发）
        existing = client.read_text(hdfs_path)
        client.put_text(hdfs_path, existing.rstrip('\n') + '\n' + new_line)


def append_sensor_row(station_id: str, region: str, timestamp,
                      temperature: float, humidity: float, pm25: float,
                      soil_moisture: float, wind_speed: float,
                      rain_mm: float, fire_risk: float, alert_level: str) -> None:
    row = {
        'timestamp':     timestamp.strftime('%Y-%m-%d %H:%M:%S'),
        'station_id':    station_id,
        'region':        region,
        'temperature':   f'{temperature:.1f}',
        'humidity':      f'{humidity:.1f}',
        'light_lux':     '0',
        'pm25':          f'{pm25:.1f}',
        'soil_moisture': f'{soil_moisture:.1f}',
        'wind_speed':    f'{wind_speed:.1f}',
        'rain_mm':       f'{rain_mm:.1f}',
        'fire_risk':     f'{fire_risk:.1f}',
        'alert_level':   alert_level,
    }
    _append_csv_row('/raw/sensor_readings.csv', row)


def append_camera_row(camera_id: str, region: str, timestamp,
                      species: str, confidence: float,
                      event_type: str, smoke_score: float) -> None:
    row = {
        'timestamp':   timestamp.strftime('%Y-%m-%d %H:%M:%S'),
        'camera_id':   camera_id,
        'region':      region,
        'species':     species,
        'confidence':  f'{confidence:.2f}',
        'event_type':  event_type,
        'smoke_score': f'{smoke_score:.2f}',
    }
    _append_csv_row('/raw/camera_events.csv', row)


def read_csv_from_hdfs(path: str) -> list[dict[str, str]]:
    text = create_hdfs_client().read_text(path)
    return list(csv.DictReader(text.splitlines()))


def _reduce_rows(job: MapReduceJob, rows: list[dict[str, str]]) -> tuple[list[dict], int]:
    groups: dict[str, list[dict]] = defaultdict(list)
    mapped_records = 0
    is_sensor = 'sensor' in job.source_path
    for row in rows:
        if is_sensor and not _is_valid_sensor_row(row):
            continue
        for key, value in job.mapper(row):
            groups[key].append(value)
            mapped_records += 1
    reduced = [job.reducer(key, values) for key, values in groups.items()]
    sort_field = job.sort_key
    reduced.sort(key=lambda item: str(item.get(sort_field, '')) if sort_field else str(next(iter(item.values()))))
    return reduced, mapped_records


def _stamp() -> str:
    return datetime.now().strftime('%Y%m%d%H%M%S%f')


_MAX_OUTPUTS_PER_JOB = 10


def _cleanup_old_outputs(job_key: str) -> None:
    root = settings.MAPREDUCE_OUTPUT_ROOT
    old_files = sorted(root.glob(f'{job_key}_*.json'), key=lambda p: p.stat().st_mtime)
    for old in old_files[:-_MAX_OUTPUTS_PER_JOB]:
        try:
            old.unlink()
        except OSError:
            pass


def _persist_result(job: MapReduceJob, rows: list[dict], stamp: str) -> tuple[str, str]:
    settings.MAPREDUCE_OUTPUT_ROOT.mkdir(parents=True, exist_ok=True)
    local_output = settings.MAPREDUCE_OUTPUT_ROOT / f'{job.key}_{stamp}.json'
    payload = json.dumps(rows, ensure_ascii=False, indent=2)
    local_output.write_text(payload, encoding='utf-8')
    _cleanup_old_outputs(job.key)
    hdfs_output = f'/outputs/mapreduce/{job.key}_{stamp}.json'
    create_hdfs_client().put_text(hdfs_output, payload)
    return str(local_output), hdfs_output


def run_local_job(job: MapReduceJob) -> JobResult:
    started = time.perf_counter()
    rows = read_csv_from_hdfs(job.source_path)
    reduced, mapped_records = _reduce_rows(job, rows)
    duration_ms = int((time.perf_counter() - started) * 1000)
    stamp = _stamp()
    local_output, hdfs_output = _persist_result(job, reduced, stamp)
    return JobResult(job, reduced, local_output, duration_ms, mapped_records, 'local-python-mapreduce', hdfs_output)


def hadoop_streaming_available() -> bool:
    jar = getattr(settings, 'HADOOP_STREAMING_JAR', '')
    mode = getattr(settings, 'MAPREDUCE_BACKEND', 'local').lower()
    if mode == 'docker':
        return bool(jar) and shutil.which('docker') is not None
    return bool(jar and Path(jar).exists()) and shutil.which(getattr(settings, 'HADOOP_COMMAND', 'hadoop')) is not None


def _docker_compose_command() -> list[str]:
    return shlex.split(getattr(settings, 'DOCKER_COMPOSE_COMMAND', 'docker compose'))


def _run_docker_streaming_command(job: MapReduceJob, full_input: str, full_output: str, worker: Path) -> subprocess.CompletedProcess:
    container = getattr(settings, 'HADOOP_DOCKER_MAPREDUCE_CONTAINER', 'jufeng-resourcemanager')
    service = getattr(settings, 'HADOOP_DOCKER_MAPREDUCE_SERVICE', 'resourcemanager')
    container_worker = f'/tmp/{worker.name}'
    copy_proc = subprocess.run(
        ['docker', 'cp', str(worker), f'{container}:{container_worker}'],
        capture_output=True,
        timeout=60,
        cwd=settings.BASE_DIR,
    )
    if copy_proc.returncode != 0:
        stderr = copy_proc.stderr.decode('utf-8', errors='replace')
        raise RuntimeError(f'复制 Streaming worker 到容器失败：{stderr}')
    return subprocess.run(
        [
            *_docker_compose_command(),
            'exec',
            '-T',
            service,
            'hadoop',
            'jar',
            settings.HADOOP_STREAMING_JAR,
            '-D',
            f'mapreduce.job.name=jufeng_{job.key}',
            '-D',
            'mapreduce.job.reduces=1',
            '-files',
            container_worker,
            '-mapper',
            f'{settings.HADOOP_STREAMING_INTERPRETER} {worker.name} mapper {job.key}',
            '-reducer',
            f'{settings.HADOOP_STREAMING_INTERPRETER} {worker.name} reducer {job.key}',
            '-input',
            full_input,
            '-output',
            full_output,
        ],
        capture_output=True,
        timeout=getattr(settings, 'MAPREDUCE_TIMEOUT', 180),
        cwd=settings.BASE_DIR,
    )


def run_hadoop_streaming_job(job: MapReduceJob) -> JobResult:
    """Run the job through real Hadoop Streaming."""

    if not hadoop_streaming_available():
        raise RuntimeError('未找到 Hadoop Streaming jar 或 hadoop 命令，无法执行真实 Hadoop Streaming。')
    hdfs = create_hdfs_client()
    if not hasattr(hdfs, 'hdfs_path'):
        raise RuntimeError('Hadoop Streaming 模式需要同时启用 JUFENG_HDFS_BACKEND=hadoop。')

    stamp = _stamp()
    output_dir = f'/outputs/hadoop/{job.key}_{stamp}'
    full_input = hdfs.hdfs_path(job.source_path)  # type: ignore[attr-defined]
    full_output = hdfs.hdfs_path(output_dir)  # type: ignore[attr-defined]
    worker = Path(getattr(settings, 'HADOOP_STREAMING_WORKER', settings.BASE_DIR / 'scripts' / 'hadoop_streaming_worker.py'))
    started = time.perf_counter()
    if getattr(settings, 'MAPREDUCE_BACKEND', 'local').lower() == 'docker':
        proc = _run_docker_streaming_command(job, full_input, full_output, worker)
    else:
        command = [
            getattr(settings, 'HADOOP_COMMAND', 'hadoop'),
            'jar',
            settings.HADOOP_STREAMING_JAR,
            '-D',
            f'mapreduce.job.name=jufeng_{job.key}',
            '-D',
            'mapreduce.job.reduces=1',
            '-files',
            str(worker),
            '-mapper',
            f'{settings.HADOOP_STREAMING_INTERPRETER} {worker.name} mapper {job.key}',
            '-reducer',
            f'{settings.HADOOP_STREAMING_INTERPRETER} {worker.name} reducer {job.key}',
            '-input',
            full_input,
            '-output',
            full_output,
        ]
        proc = subprocess.run(command, capture_output=True, timeout=getattr(settings, 'MAPREDUCE_TIMEOUT', 180))
    if proc.returncode != 0:
        stderr = proc.stderr.decode('utf-8', errors='replace')
        stdout = proc.stdout.decode('utf-8', errors='replace')
        raise RuntimeError(f'Hadoop Streaming 失败：\n{stderr}\n{stdout}')
    part_text = hdfs.read_text(f'{output_dir}/part-00000')
    reduced = [json.loads(line) for line in part_text.splitlines() if line.strip()]
    sort_field = job.sort_key
    reduced.sort(key=lambda item: str(item.get(sort_field, '')) if sort_field else str(next(iter(item.values()))))
    duration_ms = int((time.perf_counter() - started) * 1000)
    local_output, hdfs_output = _persist_result(job, reduced, stamp)
    return JobResult(job, reduced, local_output, duration_ms, len(reduced), 'hadoop-streaming', hdfs_output)


def run_job(job_key: str, backend: str | None = None) -> JobResult:
    if job_key not in JOB_REGISTRY:
        raise KeyError(f'未知 MapReduce 作业：{job_key}')
    job = JOB_REGISTRY[job_key]
    mode = (backend or getattr(settings, 'MAPREDUCE_BACKEND', 'local')).lower()
    if mode in ('hadoop', 'docker'):
        return run_hadoop_streaming_job(job)
    if mode == 'auto' and hadoop_streaming_available():
        try:
            return run_hadoop_streaming_job(job)
        except Exception:
            return run_local_job(job)
    return run_local_job(job)


_result_cache: dict[str, JobResult] = {}
_cache_timestamp: float = 0.0
_CACHE_TTL = 3600  # 秒，进程内缓存 1 小时


def run_all_jobs(keys: list[str] | None = None, backend: str | None = None, force: bool = False) -> dict[str, JobResult]:
    global _result_cache, _cache_timestamp
    selected = keys or list(JOB_REGISTRY)
    now = time.time()
    # force=True 时跳过模块缓存（Django 缓存失效后调用，防止返回过期结果）
    if not force and _result_cache and (now - _cache_timestamp) < _CACHE_TTL and all(k in _result_cache for k in selected):
        return {k: _result_cache[k] for k in selected}
    results = {key: run_job(key, backend=backend) for key in selected}
    _result_cache.update(results)
    _cache_timestamp = now
    return results
