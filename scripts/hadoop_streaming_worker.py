#!/usr/bin/env python3
"""Mapper/reducer worker used by Hadoop Streaming."""

import csv
import json
import sys
from collections import defaultdict
from statistics import mean


def number(row, key):
    return float(row.get(key) or 0)


def date_of(value):
    return value.split(' ')[0]


def hour_of(value):
    return value.split(' ')[1][:2] + ':00'


def _is_valid_sensor_row(row):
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


def map_row(job_key, row):
    if job_key == 'daily_weather':
        yield date_of(row['timestamp']), {
            'temperature': number(row, 'temperature'),
            'humidity': number(row, 'humidity'),
            'pm25': number(row, 'pm25'),
            'count': 1,
        }
    elif job_key == 'station_anomaly':
        anomaly = (
            number(row, 'temperature') >= 34
            or number(row, 'humidity') <= 35
            or number(row, 'pm25') >= 75
            or number(row, 'fire_risk') >= 70
        )
        if anomaly:
            yield row['station_id'], {'count': 1, 'region': row['region']}
    elif job_key == 'pm25_distribution':
        pm25 = number(row, 'pm25')
        if pm25 <= 35:
            level = '优'
        elif pm25 <= 75:
            level = '良'
        elif pm25 <= 115:
            level = '轻度污染'
        else:
            level = '中重度污染'
        yield level, {'count': 1}
    elif job_key == 'fire_risk':
        yield row['region'], {'risk': number(row, 'fire_risk'), 'count': 1}
    elif job_key == 'hourly':
        yield hour_of(row['timestamp']), {'count': 1}
    elif job_key == 'species':
        yield row['species'], {'count': 1, 'confidence': number(row, 'confidence')}
    elif job_key == 'alert':
        yield row['alert_level'], {'count': 1}
    elif job_key == 'soil':
        yield row['region'], {
            'soil': number(row, 'soil_moisture'),
            'rain': number(row, 'rain_mm'),
            'count': 1,
        }
    elif job_key == 'monthly_weather':
        month = row['timestamp'][:7]  # YYYY-MM
        yield month, {
            'temperature': number(row, 'temperature'),
            'pm25': number(row, 'pm25'),
            'rain': number(row, 'rain_mm'),
            'fire_risk': number(row, 'fire_risk'),
            'count': 1,
        }
    elif job_key == 'station_summary':
        yield row['station_id'], {
            'temperature': number(row, 'temperature'),
            'humidity': number(row, 'humidity'),
            'pm25': number(row, 'pm25'),
            'fire_risk': number(row, 'fire_risk'),
            'wind_speed': number(row, 'wind_speed'),
            'region': row.get('region', ''),
            'count': 1,
        }
    else:
        raise SystemExit(f'unknown job: {job_key}')


def reduce_values(job_key, key, values):
    if job_key == 'daily_weather':
        return {
            'date': key,
            'avg_temperature': round(mean(v['temperature'] for v in values), 2),
            'avg_humidity': round(mean(v['humidity'] for v in values), 2),
            'avg_pm25': round(mean(v['pm25'] for v in values), 2),
            'samples': sum(v['count'] for v in values),
        }
    if job_key == 'station_anomaly':
        return {'station_id': key, 'region': values[0]['region'], 'anomaly_count': sum(v['count'] for v in values)}
    if job_key in ('pm25_distribution', 'alert'):
        return {'category': key, 'count': sum(v['count'] for v in values)}
    if job_key == 'fire_risk':
        avg_risk = mean(v['risk'] for v in values)
        return {
            'region': key,
            'avg_fire_risk': round(avg_risk, 2),
            'level': '高' if avg_risk >= 60 else ('中' if avg_risk >= 45 else '低'),
            'samples': sum(v['count'] for v in values),
        }
    if job_key == 'hourly':
        return {'hour': key, 'records': sum(v['count'] for v in values)}
    if job_key == 'species':
        return {
            'species': key,
            'count': sum(v['count'] for v in values),
            'avg_confidence': round(mean(v['confidence'] for v in values), 2),
        }
    if job_key == 'soil':
        return {
            'region': key,
            'avg_soil_moisture': round(mean(v['soil'] for v in values), 2),
            'rain_total': round(sum(v['rain'] for v in values), 2),
            'samples': sum(v['count'] for v in values),
        }
    if job_key == 'monthly_weather':
        return {
            'month': key,
            'avg_temperature': round(mean(v['temperature'] for v in values), 2),
            'avg_pm25': round(mean(v['pm25'] for v in values), 2),
            'rain_total': round(sum(v['rain'] for v in values), 2),
            'avg_fire_risk': round(mean(v['fire_risk'] for v in values), 2),
            'samples': sum(v['count'] for v in values),
        }
    if job_key == 'station_summary':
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
    raise SystemExit(f'unknown job: {job_key}')


def mapper(job_key):
    # 动态解析 CSV 表头，不依赖硬编码列序
    is_camera = job_key == 'species'
    header = None
    for line in sys.stdin:
        parsed = next(csv.reader([line.rstrip('\n')]))
        if header is None:
            header = parsed
            continue
        if len(parsed) != len(header):
            continue
        row = dict(zip(header, parsed))
        if not is_camera and not _is_valid_sensor_row(row):
            continue
        for key, value in map_row(job_key, row):
            print(f'{key}\t{json.dumps(value, ensure_ascii=False)}')


def reducer(job_key):
    grouped = defaultdict(list)
    for line in sys.stdin:
        line = line.rstrip('\n')
        if not line or '\t' not in line:
            continue
        key, payload = line.split('\t', 1)
        grouped[key].append(json.loads(payload))
    for key in sorted(grouped):
        print(json.dumps(reduce_values(job_key, key, grouped[key]), ensure_ascii=False))


def main():
    if len(sys.argv) != 3 or sys.argv[1] not in ('mapper', 'reducer'):
        raise SystemExit('usage: hadoop_streaming_worker.py mapper|reducer <job_key>')
    mode, job_key = sys.argv[1], sys.argv[2]
    if mode == 'mapper':
        mapper(job_key)
    else:
        reducer(job_key)


if __name__ == '__main__':
    main()
