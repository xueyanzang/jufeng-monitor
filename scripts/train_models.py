#!/usr/bin/env python3
"""
Train and persist sklearn ML models for the fire risk and camera event classifiers.

Run once (or whenever the training data changes):
    .\.venv\Scripts\python.exe scripts\train_models.py
"""

import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

os.environ.setdefault('DJANGO_SETTINGS_MODULE', 'jufeng_monitor.settings')

import django
django.setup()

import numpy as np
import joblib
from sklearn.ensemble import RandomForestClassifier, GradientBoostingClassifier
from sklearn.model_selection import train_test_split
from sklearn.metrics import classification_report
from sklearn.preprocessing import LabelEncoder

from monitoring.services.demo_data import generate_sensor_rows, generate_camera_rows

MODEL_DIR = ROOT / 'ml_models'
MODEL_DIR.mkdir(exist_ok=True)

SPECIES_WILD = {'雉鸡', '松鼠', '野兔', '刺猬'}


def _fire_label(fire_risk: float) -> str:
    if fire_risk >= 72:
        return '极高火险'
    if fire_risk >= 55:
        return '高火险'
    if fire_risk >= 40:
        return '中火险'
    return '低火险'


def build_fire_dataset():
    rows = generate_sensor_rows(days=14)
    X, y = [], []
    for row in rows:
        X.append([
            float(row['temperature']),
            float(row['humidity']),
            float(row['wind_speed']),
            float(row['pm25']),
            float(row['rain_mm']),
            float(row['soil_moisture']),
        ])
        y.append(_fire_label(float(row['fire_risk'])))
    return np.array(X, dtype=float), y


def build_camera_dataset():
    rows = generate_camera_rows(days=14)
    X, y = [], []
    for row in rows:
        species = row['species']
        hour = int(row['timestamp'].split(' ')[1].split(':')[0])
        if species in SPECIES_WILD:
            sp_code = 0
        elif species == '人员':
            sp_code = 1
        elif species == '烟火疑似':
            sp_code = 2
        else:
            sp_code = 3
        X.append([
            float(row['confidence']),
            float(row['smoke_score']),
            hour,
            sp_code,
        ])
        if species == '烟火疑似':
            label = '烟火疑似'
        elif species == '人员':
            label = '人员活动'
        elif species in SPECIES_WILD:
            label = '野生动物'
        else:
            label = '低置信事件'
        y.append(label)
    return np.array(X, dtype=float), y


def train_fire_model():
    print('>>> 训练火险推理模型 (fire_risk_v1) ...')
    X, y = build_fire_dataset()
    X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42, stratify=y)
    model = RandomForestClassifier(n_estimators=120, max_depth=8, random_state=42, n_jobs=-1)
    model.fit(X_train, y_train)
    print(classification_report(y_test, model.predict(X_test), zero_division=0))
    joblib.dump(model, MODEL_DIR / 'fire_risk_v1.pkl')
    feature_names = ['temperature', 'humidity', 'wind_speed', 'pm25', 'rain_mm', 'soil_moisture']
    meta = {
        'feature_names': feature_names,
        'classes': list(model.classes_),
        'n_estimators': model.n_estimators,
        'accuracy': round(float((model.predict(X_test) == y_test).mean()), 4),
    }
    (MODEL_DIR / 'fire_risk_v1_meta.json').write_text(json.dumps(meta, ensure_ascii=False, indent=2), encoding='utf-8')
    print(f'    保存至 {MODEL_DIR / "fire_risk_v1.pkl"}  准确率={meta["accuracy"]:.2%}')


def train_camera_model():
    print('>>> 训练摄像头事件识别模型 (camera_event_v1) ...')
    X, y = build_camera_dataset()
    X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42, stratify=y)
    model = GradientBoostingClassifier(n_estimators=100, learning_rate=0.1, max_depth=4, random_state=42)
    model.fit(X_train, y_train)
    print(classification_report(y_test, model.predict(X_test), zero_division=0))
    joblib.dump(model, MODEL_DIR / 'camera_event_v1.pkl')
    meta = {
        'feature_names': ['confidence', 'smoke_score', 'hour', 'species_code'],
        'classes': list(model.classes_),
        'n_estimators': model.n_estimators,
        'accuracy': round(float((model.predict(X_test) == y_test).mean()), 4),
    }
    (MODEL_DIR / 'camera_event_v1_meta.json').write_text(json.dumps(meta, ensure_ascii=False, indent=2), encoding='utf-8')
    print(f'    保存至 {MODEL_DIR / "camera_event_v1.pkl"}  准确率={meta["accuracy"]:.2%}')


def main():
    train_fire_model()
    train_camera_model()
    print('\n✅ 两个模型训练完成，已保存到 ml_models/')


if __name__ == '__main__':
    main()
