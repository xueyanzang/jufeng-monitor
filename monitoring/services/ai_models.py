"""
================================================================================
鹫峰林场智能监测系统 — AI推理服务层
支持三种真实AI模型 + 传统火险模型，全部零训练、开箱即用

模型清单：
  fire_risk_v1      传统加权火险模型（始终可用，无需额外依赖）
  clip_fire          CLIP 零样本火灾/烟雾检测（需 pip install open-clip-torch）
  clip_animal        CLIP 零样本野生动物检测
  clip_scene         CLIP 零样本林场场景分类
  clip_full          CLIP 全维度林场分析
  yolo_detect        YOLOv8n 目标检测 — 人员/鸟类/车辆
  anomaly_iforest    IsolationForest 传感器异常检测（需 scikit-learn）
================================================================================
"""
import json
import logging
import os
import ssl
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Optional, Dict, List, Any

import numpy as np
from django.conf import settings

logger = logging.getLogger(__name__)

# ======== 修复学校网络SSL证书问题（HuggingFace下载需要）========
_ssl_fixed = False

def _fix_ssl():
    global _ssl_fixed
    if _ssl_fixed:
        return
    _ssl_fixed = True
    os.environ.setdefault('HF_ENDPOINT', 'https://hf-mirror.com')
    os.environ.setdefault('CURL_CA_BUNDLE', '')
    os.environ.setdefault('SSL_CERT_FILE', '')
    ssl._create_default_https_context = ssl._create_unverified_context
    try:
        import httpx
        _orig = httpx.Client.__init__
        httpx.Client.__init__ = lambda self, *a, **kw: _orig(self, *a, **{**kw, 'verify': False})
        _orig_async = httpx.AsyncClient.__init__
        httpx.AsyncClient.__init__ = lambda self, *a, **kw: _orig_async(self, *a, **{**kw, 'verify': False})
    except ImportError:
        pass

_fix_ssl()

# ==============================================================================
# 数据结构
# ==============================================================================

@dataclass(frozen=True)
class InferenceResult:
    model_key: str
    model_name: str
    label: str
    score: float
    detail: dict

# ==============================================================================
# 第一部分：模型注册中心（向后兼容原有接口）
# ==============================================================================

def _default_registry() -> dict:
    return {
        'fire_risk_v1': {
            'name': '传感器：火险等级评估',
            'type': 'tabular-risk',
            'description': '基于温度、湿度、风速、PM2.5等传感器数据的加权火险评估，无需额外依赖',
            'requires_gpu': False,
            'thresholds': {'medium': 45, 'high': 62, 'critical': 78},
            'weights': {
                'temperature': 1.25,
                'wind_speed': 5.5,
                'pm25': 0.32,
                'smoke_score': 30,
                'humidity': -0.48,
                'rain_mm': -4.5,
                'soil_moisture': -0.22,
            },
            'sample': {
                'temperature': 35.2,
                'humidity': 28,
                'wind_speed': 4.1,
                'pm25': 82,
                'rain_mm': 0,
                'soil_moisture': 16,
                'smoke_score': 0.35,
            },
        },
        'clip_fire': {
            'name': '图像：火灾与烟雾监控',
            'type': 'clip-image',
            'description': '基于OpenAI CLIP ViT-B-32，用自然语言判断图片中是否有火灾或烟雾，无需任何训练数据',
            'requires_gpu': False,
            'model_tag': 'ViT-B-32',
            'requires': ['open-clip-torch', 'torch'],
            'sample': {},
        },
        'clip_animal': {
            'name': '图像：野生动物识别',
            'type': 'clip-image',
            'description': '检测野猪、鹿、鸟类、松鼠、人员等林场常见目标',
            'requires_gpu': False,
            'model_tag': 'ViT-B-32',
            'requires': ['open-clip-torch', 'torch'],
            'sample': {},
        },
        'clip_scene': {
            'name': '图像：林场地形与场景分析',
            'type': 'clip-image',
            'description': '分类森林类型：密林/步道/草地/溪流/砍伐区/道路等',
            'requires_gpu': False,
            'model_tag': 'ViT-B-32',
            'requires': ['open-clip-torch', 'torch'],
            'sample': {},
        },
        'clip_full': {
            'name': '图像：全维度综合扫描',
            'type': 'clip-image',
            'description': '同时执行火灾检测 + 动物检测 + 场景分类，一键输出完整林场分析报告',
            'requires_gpu': False,
            'model_tag': 'ViT-B-32',
            'requires': ['open-clip-torch', 'torch'],
            'sample': {},
        },
        'yolo_detect': {
            'name': '图像：人员与车辆定位检测',
            'type': 'yolo-image',
            'description': '检测图片中的人员、鸟类、车辆等80类COCO目标，返回检测框坐标和标注图片',
            'requires_gpu': False,
            'model_tag': 'yolov8n.pt',
            'requires': ['ultralytics', 'torch'],
            'sample': {},
        },
        'anomaly_iforest': {
            'name': '传感器：设备异常与故障排查',
            'type': 'tabular-anomaly',
            'description': '无监督异常检测，自动发现温度/湿度/PM2.5等传感器数据的异常模式',
            'requires_gpu': False,
            'requires': ['scikit-learn'],
            'sample': {
                'sensor_data': [
                    [25.0, 65.0, 50000, 35.0, 3.0, 1013.0],
                    [26.0, 62.0, 52000, 32.0, 2.5, 1012.5],
                    [24.5, 68.0, 48000, 38.0, 2.0, 1013.5],
                ],
            },
        },
        'camera_event_v1': {
            'name': '摄像头：事件规则分类器',
            'type': 'camera-event',
            'description': '基于烟雾评分与物种标签的规则分类器，自动判断告警等级并写入事件记录',
            'requires_gpu': False,
            'sample': {
                'camera_id': 'CAM-01',
                'region': '南坡样地',
                'species': '烟火疑似',
                'confidence': 0.87,
                'smoke_score': 0.73,
                'event_type': 'safety',
                'frame_path': '',
            },
        },
    }


def ensure_registry(force: bool = False) -> Path:
    import stat
    path = Path(settings.MODEL_REGISTRY_PATH)
    path.parent.mkdir(parents=True, exist_ok=True)
    if force or not path.exists():
        if path.exists():
            path.chmod(path.stat().st_mode | stat.S_IWRITE)
        path.write_text(
            json.dumps(_default_registry(), ensure_ascii=False, indent=2),
            encoding='utf-8',
        )
    return path


def load_registry() -> dict:
    return json.loads(ensure_registry().read_text(encoding='utf-8'))


def model_choices():
    registry = load_registry()
    return [(key, value['name']) for key, value in registry.items()]


def sample_payload(model_key: str) -> str:
    registry = load_registry()
    sample = registry[model_key].get('sample', {})
    return json.dumps(sample, ensure_ascii=False, indent=2)


# ==============================================================================
# 第二部分：CLIP 模型加载器（懒加载单例）
# ==============================================================================

_clip_instance = None


def _get_clip():
    """获取CLIP模型单例（首次调用时自动下载~600MB，之后缓存）"""
    global _clip_instance
    if _clip_instance is not None:
        return _clip_instance

    _fix_ssl()
    import torch
    import open_clip

    model_name = 'ViT-B-32'
    logger.info(f'[CLIP] 加载模型 {model_name} (首次运行会下载约600MB权重)...')
    t0 = time.time()

    device = torch.device('cuda' if torch.cuda.is_available() else 'cpu')
    clip_weight_path = os.path.join(settings.BASE_DIR, 'ml_models', 'open_clip_pytorch_model.bin')

    # 强制读取本地文件，彻底断开网络依赖
    model, _, preprocess = open_clip.create_model_and_transforms(
        model_name, pretrained=clip_weight_path
    )
    tokenizer = open_clip.get_tokenizer(model_name)
    model.to(device)
    model.eval()

    _clip_instance = {
        'model': model,
        'preprocess': preprocess,
        'tokenizer': tokenizer,
        'device': device,
    }
    logger.info(f'[CLIP] 加载完成，耗时 {time.time() - t0:.1f}s，设备: {device}')
    return _clip_instance


def _clip_classify(image_bytes: bytes, text_labels: List[str]) -> dict:
    """
    CLIP 零样本分类核心函数

    参数:
        image_bytes: 图片二进制数据
        text_labels: 文字描述列表

    返回:
        {'scores': {label: prob, ...}, 'best_match': str, 'best_score': float}
    """
    from PIL import Image
    from io import BytesIO
    import torch

    clip = _get_clip()
    model = clip['model']
    preprocess = clip['preprocess']
    tokenizer = clip['tokenizer']
    device = clip['device']

    # 加载图片
    pil_img = Image.open(BytesIO(image_bytes)).convert('RGB')
    img_tensor = preprocess(pil_img).unsqueeze(0).to(device)

    # Tokenize文字
    text_tokens = tokenizer(text_labels).to(device)

    # 推理
    with torch.no_grad():
        img_feat = model.encode_image(img_tensor)
        text_feat = model.encode_text(text_tokens)
        img_feat = img_feat / img_feat.norm(dim=-1, keepdim=True)
        text_feat = text_feat / text_feat.norm(dim=-1, keepdim=True)
        logits = (img_feat @ text_feat.T) * 100
        probs = logits.softmax(dim=-1)[0]

    scores = {text_labels[i]: round(probs[i].item(), 6) for i in range(len(text_labels))}
    scores_sorted = dict(sorted(scores.items(), key=lambda x: x[1], reverse=True))
    best = list(scores_sorted.keys())[0]

    return {
        'scores': scores_sorted,
        'best_match': best,
        'best_score': scores_sorted[best],
    }


# ==============================================================================
# 第三部分：各模型推理函数
# ==============================================================================

def _infer_clip_fire(image_bytes: bytes) -> dict:
    """CLIP 火灾/烟雾检测"""
    labels = [
        "a forest fire with visible flames and burning trees",
        "thick gray or black smoke from a forest fire",
        "a normal healthy forest, green trees, no fire at all",
        "a sunset or sunrise with orange sky that may look like fire",
    ]
    label_keys = ['火焰', '烟雾', '正常森林', '晚霞假警报']
    result = _clip_classify(image_bytes, labels)

    fire_score = result['scores'][labels[0]]
    smoke_score = result['scores'][labels[1]]

    alert = (fire_score > 0.25 or smoke_score > 0.25)
    if fire_score > smoke_score and alert:
        alert_type = '火灾'
    elif alert:
        alert_type = '烟雾'
    else:
        alert_type = None

    return {
        'scores': {label_keys[i]: result['scores'][labels[i]] for i in range(len(labels))},
        'best_match': label_keys[list(labels).index(result['best_match'])] if result['best_match'] in labels else result['best_match'],
        'best_score': result['best_score'],
        'alert': alert,
        'alert_type': alert_type,
    }


def _infer_clip_animal(image_bytes: bytes) -> dict:
    """CLIP 野生动物检测"""
    labels = [
        "a wild boar in the forest, pig-like animal",
        "a deer with antlers in the forest",
        "a squirrel on a tree trunk or branch",
        "a bird perched on a branch or flying in the forest",
        "a person hiking or walking in the forest",
        "a vehicle or car on a forest road",
        "no animal or person visible, only trees and plants",
    ]
    label_keys = ['野猪', '鹿', '松鼠', '鸟类', '人员', '车辆', '无人无动物']

    result = _clip_classify(image_bytes, labels)

    chinese_scores = {label_keys[i]: result['scores'][labels[i]] for i in range(len(labels))}
    result['scores'] = chinese_scores

    if result['best_match'] in labels:
        best_idx = labels.index(result['best_match'])
        result['best_match'] = label_keys[best_idx]

    result['alert_animals'] = [
        k for k, v in chinese_scores.items()
        if v > 0.25 and k in ['野猪']
    ]

    if 'scores_chinese' in result:
        del result['scores_chinese']

    return result


def _infer_clip_scene(image_bytes: bytes) -> dict:
    """CLIP 林场场景分类"""
    labels = [
        "dense natural forest with tall old trees, deep green canopy",
        "a forest hiking trail or walking path, dirt road",
        "a forest clearing or grassland meadow with wildflowers",
        "a mountain forest landscape with distant mountain views",
        "a forest stream, creek, or small river",
        "deforestation area with cut tree stumps and fallen logs",
        "a forest road suitable for vehicles",
    ]
    label_keys = ['密林', '步道', '林间草地', '山地远景', '溪流', '砍伐区域', '林间道路']

    result = _clip_classify(image_bytes, labels)

    chinese_scores = {label_keys[i]: result['scores'][labels[i]] for i in range(len(labels))}
    result['scores'] = chinese_scores

    if result['best_match'] in labels:
        best_idx = labels.index(result['best_match'])
        result['best_match'] = label_keys[best_idx]

    if 'scores_chinese' in result:
        del result['scores_chinese']

    return result


def _infer_clip_full(image_bytes: bytes) -> dict:
    """CLIP 全维度综合分析"""
    return {
        'fire': _infer_clip_fire(image_bytes),
        'animal': _infer_clip_animal(image_bytes),
        'scene': _infer_clip_scene(image_bytes),
    }


# ==============================================================================
# 第四部分：YOLOv8 目标检测
# ==============================================================================

_yolo_instance = None


def _get_yolo():
    """获取YOLOv8模型单例（直接加载本地 yolov8n.pt，彻底断网运行）"""
    global _yolo_instance
    if _yolo_instance is not None:
        return _yolo_instance

    from ultralytics import YOLO

    logger.info('[YOLO] 从本地加载 yolov8n.pt ...')
    t0 = time.time()

    yolo_weight_path = os.path.join(settings.BASE_DIR, 'ml_models', 'yolov8n.pt')
    _yolo_instance = YOLO(yolo_weight_path)

    logger.info(f'[YOLO] 加载完成，耗时 {time.time() - t0:.1f}s')
    return _yolo_instance


def _infer_yolo(image_bytes: bytes, conf_threshold: float = 0.4) -> dict:
    """YOLOv8 目标检测"""
    import cv2
    import base64

    model = _get_yolo()
    nparr = np.frombuffer(image_bytes, np.uint8)
    image = cv2.imdecode(nparr, cv2.IMREAD_COLOR)

    results = model(image, conf=conf_threshold, iou=0.45, verbose=False)

    detections = []
    alert_triggered = False
    alert_classes = ['person']

    for r in results:
        if r.boxes is None:
            continue
        boxes = r.boxes.xyxy.cpu().numpy()
        classes = [r.names[int(c)] for c in r.boxes.cls.cpu().numpy()]
        confs = r.boxes.conf.cpu().numpy()

        for bbox, cls_name, conf in zip(boxes, classes, confs):
            detections.append({
                'class': cls_name,
                'confidence': round(float(conf), 4),
                'bbox': {
                    'x1': round(float(bbox[0]), 1),
                    'y1': round(float(bbox[1]), 1),
                    'x2': round(float(bbox[2]), 1),
                    'y2': round(float(bbox[3]), 1),
                },
            })
            if cls_name in alert_classes:
                alert_triggered = True

    annotated_b64 = None
    if results and len(results) > 0 and results[0].boxes is not None:
        annotated_frame = results[0].plot(labels=True, boxes=True, conf=True, line_width=2)
        _, buffer = cv2.imencode('.jpg', annotated_frame)
        annotated_b64 = base64.b64encode(buffer).decode('utf-8')

    return {
        'detections': detections,
        'count': len(detections),
        'alert': alert_triggered,
        'annotated_image_base64': annotated_b64,
        'coco_classes_detected': list(set(d['class'] for d in detections)),
    }


# ==============================================================================
# 第五部分：摄像头事件规则分类器
# ==============================================================================

def _infer_camera_event_v1(payload: dict) -> dict:
    from django.utils import timezone
    from monitoring.models import CameraEvent

    smoke_score = float(payload.get('smoke_score', 0))
    species     = str(payload.get('species', ''))
    event_type  = str(payload.get('event_type', ''))
    camera_id   = str(payload.get('camera_id', ''))
    region      = str(payload.get('region', ''))
    confidence  = float(payload.get('confidence', 0))
    frame_path  = str(payload.get('frame_path', ''))

    is_fire_risk = smoke_score >= 0.6 or species == '烟火疑似'

    if is_fire_risk:
        risk_level = '高风险'
    elif event_type == 'wildlife':
        risk_level = '野生动物'
    else:
        risk_level = '正常'

    CameraEvent.objects.create(
        camera_id=camera_id,
        region=region,
        timestamp=timezone.now(),
        species=species,
        confidence=confidence,
        event_type=event_type,
        smoke_score=smoke_score,
        frame_path=frame_path,
    )

    return {
        'risk_level':  risk_level,
        'is_fire_risk': is_fire_risk,
        'smoke_score': round(smoke_score, 4),
        'species':     species,
        'event_type':  event_type,
        'confidence':  round(confidence, 4),
    }


# ==============================================================================
# 第六部分：IsolationForest 传感器异常检测
# ==============================================================================

_anomaly_model = None


def _get_anomaly_model():
    global _anomaly_model
    if _anomaly_model is not None:
        return _anomaly_model

    from sklearn.ensemble import IsolationForest

    _anomaly_model = IsolationForest(
        n_estimators=100,
        contamination=0.05,
        random_state=42,
        n_jobs=-1,
    )
    return _anomaly_model


def _infer_anomaly(payload: dict) -> dict:
    """
    传感器异常检测

    输入格式:
        {
            'sensor_data': [[t1,h1,l1,p1,w1,b1], [t2,h2,...], ...]
            或
            'temperature': [...], 'humidity': [...], ...

        列顺序: [温度(°C), 湿度(%), 光照(lux), PM2.5(μg/m³), 风速(m/s), 气压(hPa)]
    """
    model = _get_anomaly_model()

    if 'sensor_data' in payload:
        data = np.array(payload['sensor_data'])
    else:
        keys = ['temperature', 'humidity', 'light', 'pm25', 'wind_speed', 'pressure']
        columns = []
        for k in keys:
            vals = payload.get(k, [])
            if isinstance(vals, (int, float)):
                vals = [vals]
            columns.append(vals)
        min_len = min(len(c) for c in columns) if columns else 0
        data = np.array([c[:min_len] for c in columns]).T

    n_samples = len(data)

    model.fit(data)
    predictions = model.predict(data)
    anomaly_indices = np.where(predictions == -1)[0].tolist()
    scores = model.decision_function(data)

    return {
        'total_samples': n_samples,
        'anomaly_count': int(len(anomaly_indices)),
        'anomaly_rate': round(len(anomaly_indices) / max(n_samples, 1), 4),
        'anomaly_indices': anomaly_indices,
        'anomaly_scores': [round(float(s), 4) for s in scores],
        'predictions': predictions.tolist(),
    }


# ==============================================================================
# 第七部分：传统火险模型（加权评估）
# ==============================================================================

def _number(payload: dict, key: str, default: float = 0) -> float:
    return float(payload.get(key, default) or default)


def _infer_fire_risk(config: dict, payload: dict) -> dict:
    weights = config['weights']
    raw = 18
    contributions = {}
    for key, weight in weights.items():
        contribution = _number(payload, key) * weight
        contributions[key] = round(contribution, 2)
        raw += contribution
    score = max(0, min(100, raw))
    t = config['thresholds']
    label = '低火险'
    if score >= t['critical']:
        label = '极高火险'
    elif score >= t['high']:
        label = '高火险'
    elif score >= t['medium']:
        label = '中火险'
    return {
        'risk_score': round(score, 2),
        'risk_label': label,
        'contributions': contributions,
        'advice': (
            '建议立即复核摄像头画面并提高巡护频次。'
            if score >= t['high']
            else '保持常规监测，持续关注湿度和风速变化。'
        ),
    }


# ==============================================================================
# 第八部分：统一推理入口
# ==============================================================================

def infer(model_key: str, payload: dict, image_bytes: Optional[bytes] = None) -> InferenceResult:
    """
    统一AI推理入口

    参数:
        model_key: 模型标识符 (如 'fire_risk_v1', 'clip_fire', 'yolo_detect' 等)
        payload: JSON字典 — 传感器数据/配置
        image_bytes: 图片二进制数据 — CLIP和YOLO模型需要

    返回:
        InferenceResult
    """
    registry = load_registry()
    if model_key not in registry:
        raise ValueError(f'未知模型：{model_key}。可用模型：{list(registry.keys())}')

    config = registry[model_key]
    model_type = config['type']
    model_name = config['name']

    if model_type == 'tabular-risk':
        detail = _infer_fire_risk(config, payload)
        label = detail['risk_label']
        score = round(detail['risk_score'] / 100, 4)
        return InferenceResult(model_key, model_name, label, score, detail)

    if model_type == 'clip-image':
        if not image_bytes:
            raise ValueError(f'{model_name} 需要上传图片文件')
        if model_key == 'clip_fire':
            detail = _infer_clip_fire(image_bytes)
        elif model_key == 'clip_animal':
            detail = _infer_clip_animal(image_bytes)
        elif model_key == 'clip_scene':
            detail = _infer_clip_scene(image_bytes)
        elif model_key == 'clip_full':
            detail = _infer_clip_full(image_bytes)
        else:
            raise ValueError(f'未实现的CLIP模型：{model_key}')
        label = detail.get('alert_type') or detail.get('best_match', '完成')
        score = detail.get('best_score', 0)
        return InferenceResult(model_key, model_name, label, score, detail)

    if model_type == 'yolo-image':
        if not image_bytes:
            raise ValueError(f'{model_name} 需要上传图片文件')
        detail = _infer_yolo(image_bytes)
        label = f"检测到{detail['count']}个目标"
        score = 1.0 if detail['count'] > 0 else 0
        return InferenceResult(model_key, model_name, label, score, detail)

    if model_type == 'tabular-anomaly':
        detail = _infer_anomaly(payload)
        label = f"{detail['anomaly_count']}个异常点" if detail['anomaly_count'] > 0 else '数据正常'
        score = 1.0 - detail['anomaly_rate']
        return InferenceResult(model_key, model_name, label, score, detail)

    if model_type == 'camera-event':
        detail = _infer_camera_event_v1(payload)
        label = f'{detail["risk_level"]} — {detail["species"]}（烟雾评分 {detail["smoke_score"]:.2f}）'
        score = round(detail['smoke_score'], 4)
        return InferenceResult(model_key, model_name, label, score, detail)

    raise ValueError(f'不支持的模型类型：{model_type}')


# ==============================================================================
# 第九部分：便利函数（直接调用，不走InferenceResult）
# ==============================================================================

def clip_analyze_fire(image_bytes: bytes) -> dict:
    return _infer_clip_fire(image_bytes)


def clip_analyze_animal(image_bytes: bytes) -> dict:
    return _infer_clip_animal(image_bytes)


def clip_analyze_scene(image_bytes: bytes) -> dict:
    return _infer_clip_scene(image_bytes)


def clip_analyze_full(image_bytes: bytes) -> dict:
    return _infer_clip_full(image_bytes)


def yolo_detect(image_bytes: bytes, conf: float = 0.4) -> dict:
    return _infer_yolo(image_bytes, conf_threshold=conf)


def anomaly_detect(sensor_data: List[List[float]]) -> dict:
    return _infer_anomaly({'sensor_data': sensor_data})
