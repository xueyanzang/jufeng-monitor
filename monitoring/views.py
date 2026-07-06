from __future__ import annotations

import csv
import io
import json
import os
import tempfile
from datetime import datetime, timedelta
from urllib.parse import urlencode

from django.contrib import messages
from django.utils import timezone
from django.contrib.auth import login
from django.contrib.auth.decorators import login_required
from django.contrib.auth.models import Group, User
from django.core.cache import cache as dj_cache
from django.http import JsonResponse
from django.shortcuts import redirect, render
from django.urls import reverse
from django.core.paginator import Paginator, EmptyPage, PageNotAnInteger

from .forms import AiInferenceForm, CameraEventForm, HdfsBusinessUploadForm, HdfsTextForm, HdfsUpdateForm, HdfsUploadForm, ProcessingForm, RegisterForm, SensorReadingForm
from django.db.models import Avg, Count, Max, Min, OuterRef, Q, Subquery
from django.db.models.functions import ExtractHour

from .models import (
    AiInference, AlertRecord, CameraEvent, HdfsArtifact, IntegrationEvent,
    MonitorStation, PatrolTask, ProcessingRun, SensorReading, TuningExperiment,
)
from .services.ai_models import infer, model_choices as ai_model_choices, sample_payload
from .services.charts import kpi, normalize
from .services.demo_data import sync_artifact, ensure_demo_data
from .services.hdfs_client import create_hdfs_client, hdfs_backend_status
from .services.mapreduce import JOB_REGISTRY, append_camera_row, append_sensor_row, read_csv_from_hdfs, run_all_jobs, run_job


def register(request):
    if request.method == 'POST':
        form = RegisterForm(request.POST)
        if form.is_valid():
            user = form.save()
            role = form.cleaned_data['role']
            group, _ = Group.objects.get_or_create(name=role)
            user.groups.add(group)
            login(request, user)
            messages.success(request, f'注册成功，角色：{role}，已进入监测系统。')
            return redirect('dashboard')
    else:
        form = RegisterForm()
    return render(request, 'registration/register.html', {'form': form})


# ── 角色体系 ──────────────────────────────────────────────────────────────────

_ALL_ROLES    = frozenset({'系统管理员', '林场管理员', '安全巡护员', '科研人员', '普通用户'})
_FIELD_ROLES  = frozenset({'系统管理员', '林场管理员', '安全巡护员', '科研人员'})
_RESEARCH     = frozenset({'系统管理员', '林场管理员', '科研人员'})
_MANAGER      = frozenset({'系统管理员', '林场管理员'})
_ADMIN_ONLY   = frozenset({'系统管理员'})


def _role_name(user) -> str:
    if user.is_superuser or user.is_staff:
        return '系统管理员'
    group = user.groups.first()
    return group.name if group else '普通用户'


def _check_role(request, allowed: frozenset):
    role = _role_name(request.user)
    if role not in allowed:
        messages.warning(request, f'您的角色（{role}）无权访问该功能，已返回总览页。')
        return redirect('dashboard')
    return None


def _base_context(request) -> dict:
    return {
        'role_name': _role_name(request.user),
        'now_label': datetime.now().strftime('%Y-%m-%d %H:%M'),
        'backend_status': hdfs_backend_status(),
    }


# ── 文件业务标注映射 ──────────────────────────────────────────────────────────

_BUSINESS_LABELS: list[tuple[str, str, str]] = [
    ('/raw/sensor_readings.csv',  '📡 传感器原始读数 — 所有MapReduce分析的数据源',        'raw'),
    ('/raw/camera_events.csv',    '📷 摄像头识别事件 — AI推理与物种统计的数据源',           'raw'),
    ('daily_weather',             '🌤 每日气象摘要 — 对应可视化「气温折线图」和「PM2.5柱状图」', 'output'),
    ('pm25_distribution',         '💨 PM2.5等级分布 — 对应可视化「PM2.5等级饼图」',        'output'),
    ('fire_risk',                 '🔥 区域火险统计 — 对应可视化「火险柱状图」',             'output'),
    ('station_anomaly',           '⚠ 站点异常统计 — 各站点超阈值异常次数',                 'output'),
    ('species',                   '🐾 物种活动统计 — 对应可视化「物种环形图」',             'output'),
    ('alert',                     '🚨 预警等级分布 — 对应可视化「预警环形图」',             'output'),
    ('hourly',                    '⏱ 小时数据量 — 对应可视化「数据量面积图」',             'output'),
    ('soil',                      '💧 土壤湿度与降雨 — 对应可视化「土壤双轴图」',           'output'),
    ('monthly_weather',           '📅 月度气象统计 — 对应可视化「月度多维折线图」',           'output'),
    ('station_summary',           '📡 站点综合指标 — 对应可视化「站点雷达图」',               'output'),
]

_REQUIRED_WEATHER_COLUMNS = ['timestamp', 'station_id', 'temperature', 'humidity', 'pm25']
_REQUIRED_CAMERA_COLUMNS  = ['timestamp', 'camera_id', 'species', 'confidence', 'event_type']


def _format_size(size_bytes: int) -> str:
    try:
        b = int(size_bytes)
    except (TypeError, ValueError):
        return str(size_bytes)
    if b < 1024:
        return f'{b} B'
    elif b < 1048576:
        return f'{b / 1024:.1f} KB'
    elif b < 1073741824:
        return f'{b / 1048576:.1f} MB'
    else:
        return f'{b / 1073741824:.1f} GB'


def _business_label_for(path: str) -> tuple[str, str]:
    if path.startswith('/raw/'):
        cat = 'raw'
    elif path.startswith('/outputs/'):
        cat = 'output'
    elif path.startswith('/docs/'):
        cat = 'manual'
    else:
        cat = 'manual'
    for keyword, label, _ in _BUSINESS_LABELS:
        if keyword.startswith('/'):
            if path == keyword:
                return (cat, label)
        elif keyword in path:
            return (cat, label)
    if cat == 'raw':
        return ('raw', '📡 用户上传数据')
    elif cat == 'output':
        return ('output', '📊 分析结果')
    else:
        return ('manual', '📄 研究文档')


def _validate_csv_columns(uploaded_file, required_columns: list[str]) -> tuple[bool, list[str], int]:
    try:
        raw = uploaded_file.read().decode('utf-8-sig')
        uploaded_file.seek(0)
        reader = csv.reader(io.StringIO(raw))
        headers = [h.strip() for h in next(reader)]
        row_count = sum(1 for _ in reader)
        missing = [col for col in required_columns if col not in headers]
        return len(missing) == 0, missing, row_count
    except Exception:
        return False, ['无法解析CSV文件'], 0


def _file_cards(search: str = '', category: str = '') -> list[dict]:
    client = create_hdfs_client()
    files = []
    for info in client.list_files():
        if search and search.lower() not in info.path.lower():
            continue
        cat, label = _business_label_for(info.path)
        if category and category != 'all' and cat != category:
            continue
        filename = info.path.rsplit('/', 1)[-1] if '/' in info.path else info.path
        if filename == '_SUCCESS':
            continue
        dir_path = info.path.rsplit('/', 1)[0] + '/' if '/' in info.path else '/'
        files.append({
            'path': info.path,
            'url_path': client.clean_path(info.path),
            'filename': filename,
            'dir_path': dir_path,
            'size': info.size,
            'size_display': _format_size(info.size),
            'content_type': info.content_type,
            'checksum': info.checksum,
            'category': cat,
            'business_label': label,
        })
    return files


def _save_processing_run(result, user) -> ProcessingRun:
    return ProcessingRun.objects.create(
        job_name=result.job.name,
        job_key=result.job.key,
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


@login_required
def dashboard(request):
    # KPI 统计结果 60 秒内复用缓存，避免每次都在 84 万行上做聚合
    kpi_cache = dj_cache.get('dashboard_kpi_stats')
    if kpi_cache is None:
        sensor_count = SensorReading.objects.count()
        camera_count = CameraEvent.objects.count()
        high_alert_count = SensorReading.objects.filter(alert_level='高风险').count()
        valid_qs = SensorReading.objects.filter(fire_risk__lte=100, temperature__gt=-50, temperature__lt=60)
        agg = valid_qs.aggregate(max_risk=Max('fire_risk'), avg_temp=Avg('temperature'))
        kpi_cache = {
            'sensor_count': sensor_count,
            'camera_count': camera_count,
            'high_alert_count': high_alert_count,
            'agg': agg,
        }
        dj_cache.set('dashboard_kpi_stats', kpi_cache, 60)
    sensor_count = kpi_cache['sensor_count']
    camera_count = kpi_cache['camera_count']
    high_alert_count = kpi_cache['high_alert_count']
    agg = kpi_cache['agg']
    context = _base_context(request)
    file_cards = dj_cache.get('hdfs_file_cards')
    if file_cards is None:
        file_cards = _file_cards()
        dj_cache.set('hdfs_file_cards', file_cards, 300)
    context['files'] = file_cards[:4]
    context['kpis'] = [
        kpi('传感器记录', f'{sensor_count:,}', '365 天 / 8 个监测站', icon='bi-thermometer-half', color='green'),
        kpi('摄像头事件', f'{camera_count:,}', '4 个视频点位', icon='bi-camera-video', color='blue'),
        kpi('最高火险指数', f'{agg["max_risk"] or 0:.1f}', f'高风险样本 {high_alert_count:,} 条', icon='bi-fire', color='red'),
        kpi('平均气温', f'{agg["avg_temp"] or 0:.1f} ℃', '数据库全量聚合', icon='bi-thermometer', color='orange'),
    ]
    context['recent_runs'] = ProcessingRun.objects.all()[:5]
    context['recent_ai'] = AiInference.objects.all()[:5]
    role = _role_name(request.user)
    if role in ('安全巡护员', '林场管理员', '系统管理员'):
        fire_qs = (
            SensorReading.objects.filter(alert_level='高风险')
            .order_by('-timestamp')
            .values('station__station_id', 'station__region', 'fire_risk', 'alert_level', 'timestamp')[:5]
        )
        context['fire_alerts'] = [
            {
                'station_id': r['station__station_id'],
                'region':     r['station__region'],
                'fire_risk':  round(r['fire_risk'], 1),
                'alert_level': r['alert_level'],
                'timestamp':  r['timestamp'].strftime('%m-%d %H:%M'),
            }
            for r in fire_qs
        ]
        context['smoke_alerts'] = (
            CameraEvent.objects.filter(species='烟火疑似').order_by('-timestamp')[:3]
        )
        context['recent_alerts'] = (
            AlertRecord.objects.select_related('station')
            .order_by('-created_at')[:8]
        )
    if role == '普通用户':
        week_ago = timezone.now() - timedelta(days=7)
        week_qs = SensorReading.objects.filter(timestamp__gte=week_ago)
        agg7 = week_qs.aggregate(avg_temp=Avg('temperature'), avg_pm25=Avg('pm25'))
        total7 = week_qs.count()
        high7  = week_qs.filter(alert_level='高风险').count()
        ratio  = high7 / total7 if total7 > 0 else 0
        context['public_card'] = {
            'avg_temp':      round(agg7['avg_temp'] or 0, 1),
            'avg_pm25':      round(agg7['avg_pm25'] or 0, 1),
            'alert_summary': '正常' if ratio < 0.05 else '注意',
        }

    # 地图：监测站最新状态（Subquery 单次查询，避免 N+1）
    _latest_sr = SensorReading.objects.filter(station=OuterRef('pk')).order_by('-timestamp')
    stations_qs = MonitorStation.objects.annotate(
        lat_fire_risk=Subquery(_latest_sr.values('fire_risk')[:1]),
        lat_alert_level=Subquery(_latest_sr.values('alert_level')[:1]),
        lat_temperature=Subquery(_latest_sr.values('temperature')[:1]),
        lat_humidity=Subquery(_latest_sr.values('humidity')[:1]),
    )
    station_map_data = [
        {
            'station_id':  st.station_id,
            'name':        st.name,
            'region':      st.region,
            'lat':         st.latitude,
            'lng':         st.longitude,
            'fire_risk':   round(st.lat_fire_risk, 1)   if st.lat_fire_risk   is not None else 0,
            'alert_level': st.lat_alert_level             if st.lat_alert_level else '正常',
            'temperature': round(st.lat_temperature, 1)  if st.lat_temperature is not None else 0,
            'humidity':    round(st.lat_humidity, 1)     if st.lat_humidity    is not None else 0,
        }
        for st in stations_qs
    ]
    import json as _json
    context['station_map_json'] = _json.dumps(station_map_data, ensure_ascii=False)

    return render(request, 'monitoring/dashboard.html', context)


@login_required
def hdfs_browser(request):
    role = _role_name(request.user)
    # ── 普通用户：仅展示数据概览卡片 ──
    if role == '普通用户':
        known_paths = {'/raw/sensor_readings.csv', '/raw/camera_events.csv'}
        data_summary = [
            {'name': '传感器原始数据', 'desc': '8个监测站 · 365天 · 5分钟采样', 'icon': '🌡️'},
            {'name': '摄像头事件数据', 'desc': '4个视频点位 · 物种识别 · 烟火检测', 'icon': '📷'},
        ]
        for artifact in HdfsArtifact.objects.all():
            if artifact.path not in known_paths:
                data_summary.append({
                    'name': artifact.path.rsplit('/', 1)[-1],
                    'desc': '数据文件',
                    'icon': '📁',
                })
        ctx = _base_context(request)
        ctx['data_summary'] = data_summary
        return render(request, 'monitoring/hdfs.html', ctx)

    # ── GET 参数 ──
    search   = request.GET.get('search', '').strip()
    category = request.GET.get('filter', 'all').strip()
    client   = create_hdfs_client()

    # ── POST 处理：三种业务上传场景 + 批量删除 + 单文件删除 ──
    if request.method == 'POST':
        form_kind = request.POST.get('form_kind', '')

        if form_kind == 'batch_delete':
            if role not in _MANAGER:
                messages.error(request, '您没有删除权限。')
                return redirect('hdfs_browser')
            paths = request.POST.getlist('selected_paths')
            if not paths:
                messages.warning(request, '未选中任何文件。')
                return redirect('hdfs_browser')
            deleted_count = 0
            for p in paths:
                try:
                    client.delete(p)
                    HdfsArtifact.objects.filter(path=p).delete()
                    deleted_count += 1
                except Exception:
                    pass
            dj_cache.delete('hdfs_file_cards')
            messages.success(request, f'✅ 已批量删除 {deleted_count} 个文件。')
            return redirect('hdfs_browser')

        if form_kind == 'row_delete':
            if role not in _MANAGER:
                messages.error(request, '您没有删除权限。')
                return redirect('hdfs_browser')
            del_path = request.POST.get('delete_path', '')
            if del_path:
                try:
                    client.delete(del_path)
                    HdfsArtifact.objects.filter(path=del_path).delete()
                    dj_cache.delete('hdfs_file_cards')
                    messages.success(request, f'✅ 已删除：{del_path}')
                except Exception:
                    messages.error(request, f'删除失败：{del_path}')
            return redirect('hdfs_browser')

        upload_form = HdfsBusinessUploadForm(request.POST, request.FILES)
        if upload_form.is_valid():
            uploaded_file = upload_form.cleaned_data['file']
            if form_kind == 'weather':
                ok, missing, row_count = _validate_csv_columns(uploaded_file, _REQUIRED_WEATHER_COLUMNS)
                if not ok:
                    messages.error(request, f'❌ 列名校验失败，缺少必选列：{", ".join(missing)}。请使用标准气象数据模板。')
                    return redirect('hdfs_browser')
                dest_path = f'/raw/{uploaded_file.name}'
            elif form_kind == 'camera':
                ok, missing, row_count = _validate_csv_columns(uploaded_file, _REQUIRED_CAMERA_COLUMNS)
                if not ok:
                    messages.error(request, f'❌ 列名校验失败，缺少必选列：{", ".join(missing)}。请使用标准摄像头数据模板。')
                    return redirect('hdfs_browser')
                dest_path = f'/raw/{uploaded_file.name}'
            elif form_kind == 'document':
                row_count = 0
                dest_path = f'/docs/{uploaded_file.name}'
            else:
                messages.error(request, '未知的上传类型。')
                return redirect('hdfs_browser')
            client.put_bytes(dest_path, uploaded_file.read())
            sync_artifact(dest_path, owner=request.user)
            dj_cache.delete('hdfs_file_cards')
            if row_count > 0:
                messages.success(request, f'✅ 已导入 HDFS：{dest_path}（共 {row_count:,} 行数据）')
            else:
                messages.success(request, f'✅ 文件已上传到 HDFS：{dest_path}')
            return redirect('hdfs_browser')
        else:
            messages.error(request, '上传失败，请检查文件格式。')
            return redirect('hdfs_browser')

    # ── 概览统计 ──
    base_cards = _file_cards()
    raw_count    = sum(1 for f in base_cards if f['category'] == 'raw')
    output_count = sum(1 for f in base_cards if f['category'] == 'output')
    doc_count    = sum(1 for f in base_cards if f['category'] == 'manual')
    raw_total_size = sum(f['size'] for f in base_cards if f['category'] == 'raw')
    db_sensor_count = SensorReading.objects.count()
    db_camera_count = CameraEvent.objects.count()
    overview = {
        'raw_count':    raw_count,
        'raw_size':     _format_size(raw_total_size),
        'output_count': output_count,
        'doc_count':    doc_count,
        'sensor_db':    f'{db_sensor_count:,}',
        'camera_db':    f'{db_camera_count:,}',
    }

    # ── 文件列表（三组独立分页，每组 20 条）──
    file_cards = _file_cards(search=search, category=category)
    grouped: dict[str, list[dict]] = {'raw': [], 'output': [], 'manual': []}
    for f in file_cards:
        grouped.setdefault(f['category'], []).append(f)

    GROUP_META = {
        'raw':    {'key': 'raw',    'icon': '📡', 'title': '原始数据',
                   'desc': '/raw/ 目录 — MapReduce 与 AI 推理的数据源'},
        'output': {'key': 'output', 'icon': '📊', 'title': '分析结果',
                   'desc': '/outputs/mapreduce 目录 — 各作业的 JSON 输出'},
        'manual': {'key': 'manual', 'icon': '📄', 'title': '研究文档',
                   'desc': '/docs/ 目录 — 科研资料与实验报告'},
    }
    PAGE_PARAM_MAP = {'raw': 'raw_page', 'output': 'output_page', 'manual': 'manual_page'}
    group_pages: dict[str, dict] = {}
    for key in ['raw', 'output', 'manual']:
        files = grouped.get(key, [])
        paginator = Paginator(files, 20)
        page_num  = request.GET.get(PAGE_PARAM_MAP[key])
        try:
            page_obj = paginator.page(page_num)
        except (PageNotAnInteger, EmptyPage):
            page_obj = paginator.page(1)
        group_pages[key] = {
            'meta':       GROUP_META[key],
            'files':      files,
            'page_obj':   page_obj,
            'count':      len(files),
            'page_param': PAGE_PARAM_MAP[key],
        }

    context = _base_context(request)
    context.update({
        'overview':    overview,
        'group_pages': group_pages,
        'total_count': len(file_cards),
        'search':      search,
        'filter':      category,
        'can_delete':  role in _MANAGER,
        'upload_form': HdfsBusinessUploadForm(),
    })
    return render(request, 'monitoring/hdfs.html', context)


@login_required
def hdfs_download(request, hdfs_path):
    denied = _check_role(request, _RESEARCH)
    if denied:
        return denied
    from django.http import HttpResponse
    client = create_hdfs_client()
    display_path = client.display_path(hdfs_path)
    filename = display_path.rsplit('/', 1)[-1] if '/' in display_path else display_path
    try:
        content = client.read_bytes(hdfs_path)
    except Exception:
        messages.error(request, f'无法读取文件：{display_path}')
        return redirect('hdfs_browser')
    response = HttpResponse(content, content_type='application/octet-stream')
    response['Content-Disposition'] = f'attachment; filename="{filename}"'
    response['Content-Length'] = str(len(content))
    return response


@login_required
def hdfs_detail(request, hdfs_path):
    denied = _check_role(request, _RESEARCH)
    if denied:
        return denied
    client = create_hdfs_client()
    display_path = client.display_path(hdfs_path)
    if request.method == 'POST' and request.POST.get('action') == 'delete':
        client.delete(hdfs_path)
        HdfsArtifact.objects.filter(path=display_path).delete()
        messages.success(request, 'HDFS 文件已删除。')
        return redirect('hdfs_browser')

    try:
        content = client.read_text(hdfs_path)
    except UnicodeDecodeError:
        content = '[二进制文件无法在页面中直接编辑]'
    form = HdfsUpdateForm(initial={'content': content})
    if request.method == 'POST' and request.POST.get('action') == 'update':
        form = HdfsUpdateForm(request.POST)
        if form.is_valid():
            client.put_text(hdfs_path, form.cleaned_data['content'])
            sync_artifact(hdfs_path, owner=request.user)
            messages.success(request, 'HDFS 文件内容已更新。')
            return redirect('hdfs_detail', hdfs_path=client.clean_path(hdfs_path))
    artifact = HdfsArtifact.objects.filter(path=display_path).first()

    # ── 预览增强：CSV 表格 / JSON 格式化 ──
    is_csv  = display_path.lower().endswith('.csv')
    is_json = display_path.lower().endswith('.json')
    preview_info = {'content': content, 'is_csv': is_csv, 'is_json': is_json}
    if is_csv and '[二进制' not in content:
        try:
            reader = csv.reader(io.StringIO(content))
            all_rows = list(reader)
            preview_info['csv_headers'] = all_rows[0] if all_rows else []
            preview_info['csv_body']    = all_rows[1:21] if len(all_rows) > 1 else []
            preview_info['csv_total']   = max(0, len(all_rows) - 1)
            preview_info['csv_more']    = preview_info['csv_total'] > 20
        except Exception:
            pass
    elif is_json and '[二进制' not in content:
        try:
            data = json.loads(content)
            preview_info['content'] = json.dumps(data, indent=2, ensure_ascii=False)
        except (json.JSONDecodeError, ValueError):
            pass

    file_size_display = _format_size(artifact.size) if artifact else '未知'

    context = _base_context(request)
    context['path']              = display_path
    context['form']              = form
    context['artifact']          = artifact
    context['preview']           = preview_info
    context['file_size_display'] = file_size_display
    return render(request, 'monitoring/hdfs_detail.html', context)


@login_required
def processing_center(request):
    denied = _check_role(request, _RESEARCH)
    if denied:
        return denied
    form = ProcessingForm(request.POST or None)
    if request.method == 'POST' and form.is_valid():
        job_key = form.cleaned_data['job_key']
        if job_key == '__all__':
            results = run_all_jobs()
            for result in results.values():
                _save_processing_run(result, request.user)
            # 重新计算后刷新 analytics 缓存
            dj_cache.delete('analytics_job_rows')
            messages.success(request, f'全部 {len(results)} 个 MapReduce 作业已完成。')
        else:
            result = run_job(job_key)
            _save_processing_run(result, request.user)
            dj_cache.delete('analytics_job_rows')
            messages.success(request, f'{result.job.name} 已完成，输出 {len(result.rows)} 行统计结果。')
        return redirect('processing')
    context = _base_context(request)
    context['form'] = form
    context['jobs'] = JOB_REGISTRY.values()

    f_keyword = request.GET.get('keyword', '').strip()
    runs_qs = ProcessingRun.objects.all().order_by('-created_at')
    if f_keyword:
        runs_qs = runs_qs.filter(job_name__icontains=f_keyword)
    filter_qs = urlencode({'keyword': f_keyword} if f_keyword else {})

    runs_paginator = Paginator(runs_qs, 20)
    runs_page_num = request.GET.get('runs_page')
    try:
        runs_page = runs_paginator.page(runs_page_num)
    except PageNotAnInteger:
        runs_page = runs_paginator.page(1)
    except EmptyPage:
        runs_page = runs_paginator.page(runs_paginator.num_pages)

    context['runs_page'] = runs_page
    context['f_keyword'] = f_keyword
    context['filter_qs'] = filter_qs
    return render(request, 'monitoring/processing.html', context)


@login_required
def ai_lab(request):
    denied = _check_role(request, _FIELD_ROLES)
    if denied:
        return denied
    if not dj_cache.get('demo_data_ready'):
        if not SensorReading.objects.exists():
            ensure_demo_data(owner=request.user)
        dj_cache.set('demo_data_ready', True, 86400)
    form = AiInferenceForm(request.POST or None, request.FILES or None)

    if request.method == 'POST':
        selected_key = request.POST.get('model_key')
    else:
        selected_key = request.GET.get('model') or form.fields['model_key'].choices[0][0]

    sample = sample_payload(selected_key) if selected_key else '{}'

    if request.method == 'POST' and form.is_valid():
        model_key = form.cleaned_data['model_key']
        payload = json.loads(form.cleaned_data['payload'] or '{}')

        image_bytes = None
        image_b64 = ''
        uploaded_file = form.cleaned_data.get('image')
        if uploaded_file:
            image_bytes = uploaded_file.read()
            import base64
            image_b64 = base64.b64encode(image_bytes).decode('utf-8')

        try:
            result = infer(model_key, payload, image_bytes=image_bytes)
        except ValueError as e:
            messages.error(request, str(e))
            context = {
                **_base_context(request),
                'form': form,
                'sample': sample,
                'records': AiInference.objects.all()[:15],
            }
            return render(request, 'monitoring/ai_lab.html', context)

        detail = result.detail

        if isinstance(detail, dict) and detail.get('annotated_image_base64'):
            image_b64 = detail['annotated_image_base64']

        AiInference.objects.create(
            model_name=result.model_name,
            model_key=model_key,
            input_json=payload,
            result_json=detail,
            label=result.label,
            score=result.score,
            image_base64=image_b64,
            created_by=request.user,
        )
        messages.success(request, f'{result.model_name} 推理完成：{result.label}。')
        return redirect(reverse('ai_lab') + '#result-panel')

    if request.method == 'POST' and not form.is_valid():
        for field_errors in form.errors.values():
            for error in field_errors:
                messages.error(request, error)

    context = {
        **_base_context(request),
        'form': form,
        'sample': sample,
        'selected_key': selected_key,
        'records': AiInference.objects.all()[:15],
    }
    return render(request, 'monitoring/ai_lab.html', context)


@login_required
def analytics(request):
    rows_cache = dj_cache.get('analytics_job_rows')
    computed_at = dj_cache.get('analytics_computed_at')
    was_cached = rows_cache is not None

    # 强制刷新参数：只有管理员手动触发才重新计算，普通访问不阻塞请求
    force_refresh = request.GET.get('refresh') == '1' and _role_name(request.user) in _MANAGER
    if rows_cache is None or force_refresh:
        # force=True：Django 缓存已失效时同步跳过模块级缓存，确保不返回脏数据
        raw = run_all_jobs(force=True)
        rows_cache = {k: v.rows for k, v in raw.items()}
        computed_at = datetime.now().strftime('%Y-%m-%d %H:%M')
        dj_cache.set('analytics_job_rows', rows_cache, 3600)
        dj_cache.set('analytics_computed_at', computed_at, 3600)
        was_cached = True

    context = _base_context(request)
    context['computed_at'] = computed_at or '—'

    daily = sorted(rows_cache['daily_weather'], key=lambda r: r['date'])[-30:]
    context['daily_date_range'] = (
        f"{daily[0]['date']} ~ {daily[-1]['date']}" if daily else '暂无数据'
    )
    context['chart_daily_temp'] = json.dumps({
        'dates': [r['date'] for r in daily],
        'values': [round(r['avg_temperature'], 2) for r in daily],
    }, ensure_ascii=False)
    context['chart_daily_pm25'] = json.dumps({
        'dates': [r['date'] for r in daily],
        'values': [round(r['avg_pm25'], 2) for r in daily],
    }, ensure_ascii=False)
    context['chart_pm25_dist'] = json.dumps(
        [{'name': r['category'], 'value': r['count']} for r in rows_cache['pm25_distribution']],
        ensure_ascii=False,
    )
    anomaly_rows = sorted(rows_cache['station_anomaly'], key=lambda r: r['station_id'])
    context['chart_station_anomaly'] = json.dumps({
        'stations': [r['station_id'] for r in anomaly_rows],
        'values': [r['anomaly_count'] for r in anomaly_rows],
    }, ensure_ascii=False)
    fire_rows = sorted(rows_cache['fire_risk'], key=lambda r: r['region'])
    context['chart_fire_risk'] = json.dumps({
        'regions': [r['region'] for r in fire_rows],
        'values': [round(r['avg_fire_risk'], 2) for r in fire_rows],
    }, ensure_ascii=False)
    hourly_rows = sorted(rows_cache['hourly'], key=lambda r: r['hour'])
    context['chart_hourly'] = json.dumps({
        'hours': [r['hour'] for r in hourly_rows],
        'values': [r['records'] for r in hourly_rows],
    }, ensure_ascii=False)
    context['chart_species'] = json.dumps(
        [{'name': r['species'], 'value': r['count']} for r in rows_cache['species']],
        ensure_ascii=False,
    )
    _alert_order = ['正常', '中风险', '高风险']
    _alert_map = {r['category']: r['count'] for r in rows_cache['alert']}
    context['chart_alert'] = json.dumps(
        [{'name': lvl, 'value': _alert_map.get(lvl, 0)} for lvl in _alert_order],
        ensure_ascii=False,
    )
    soil_rows = sorted(rows_cache['soil'], key=lambda r: r['region'])
    context['chart_soil'] = json.dumps({
        'regions': [r['region'] for r in soil_rows],
        'soil_values': [round(r['avg_soil_moisture'], 2) for r in soil_rows],
        'rain_values': [round(r['rain_total'], 2) for r in soil_rows],
    }, ensure_ascii=False)

    # 月度气象统计（新增）
    monthly_rows = sorted(rows_cache.get('monthly_weather', []), key=lambda r: r['month'])
    context['chart_monthly'] = json.dumps({
        'months': [r['month'] for r in monthly_rows],
        'avg_temp': [round(r['avg_temperature'], 2) for r in monthly_rows],
        'rain_total': [round(r['rain_total'], 2) for r in monthly_rows],
        'avg_fire_risk': [round(r['avg_fire_risk'], 2) for r in monthly_rows],
    }, ensure_ascii=False)

    # 站点综合雷达图（新增）
    station_rows = sorted(rows_cache.get('station_summary', []), key=lambda r: r['station_id'])
    context['chart_station_radar'] = json.dumps({
        'stations': [r['station_id'] for r in station_rows],
        'regions': [r['region'] for r in station_rows],
        'series': [
            {
                'name': r['station_id'],
                'region': r['region'],
                'values': [
                    round(r['avg_temperature'], 2),
                    round(r['avg_humidity'], 2),
                    round(r['avg_pm25'], 2),
                    round(r['avg_fire_risk'], 2),
                    round(r['avg_wind_speed'], 2),
                ],
            }
            for r in station_rows
        ],
    }, ensure_ascii=False)

    return render(request, 'monitoring/analytics.html', context)


@login_required
def tuning(request):
    denied = _check_role(request, _MANAGER)
    if denied:
        return denied
    f_keyword = request.GET.get('keyword', '').strip()
    experiments_qs = TuningExperiment.objects.all().order_by('-id')
    if f_keyword:
        experiments_qs = experiments_qs.filter(parameter__icontains=f_keyword)
    filter_qs = urlencode({'keyword': f_keyword} if f_keyword else {})

    experiments_paginator = Paginator(experiments_qs, 20)
    experiments_page_num = request.GET.get('experiments_page')
    try:
        experiments_page = experiments_paginator.page(experiments_page_num)
    except PageNotAnInteger:
        experiments_page = experiments_paginator.page(1)
    except EmptyPage:
        experiments_page = experiments_paginator.page(experiments_paginator.num_pages)

    items = [
        {
            'parameter': e.parameter,
            'baseline_value': e.baseline_value,
            'tuned_value': e.tuned_value,
            'baseline_metric': e.baseline_metric,
            'tuned_metric': e.tuned_metric,
            'improvement': e.improvement,
            'conclusion': e.conclusion,
        }
        for e in experiments_page.object_list
    ]
    context = _base_context(request)
    context['experiments'] = normalize(items, 'improvement')
    context['experiments_page'] = experiments_page
    context['f_keyword'] = f_keyword
    context['filter_qs'] = filter_qs
    return render(request, 'monitoring/tuning.html', context)


@login_required
def integration(request):
    denied = _check_role(request, _MANAGER)
    if denied:
        return denied
    f_keyword = request.GET.get('keyword', '').strip()
    f_result  = request.GET.get('result', '').strip()

    events_qs = IntegrationEvent.objects.all().order_by('-verified_at')
    if f_keyword:
        events_qs = events_qs.filter(
            Q(module__icontains=f_keyword) | Q(issue__icontains=f_keyword) | Q(owner_name__icontains=f_keyword)
        )
    if f_result:
        events_qs = events_qs.filter(result=f_result)

    filter_qs = urlencode({k: v for k, v in {'keyword': f_keyword, 'result': f_result}.items() if v})

    events_paginator = Paginator(events_qs, 20)
    events_page_num = request.GET.get('events_page')
    try:
        events_page = events_paginator.page(events_page_num)
    except PageNotAnInteger:
        events_page = events_paginator.page(1)
    except EmptyPage:
        events_page = events_paginator.page(events_paginator.num_pages)

    context = {
        **_base_context(request),
        'events_page': events_page,
        'f_keyword': f_keyword, 'f_result': f_result,
        'filter_qs': filter_qs,
    }
    return render(request, 'monitoring/integration.html', context)


@login_required
def patrol_dashboard(request):
    denied = _check_role(request, _FIELD_ROLES)
    if denied:
        return denied
    role = _role_name(request.user)
    today_date = timezone.now().date()
    today_start = timezone.now().replace(hour=0, minute=0, second=0, microsecond=0)

    hot_regions_qs = list(
        SensorReading.objects
        .filter(timestamp__gte=today_start, alert_level='高风险')
        .values('station__region', 'station__station_id')
        .annotate(alert_count=Count('id'))
        .order_by('-alert_count')[:8]
    )
    using_fallback = len(hot_regions_qs) == 0
    if using_fallback:
        # 演示数据为历史数据时，取数据集内最新一天的高风险记录作为兜底
        latest_ts = SensorReading.objects.aggregate(m=Max('timestamp'))['m']
        if latest_ts:
            fallback_start = latest_ts.replace(hour=0, minute=0, second=0, microsecond=0)
            hot_regions_qs = list(
                SensorReading.objects
                .filter(timestamp__gte=fallback_start, alert_level='高风险')
                .values('station__region', 'station__station_id')
                .annotate(alert_count=Count('id'))
                .order_by('-alert_count')[:8]
            )
            today_start = fallback_start
    hot_regions = [
        {
            'region':     r['station__region'],
            'station_id': r['station__station_id'],
            'alert_count': r['alert_count'],
        }
        for r in hot_regions_qs
    ]
    smoke_today = (
        CameraEvent.objects
        .filter(timestamp__gte=today_start, species='烟火疑似')
        .order_by('-timestamp')[:5]
    )
    context = _base_context(request)
    context.update({
        'today_str':      today_start.strftime('%Y年%m月%d日'),
        'smoke_today':    smoke_today,
        'hot_regions':    hot_regions,
        'using_fallback': using_fallback,
    })
    if role in _MANAGER:
        today_tasks = (
            PatrolTask.objects
            .filter(date=today_date)
            .select_related('assigned_to', 'station')
            .order_by('priority')
        )
        patrol_users = User.objects.filter(groups__name='安全巡护员').order_by('username')
        history_tasks_qs = (
            PatrolTask.objects
            .filter(date__lt=today_date)
            .select_related('assigned_to', 'station')
            .order_by('-date', 'priority')
        )
        history_paginator = Paginator(history_tasks_qs, 20)
        history_page_num = request.GET.get('history_page')
        try:
            history_page = history_paginator.page(history_page_num)
        except PageNotAnInteger:
            history_page = history_paginator.page(1)
        except EmptyPage:
            history_page = history_paginator.page(history_paginator.num_pages)
        context.update({
            'is_manager':   True,
            'today_tasks':  today_tasks,
            'patrol_users': patrol_users,
            'history_page': history_page,
        })
    else:
        my_tasks = (
            PatrolTask.objects
            .filter(date=today_date, assigned_to=request.user)
            .select_related('station')
            .order_by('priority')
        )
        my_history_qs = (
            PatrolTask.objects
            .filter(date__lt=today_date, assigned_to=request.user)
            .select_related('station')
            .order_by('-date', 'priority')
        )
        my_history_paginator = Paginator(my_history_qs, 20)
        my_history_page_num = request.GET.get('history_page')
        try:
            my_history_page = my_history_paginator.page(my_history_page_num)
        except PageNotAnInteger:
            my_history_page = my_history_paginator.page(1)
        except EmptyPage:
            my_history_page = my_history_paginator.page(my_history_paginator.num_pages)
        context.update({
            'is_manager':    False,
            'my_tasks':      my_tasks,
            'my_history_page': my_history_page,
        })
    return render(request, 'monitoring/patrol.html', context)


@login_required
def patrol_create(request):
    denied = _check_role(request, _MANAGER)
    if denied:
        return denied
    if request.method != 'POST':
        return redirect('patrol_tasks')
    today_date = timezone.now().date()
    today_start = timezone.now().replace(hour=0, minute=0, second=0, microsecond=0)
    try:
        region_idx = int(request.POST.get('region_idx', 0))
        assigned_to_pk = int(request.POST.get('assigned_to', 0))
    except (ValueError, TypeError):
        messages.error(request, '参数错误，请重新选择。')
        return redirect('patrol_tasks')
    hot_regions_qs = list(
        SensorReading.objects
        .filter(timestamp__gte=today_start, alert_level='高风险')
        .values('station__region', 'station__station_id')
        .annotate(alert_count=Count('id'))
        .order_by('-alert_count')[:8]
    )
    if region_idx >= len(hot_regions_qs):
        messages.error(request, '区域选择无效，请重新提交。')
        return redirect('patrol_tasks')
    selected = hot_regions_qs[region_idx]
    region = selected['station__region']
    alert_count = selected['alert_count']
    priority = region_idx + 1
    station = MonitorStation.objects.filter(station_id=selected['station__station_id']).first()
    try:
        assigned_user = User.objects.get(pk=assigned_to_pk)
    except User.DoesNotExist:
        messages.error(request, '指定用户不存在。')
        return redirect('patrol_tasks')
    if PatrolTask.objects.filter(date=today_date, region=region, assigned_to=assigned_user).exists():
        messages.warning(request, f'已为 {assigned_user.username} 分配过"{region}"的任务。')
        return redirect('patrol_tasks')
    PatrolTask.objects.create(
        region=region,
        station=station,
        assigned_to=assigned_user,
        created_by=request.user,
        date=today_date,
        priority=priority,
        alert_count=alert_count,
        status='pending',
    )
    messages.success(request, f'已将"{region}"巡护任务分配给 {assigned_user.username}。')
    return redirect('patrol_tasks')


@login_required
def patrol_update_status(request, pk):
    if request.method != 'POST':
        return redirect('patrol_tasks')
    task = PatrolTask.objects.filter(pk=pk, assigned_to=request.user).first()
    if not task:
        messages.error(request, '任务不存在或您无权操作。')
        return redirect('patrol_tasks')
    new_status = request.POST.get('status', '')
    if new_status in ('ongoing', 'done', 'skipped'):
        task.status = new_status
        if new_status == 'done':
            task.completed_at = timezone.now()
        task.save()
        messages.success(request, f'任务状态已更新为：{task.get_status_display()}。')
    return redirect('patrol_tasks')


@login_required
def patrol_feedback(request, pk):
    if request.method != 'POST':
        return redirect('patrol_tasks')
    task = PatrolTask.objects.filter(pk=pk, assigned_to=request.user).first()
    if not task:
        messages.error(request, '任务不存在或您无权操作。')
        return redirect('patrol_tasks')
    task.note = request.POST.get('note', '').strip()
    task.status = 'done'
    task.completed_at = timezone.now()
    task.save()
    messages.success(request, '巡护反馈已提交，任务标记为已完成。')
    return redirect('patrol_tasks')


@login_required
def daily_briefing(request):
    denied = _check_role(request, _MANAGER)
    if denied:
        return denied
    today = timezone.now().replace(hour=0, minute=0, second=0, microsecond=0)
    yesterday_start = today - timedelta(days=1)
    sensor_qs = SensorReading.objects.filter(
        timestamp__gte=yesterday_start, timestamp__lt=today
    )
    using_fallback = sensor_qs.count() == 0
    if using_fallback:
        # 演示数据为历史数据时，取最近一天（数据集内最新日期）的记录作为兜底
        latest_ts = SensorReading.objects.aggregate(m=Max('timestamp'))['m']
        if latest_ts:
            fb_end = latest_ts.replace(hour=23, minute=59, second=59)
            fb_start = fb_end.replace(hour=0, minute=0, second=0)
            sensor_qs = SensorReading.objects.filter(timestamp__gte=fb_start, timestamp__lte=fb_end)
            yesterday_start = fb_start
    agg = sensor_qs.aggregate(
        avg_temp=Avg('temperature'),
        max_temp=Max('temperature'),
        min_temp=Min('temperature'),
        avg_humidity=Avg('humidity'),
        avg_pm25=Avg('pm25'),
        max_fire_risk=Max('fire_risk'),
    )
    total = sensor_qs.count()
    high_risk_count = sensor_qs.filter(alert_level='高风险').count()
    high_risk_pct = round(high_risk_count / total * 100, 1) if total else 0
    top_anomaly = (
        sensor_qs.filter(alert_level='高风险')
        .values('station__region')
        .annotate(cnt=Count('id'))
        .order_by('-cnt')
        .first()
    )
    camera_qs_window = CameraEvent.objects.filter(
        timestamp__gte=yesterday_start,
    ) if using_fallback else CameraEvent.objects.filter(
        timestamp__gte=yesterday_start, timestamp__lt=today,
    )
    species_summary = (
        camera_qs_window.values('species').annotate(cnt=Count('id')).order_by('-cnt')[:5]
    )
    smoke_count = camera_qs_window.filter(species='烟火疑似').count()
    context = _base_context(request)
    context.update({
        'yesterday_str':   yesterday_start.strftime('%Y年%m月%d日'),
        'using_fallback':  using_fallback,
        'agg':             agg,
        'high_risk_pct':   high_risk_pct,
        'top_anomaly':     top_anomaly,
        'species_summary': species_summary,
        'smoke_count':     smoke_count,
    })
    return render(request, 'monitoring/briefing.html', context)


@login_required
def species_timeline(request):
    denied = _check_role(request, _FIELD_ROLES)
    if denied:
        return denied
    hours_data = list(
        CameraEvent.objects
        .annotate(hour=ExtractHour('timestamp'))
        .values('hour', 'species')
        .annotate(cnt=Count('id'))
        .order_by('hour', 'species')
    )
    species_set = sorted(set(r['species'] for r in hours_data))
    matrix = {sp: [0] * 24 for sp in species_set}
    for r in hours_data:
        matrix[r['species']][r['hour']] = r['cnt']
    norm_matrix = {}
    for sp, counts in matrix.items():
        max_c = max(counts) or 1
        norm_matrix[sp] = [round(c / max_c * 100) for c in counts]
    context = _base_context(request)
    context.update({
        'species_list': species_set,
        'species_json': json.dumps(species_set, ensure_ascii=False),
        'matrix_json':  json.dumps(norm_matrix, ensure_ascii=False),
        'hours':        list(range(24)),
    })
    return render(request, 'monitoring/species_timeline.html', context)


@login_required
def api_status(request):
    denied = _check_role(request, _ADMIN_ONLY)
    if denied:
        return denied
    return JsonResponse({
        'hdfs': hdfs_backend_status(),
        'files': len(_file_cards()),
        'mapreduce_jobs': len(JOB_REGISTRY),
        'processing_runs': ProcessingRun.objects.count(),
        'ai_inferences': AiInference.objects.count(),
        'visualizations': 11,
        'tuning_experiments': TuningExperiment.objects.count(),
        'integration_events': IntegrationEvent.objects.count(),
    })


@login_required
def sensor_data(request):
    denied = _check_role(request, _FIELD_ROLES)
    if denied:
        return denied
    now_str = datetime.now().strftime('%Y-%m-%dT%H:%M')
    form = SensorReadingForm(request.POST or None, initial={'timestamp': now_str})
    if request.method == 'POST' and form.is_valid():
        from .models import MonitorStation
        station_id = form.cleaned_data['station_id']
        try:
            station = MonitorStation.objects.get(station_id=station_id)
        except MonitorStation.DoesNotExist:
            messages.error(request, '监测站不存在，请刷新页面后重试。')
            return redirect('sensor_data')
        temp = form.cleaned_data['temperature']
        humidity = form.cleaned_data['humidity']
        wind_speed = form.cleaned_data['wind_speed']
        pm25 = form.cleaned_data['pm25']
        rain_mm = form.cleaned_data['rain_mm']
        soil_moisture = form.cleaned_data['soil_moisture']
        fire_risk = round(max(0.0, min(100.0,
            18 + temp * 1.25 + wind_speed * 5.5 + pm25 * 0.32
            - humidity * 0.48 - rain_mm * 4.5 - soil_moisture * 0.22
        )), 2)
        if fire_risk >= 78:
            alert_level = '高风险'
        elif fire_risk >= 62:
            alert_level = '中风险'
        elif fire_risk >= 45:
            alert_level = '低风险'
        else:
            alert_level = '正常'
        ts = form.cleaned_data['timestamp']
        if timezone.is_naive(ts):
            ts = timezone.make_aware(ts)
        from django.db import transaction, IntegrityError
        try:
            with transaction.atomic():
                SensorReading.objects.create(
                    station=station,
                    timestamp=ts,
                    temperature=temp,
                    humidity=humidity,
                    pm25=pm25,
                    soil_moisture=soil_moisture,
                    wind_speed=wind_speed,
                    rain_mm=rain_mm,
                    fire_risk=fire_risk,
                    alert_level=alert_level,
                )
                if alert_level in ('高风险', '中风险'):
                    AlertRecord.objects.create(
                        station=station,
                        alert_level=alert_level,
                        message=(
                            f'{station.name}（{station.region}）{alert_level}：'
                            f'火险指数 {fire_risk}，温度 {temp}℃，湿度 {humidity}%，'
                            f'风速 {wind_speed} m/s，PM2.5 {pm25} μg/m³'
                        ),
                        source='sensor',
                    )
        except IntegrityError:
            messages.warning(request, f'该监测站 {station.name} 在 {ts} 已有记录，跳过重复提交。')
            return redirect('sensor_data')
        append_sensor_row(
            station_id=station.station_id,
            region=station.region,
            timestamp=ts,
            temperature=temp,
            humidity=humidity,
            pm25=pm25,
            soil_moisture=soil_moisture,
            wind_speed=wind_speed,
            rain_mm=rain_mm,
            fire_risk=fire_risk,
            alert_level=alert_level,
        )
        for key in ('dashboard_kpi_stats', 'analytics_job_rows', 'analytics_computed_at', 'hdfs_file_cards'):
            dj_cache.delete(key)
        messages.success(request, f'数据录入成功：{station.name}，火险指数 {fire_risk}，预警等级：{alert_level}。')
        return redirect('sensor_data')
    f_station    = request.GET.get('station', '').strip()
    f_alert      = request.GET.get('alert_level', '').strip()
    f_date_from  = request.GET.get('date_from', '').strip()
    f_date_to    = request.GET.get('date_to', '').strip()

    readings_qs = SensorReading.objects.select_related('station').all().order_by('-timestamp')
    if f_station:
        readings_qs = readings_qs.filter(
            Q(station__station_id__icontains=f_station) | Q(station__region__icontains=f_station)
        )
    if f_alert:
        readings_qs = readings_qs.filter(alert_level=f_alert)
    if f_date_from:
        readings_qs = readings_qs.filter(timestamp__date__gte=f_date_from)
    if f_date_to:
        readings_qs = readings_qs.filter(timestamp__date__lte=f_date_to)

    filter_qs = urlencode({k: v for k, v in {
        'station': f_station, 'alert_level': f_alert,
        'date_from': f_date_from, 'date_to': f_date_to,
    }.items() if v})

    paginator = Paginator(readings_qs, 20)
    page = request.GET.get('page')
    try:
        readings_page = paginator.page(page)
    except PageNotAnInteger:
        readings_page = paginator.page(1)
    except EmptyPage:
        readings_page = paginator.page(paginator.num_pages)

    context = _base_context(request)
    context.update({
        'form': form, 'readings_page': readings_page,
        'f_station': f_station, 'f_alert': f_alert,
        'f_date_from': f_date_from, 'f_date_to': f_date_to,
        'filter_qs': filter_qs,
    })
    return render(request, 'monitoring/sensor_data.html', context)


@login_required
def camera_events(request):
    denied = _check_role(request, _FIELD_ROLES)
    if denied:
        return denied
    now_str = datetime.now().strftime('%Y-%m-%dT%H:%M')
    form = CameraEventForm(request.POST or None, initial={'timestamp': now_str})
    if request.method == 'POST' and form.is_valid():
        ts = form.cleaned_data['timestamp']
        if timezone.is_naive(ts):
            ts = timezone.make_aware(ts)
        from django.db import transaction
        species_val = form.cleaned_data['species']
        smoke_val   = form.cleaned_data['smoke_score']
        with transaction.atomic():
            CameraEvent.objects.create(
                camera_id=form.cleaned_data['camera_id'],
                region=form.cleaned_data['region'],
                timestamp=ts,
                species=species_val,
                confidence=form.cleaned_data['confidence'],
                event_type=form.cleaned_data['event_type'],
                smoke_score=smoke_val,
                frame_path='',
            )
            if species_val == '烟火疑似' or smoke_val >= 0.6:
                AlertRecord.objects.create(
                    station=None,
                    alert_level='高风险',
                    message=(
                        f'摄像头 {form.cleaned_data["camera_id"]}（{form.cleaned_data["region"]}）'
                        f'检测到烟火疑似，烟雾评分 {smoke_val:.2f}'
                    ),
                    source='camera',
                )
        append_camera_row(
            camera_id=form.cleaned_data['camera_id'],
            region=form.cleaned_data['region'],
            timestamp=ts,
            species=form.cleaned_data['species'],
            confidence=form.cleaned_data['confidence'],
            event_type=form.cleaned_data['event_type'],
            smoke_score=form.cleaned_data['smoke_score'],
        )
        for key in ('dashboard_kpi_stats', 'analytics_job_rows', 'analytics_computed_at', 'hdfs_file_cards'):
            dj_cache.delete(key)
        messages.success(request, '摄像头事件已录入成功。')
        return redirect('camera_events')
    f_species    = request.GET.get('species', '').strip()
    f_camera     = request.GET.get('camera', '').strip()
    f_event_type = request.GET.get('event_type', '').strip()

    events_qs = CameraEvent.objects.all().order_by('-timestamp')
    if f_species:
        events_qs = events_qs.filter(species__icontains=f_species)
    if f_camera:
        events_qs = events_qs.filter(
            Q(camera_id__icontains=f_camera) | Q(region__icontains=f_camera)
        )
    if f_event_type:
        events_qs = events_qs.filter(event_type=f_event_type)

    filter_qs = urlencode({k: v for k, v in {
        'species': f_species, 'camera': f_camera, 'event_type': f_event_type,
    }.items() if v})

    paginator = Paginator(events_qs, 20)
    page = request.GET.get('page')
    try:
        events_page = paginator.page(page)
    except PageNotAnInteger:
        events_page = paginator.page(1)
    except EmptyPage:
        events_page = paginator.page(paginator.num_pages)

    context = _base_context(request)
    context.update({
        'form': form, 'events_page': events_page,
        'f_species': f_species, 'f_camera': f_camera, 'f_event_type': f_event_type,
        'filter_qs': filter_qs,
    })
    return render(request, 'monitoring/camera_events.html', context)


# ── 数据导出 ──────────────────────────────────────────────────────────────────

import csv as csv_module
from django.http import StreamingHttpResponse


class _EchoBuffer:
    def write(self, value):
        return value


@login_required
def export_sensor_csv(request):
    denied = _check_role(request, _FIELD_ROLES)
    if denied:
        return denied

    qs = SensorReading.objects.select_related('station').order_by('-timestamp')
    f_alert = request.GET.get('alert_level', '').strip()
    if f_alert:
        qs = qs.filter(alert_level=f_alert)

    def rows():
        writer = csv_module.writer(_EchoBuffer())
        yield writer.writerow([
            '时间', '站点ID', '区域', '温度(℃)', '湿度(%)',
            'PM2.5(μg/m³)', '土壤湿度(%)', '风速(m/s)', '降雨量(mm)', '火险指数', '告警等级',
        ])
        for r in qs.iterator(chunk_size=500):
            yield writer.writerow([
                r.timestamp.strftime('%Y-%m-%d %H:%M:%S'),
                r.station.station_id, r.station.region,
                r.temperature, r.humidity, r.pm25,
                r.soil_moisture, r.wind_speed, r.rain_mm,
                r.fire_risk, r.alert_level,
            ])

    response = StreamingHttpResponse(rows(), content_type='text/csv; charset=utf-8-sig')
    response['Content-Disposition'] = 'attachment; filename="sensor_readings.csv"'
    return response


@login_required
def export_alerts_csv(request):
    denied = _check_role(request, _FIELD_ROLES)
    if denied:
        return denied

    qs = AlertRecord.objects.select_related('station').order_by('-created_at')

    def rows():
        writer = csv_module.writer(_EchoBuffer())
        yield writer.writerow(['时间', '告警等级', '来源', '站点', '描述'])
        for r in qs.iterator(chunk_size=500):
            yield writer.writerow([
                r.created_at.strftime('%Y-%m-%d %H:%M:%S'),
                r.alert_level, r.source,
                r.station.station_id if r.station else '—',
                r.message,
            ])

    response = StreamingHttpResponse(rows(), content_type='text/csv; charset=utf-8-sig')
    response['Content-Disposition'] = 'attachment; filename="alert_records.csv"'
    return response


# ── 传感器数据推送 API（IoT设备使用 Token 认证）──────────────────────────────

from django.views.decorators.csrf import csrf_exempt


@csrf_exempt
def api_sensor_push(request):
    """
    POST /api/sensor/push/
    Header: Authorization: Token <user_token>
    Body (JSON): {station_id, timestamp?, temperature, humidity, pm25,
                  soil_moisture, wind_speed, rain_mm}
    """
    if request.method != 'POST':
        return JsonResponse({'error': 'POST only'}, status=405)

    import json as _json

    expected = getattr(settings, 'SENSOR_PUSH_TOKEN', 'jufeng-demo-token')
    auth = request.META.get('HTTP_AUTHORIZATION', '')
    if auth != f'Token {expected}':
        return JsonResponse({'error': 'invalid token'}, status=401)
    user = None

    try:
        data = _json.loads(request.body)
    except _json.JSONDecodeError:
        return JsonResponse({'error': 'invalid json'}, status=400)

    station_id = data.get('station_id', '')
    try:
        station = MonitorStation.objects.get(station_id=station_id)
    except MonitorStation.DoesNotExist:
        return JsonResponse({'error': f'unknown station: {station_id}'}, status=400)

    try:
        temp         = float(data['temperature'])
        humidity     = float(data['humidity'])
        pm25         = float(data['pm25'])
        soil_moisture= float(data['soil_moisture'])
        wind_speed   = float(data['wind_speed'])
        rain_mm      = float(data.get('rain_mm', 0))
    except (KeyError, ValueError) as exc:
        return JsonResponse({'error': f'bad field: {exc}'}, status=400)

    fire_risk = round(max(0.0, min(100.0,
        18 + temp * 1.25 + wind_speed * 5.5 + pm25 * 0.32
        - humidity * 0.48 - rain_mm * 4.5 - soil_moisture * 0.22
    )), 2)
    alert_level = '高风险' if fire_risk >= 78 else ('中风险' if fire_risk >= 62 else ('低风险' if fire_risk >= 45 else '正常'))

    ts_str = data.get('timestamp')
    if ts_str:
        from django.utils.dateparse import parse_datetime
        ts = parse_datetime(ts_str) or timezone.now()
    else:
        ts = timezone.now()
    if timezone.is_naive(ts):
        ts = timezone.make_aware(ts)

    from django.db import IntegrityError
    try:
        SensorReading.objects.create(
            station=station, timestamp=ts,
            temperature=temp, humidity=humidity, pm25=pm25,
            soil_moisture=soil_moisture, wind_speed=wind_speed,
            rain_mm=rain_mm, fire_risk=fire_risk, alert_level=alert_level,
        )
    except IntegrityError:
        return JsonResponse({'status': 'duplicate', 'fire_risk': fire_risk, 'alert_level': alert_level})

    if alert_level in ('高风险', '中风险'):
        AlertRecord.objects.create(
            station=station, alert_level=alert_level,
            message=f'{station.name} API推送：火险指数 {fire_risk}',
            source='api',
        )
    for key in ('dashboard_kpi_stats', 'analytics_job_rows', 'analytics_computed_at'):
        dj_cache.delete(key)
    append_sensor_row(
        station_id=station.station_id, region=station.region, timestamp=ts,
        temperature=temp, humidity=humidity, pm25=pm25,
        soil_moisture=soil_moisture, wind_speed=wind_speed,
        rain_mm=rain_mm, fire_risk=fire_risk, alert_level=alert_level,
    )
    return JsonResponse({'status': 'ok', 'fire_risk': fire_risk, 'alert_level': alert_level})
