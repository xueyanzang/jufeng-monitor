from django import template

register = template.Library()


@register.filter
def get_item(value: dict, key: str):
    if isinstance(value, dict):
        return value.get(key, '')
    return ''


@register.filter
def ms_to_human(value):
    try:
        ms = int(value)
    except (TypeError, ValueError):
        return str(value)
    if ms > 1000:
        return f"{ms / 1000:.1f} 秒"
    return f"{ms} ms"


@register.filter
def exec_mode_label(value):
    mapping = {
        'local-python-mapreduce': '本地模式',
        'hadoop-streaming': 'Hadoop 集群',
    }
    return mapping.get(str(value), '未知模式')


@register.filter
def content_type_label(value):
    mapping = {
        'text/csv': '传感器数据表',
        'application/json': '分析结果',
        'text/plain': '文本文件',
    }
    return mapping.get(str(value), '数据文件')


@register.filter
def bytes_human(value):
    try:
        b = int(value)
    except (TypeError, ValueError):
        return str(value)
    if b < 1024:
        return f"{b} B"
    elif b < 1048576:
        return f"{b / 1024:.1f} KB"
    else:
        return f"{b / 1048576:.1f} MB"


@register.filter
def source_path_label(value):
    mapping = {
        '/raw/sensor_readings.csv': '传感器原始数据',
        '/raw/camera_events.csv': '摄像头事件数据',
    }
    return mapping.get(str(value), str(value))


@register.filter
def intcomma(value):
    try:
        return f"{int(value):,}"
    except (TypeError, ValueError):
        return str(value)


@register.filter
def basename(value):
    """返回路径最后一段（文件名）。"""
    return str(value).rstrip('/').split('/')[-1]
