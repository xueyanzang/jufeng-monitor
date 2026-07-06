import json

from django import forms
from django.contrib.auth.forms import UserCreationForm
from django.contrib.auth.models import User

from .services.ai_models import model_choices, sample_payload
from .services.mapreduce import job_choices


REGISTER_ROLE_CHOICES = [
    ('普通用户',   '普通用户'),
    ('安全巡护员', '安全巡护员'),
    ('科研人员',   '科研人员'),
    ('林场管理员', '林场管理员'),
]

CAMERA_CHOICES = [
    ('CAM-01', 'CAM-01 — 南坡样地'),
    ('CAM-02', 'CAM-02 — 针叶林区'),
    ('CAM-03', 'CAM-03 — 针阔混交林'),
    ('CAM-04', 'CAM-04 — 溪流湿地'),
]

REGION_CHOICES = [
    ('南坡样地', '南坡样地'),
    ('针叶林区', '针叶林区'),
    ('针阔混交林', '针阔混交林'),
    ('溪流湿地', '溪流湿地'),
    ('北坡林带', '北坡林带'),
    ('山脊防火带', '山脊防火带'),
]

SPECIES_CHOICES = [
    ('雉鸡', '雉鸡'),
    ('松鼠', '松鼠'),
    ('野兔', '野兔'),
    ('刺猬', '刺猬'),
    ('赤狐', '赤狐'),
    ('烟火疑似', '烟火疑似 ⚠'),
    ('人员活动', '人员活动'),
    ('未识别', '未识别'),
]

EVENT_TYPE_CHOICES = [
    ('wildlife', '野生动物活动'),
    ('safety', '安全异常事件'),
]


class RegisterForm(UserCreationForm):
    email = forms.EmailField(required=False, label='邮箱')
    role  = forms.ChoiceField(
        choices=REGISTER_ROLE_CHOICES,
        label='注册角色',
        initial='普通用户',
        help_text='系统管理员账号请由超级管理员在后台创建。',
    )

    class Meta:
        model = User
        fields = ('username', 'email', 'password1', 'password2')


class HdfsTextForm(forms.Form):
    path = forms.CharField(label='HDFS 路径', max_length=240, initial='/raw/manual_sensor_note.txt')
    content = forms.CharField(label='文件内容', widget=forms.Textarea(attrs={'rows': 8}))


class HdfsUploadForm(forms.Form):
    path = forms.CharField(label='保存路径', max_length=240, initial='/raw/upload.csv')
    file = forms.FileField(label='本地文件')


class HdfsUpdateForm(forms.Form):
    content = forms.CharField(label='文件内容', widget=forms.Textarea(attrs={'rows': 16}))


DATA_TYPE_CHOICES = [
    ('weather',  '气象观测数据 — 导入到 /raw/，用于MapReduce分析'),
    ('camera',   '摄像头标注数据 — 导入到 /raw/，扩充AI识别数据'),
    ('document', '研究文档 — 上传到 /docs/，科研资料归档'),
]


class HdfsBusinessUploadForm(forms.Form):
    data_type = forms.ChoiceField(
        choices=DATA_TYPE_CHOICES,
        label='上传类型',
        initial='weather',
        widget=forms.RadioSelect,
    )
    file = forms.FileField(label='选择文件')

    def clean_file(self):
        uploaded = self.cleaned_data.get('file')
        if uploaded is None:
            raise forms.ValidationError('请选择一个文件。')
        if uploaded.size > 256 * 1024 * 1024:
            raise forms.ValidationError('文件大小不能超过 256 MB。')
        return uploaded


class ProcessingForm(forms.Form):
    job_key = forms.ChoiceField(label='选择分析项目')

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.fields['job_key'].choices = [('__all__', '运行全部分析项目')] + job_choices()


class MultipleFileInput(forms.FileInput):
    allow_multiple_selected = True


class AiInferenceForm(forms.Form):
    """AI推理表单 — 支持文本JSON输入和图片上传两种模式"""

    model_key = forms.ChoiceField(label='AI 模型')
    payload = forms.CharField(
        label='推理输入 JSON（传感器数据/参数）',
        widget=forms.Textarea(attrs={'rows': 10, 'placeholder': '{}'}),
        required=False,
    )
    image = forms.ImageField(
        label='上传图片（CLIP/YOLO模型需要）',
        required=False,
    )

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        choices = model_choices()
        self.fields['model_key'].choices = choices
        if choices and not self.initial.get('payload'):
            default_key = choices[0][0]
            sample = sample_payload(default_key)
            self.initial['payload'] = sample
            self.initial['model_key'] = default_key
        self.fields['image'].help_text = (
            'CLIP零样本模型 / YOLO目标检测 需要上传图片'
        )

    def clean_payload(self):
        value = self.cleaned_data.get('payload', '{}') or '{}'
        try:
            json.loads(value)
        except json.JSONDecodeError:
            raise forms.ValidationError('JSON 格式错误，请检查后重新输入')
        return value

    def clean(self):
        cleaned_data = super().clean()
        model_key = cleaned_data.get('model_key', '')
        has_image = bool(cleaned_data.get('image'))

        image_models = ['clip_fire', 'clip_animal', 'clip_scene', 'clip_full', 'yolo_detect']
        if model_key in image_models and not has_image:
            self.add_error('image', '此模型需要上传一张图片')
        return cleaned_data


class SensorReadingForm(forms.Form):
    station_id = forms.ChoiceField(label='监测站', choices=[])
    timestamp = forms.DateTimeField(
        label='采集时间',
        widget=forms.DateTimeInput(attrs={'type': 'datetime-local'}, format='%Y-%m-%dT%H:%M'),
        input_formats=['%Y-%m-%dT%H:%M', '%Y-%m-%d %H:%M:%S', '%Y-%m-%d %H:%M'],
    )
    temperature = forms.FloatField(
        label='温度 (℃)', min_value=-50, max_value=60,
        widget=forms.NumberInput(attrs={'step': '0.1', 'placeholder': '如 28.5'}),
    )
    humidity = forms.FloatField(
        label='湿度 (%)', min_value=0, max_value=100,
        widget=forms.NumberInput(attrs={'step': '0.1', 'placeholder': '如 65.0'}),
    )
    pm25 = forms.FloatField(
        label='PM2.5 (μg/m³)', min_value=0,
        widget=forms.NumberInput(attrs={'step': '0.1', 'placeholder': '如 35.2'}),
    )
    soil_moisture = forms.FloatField(
        label='土壤湿度 (%)', min_value=0, max_value=100,
        widget=forms.NumberInput(attrs={'step': '0.1', 'placeholder': '如 42.0'}),
    )
    wind_speed = forms.FloatField(
        label='风速 (m/s)', min_value=0,
        widget=forms.NumberInput(attrs={'step': '0.1', 'placeholder': '如 3.2'}),
    )
    rain_mm = forms.FloatField(
        label='降雨量 (mm)', min_value=0,
        widget=forms.NumberInput(attrs={'step': '0.1', 'placeholder': '如 0.0'}),
        initial=0,
    )

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        from .models import MonitorStation
        self.fields['station_id'].choices = [('', '请选择监测站')] + [
            (s.station_id, f'{s.station_id} — {s.name}（{s.region}）')
            for s in MonitorStation.objects.all()
        ]


class CameraEventForm(forms.Form):
    camera_id = forms.ChoiceField(choices=CAMERA_CHOICES, label='摄像头')
    region = forms.ChoiceField(choices=REGION_CHOICES, label='监测区域')
    timestamp = forms.DateTimeField(
        label='事件时间',
        widget=forms.DateTimeInput(attrs={'type': 'datetime-local'}, format='%Y-%m-%dT%H:%M'),
        input_formats=['%Y-%m-%dT%H:%M', '%Y-%m-%d %H:%M:%S', '%Y-%m-%d %H:%M'],
    )
    species = forms.ChoiceField(choices=SPECIES_CHOICES, label='识别结果')
    confidence = forms.FloatField(
        label='识别置信度 (0~1)', min_value=0, max_value=1, initial=0.85,
        widget=forms.NumberInput(attrs={'step': '0.01', 'placeholder': '如 0.85'}),
    )
    event_type = forms.ChoiceField(choices=EVENT_TYPE_CHOICES, label='事件类型')
    smoke_score = forms.FloatField(
        label='烟雾评分 (0~1)', min_value=0, max_value=1, initial=0.0,
        widget=forms.NumberInput(attrs={'step': '0.01', 'placeholder': '如 0.05'}),
    )
