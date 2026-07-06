import json

from django.conf import settings
from django.db import models


class JSONField(models.TextField):
    """Custom JSON field that serializes to TextField, for SQLite compatibility."""
    def __init__(self, *args, **kwargs):
        self._default = kwargs.pop('default', dict)
        super().__init__(*args, **kwargs)

    def get_prep_value(self, value):
        if value is None:
            return None
        return json.dumps(value, ensure_ascii=False)

    def from_db_value(self, value, expression, connection):
        if value is None:
            return self._default() if callable(self._default) else self._default
        try:
            return json.loads(value)
        except (json.JSONDecodeError, TypeError):
            return self._default() if callable(self._default) else self._default

    def to_python(self, value):
        if value is None:
            return self._default() if callable(self._default) else self._default
        if isinstance(value, (dict, list)):
            return value
        try:
            return json.loads(value)
        except (json.JSONDecodeError, TypeError):
            return self._default() if callable(self._default) else self._default


class HdfsArtifact(models.Model):
    """Metadata for files managed through the local HDFS-compatible adapter."""

    path = models.CharField(max_length=240, unique=True)
    size = models.PositiveIntegerField(default=0)
    content_type = models.CharField(max_length=80, default='text/csv')
    checksum = models.CharField(max_length=64, blank=True)
    owner = models.ForeignKey(settings.AUTH_USER_MODEL, null=True, blank=True, on_delete=models.SET_NULL)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ['path']

    def __str__(self):
        return self.path


class ProcessingRun(models.Model):
    job_name = models.CharField(max_length=120)
    source_path = models.CharField(max_length=240)
    output_path = models.CharField(max_length=240, blank=True)
    status = models.CharField(max_length=32, default='success')
    duration_ms = models.PositiveIntegerField(default=0)
    record_count = models.PositiveIntegerField(default=0)
    result_json = JSONField(default=dict)
    job_key = models.CharField(max_length=80, blank=True, default='')
    execution_mode = models.CharField(max_length=40, default='local')
    created_by = models.ForeignKey(settings.AUTH_USER_MODEL, null=True, blank=True, on_delete=models.SET_NULL)
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ['-created_at']

    def __str__(self):
        return f'{self.job_name} ({self.status})'


class AiInference(models.Model):
    model_name = models.CharField(max_length=120)
    model_key = models.CharField(max_length=60, default='')
    input_json = JSONField(default=dict)
    result_json = JSONField(default=dict)
    label = models.CharField(max_length=80)
    score = models.FloatField(default=0)
    image_base64 = models.TextField(blank=True, default='')
    created_by = models.ForeignKey(settings.AUTH_USER_MODEL, null=True, blank=True, on_delete=models.SET_NULL)
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ['-created_at']

    def __str__(self):
        return f'{self.model_name}: {self.label}'


class TuningExperiment(models.Model):
    parameter = models.CharField(max_length=120)
    baseline_value = models.CharField(max_length=80)
    tuned_value = models.CharField(max_length=80)
    baseline_metric = models.FloatField()
    tuned_metric = models.FloatField()
    improvement = models.FloatField()
    conclusion = models.TextField()
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ['parameter']

    def __str__(self):
        return self.parameter


class IntegrationEvent(models.Model):
    module = models.CharField(max_length=120)
    owner_name = models.CharField(max_length=80)
    result = models.CharField(max_length=80)
    issue = models.TextField(blank=True)
    solution = models.TextField(blank=True)
    verified_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ['module']

    def __str__(self):
        return f'{self.module} - {self.result}'


class MonitorStation(models.Model):
    station_id = models.CharField(max_length=40, unique=True)
    name = models.CharField(max_length=120)
    region = models.CharField(max_length=80)
    longitude = models.FloatField()
    latitude = models.FloatField()
    altitude = models.FloatField(default=0)
    description = models.TextField(blank=True)

    class Meta:
        ordering = ['station_id']

    def __str__(self):
        return f'{self.station_id} - {self.name}'


class SensorReading(models.Model):
    station = models.ForeignKey(MonitorStation, on_delete=models.CASCADE, db_index=True)
    timestamp = models.DateTimeField(db_index=True)
    temperature = models.FloatField()
    humidity = models.FloatField()
    pm25 = models.FloatField()
    soil_moisture = models.FloatField()
    wind_speed = models.FloatField()
    rain_mm = models.FloatField()
    fire_risk = models.FloatField(db_index=True)
    alert_level = models.CharField(max_length=32, db_index=True)

    class Meta:
        ordering = ['-timestamp']
        constraints = [
            models.UniqueConstraint(fields=['station', 'timestamp'], name='unique_station_timestamp'),
        ]

    def __str__(self):
        return f'{self.station_id} @ {self.timestamp}'


class CameraEvent(models.Model):
    camera_id = models.CharField(max_length=40)
    region = models.CharField(max_length=80)
    timestamp = models.DateTimeField()
    species = models.CharField(max_length=80)
    confidence = models.FloatField()
    event_type = models.CharField(max_length=40)
    smoke_score = models.FloatField()
    frame_path = models.CharField(max_length=240, blank=True)

    class Meta:
        ordering = ['-timestamp']

    def __str__(self):
        return f'{self.camera_id} - {self.event_type} @ {self.timestamp}'


class AlertRecord(models.Model):
    station = models.ForeignKey(MonitorStation, null=True, blank=True, on_delete=models.SET_NULL)
    alert_level = models.CharField(max_length=32)
    message = models.TextField()
    source = models.CharField(max_length=40, default='sensor')
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ['-created_at']

    def __str__(self):
        return f'[{self.alert_level}] {self.message[:40]}'


class PatrolTask(models.Model):
    STATUS_CHOICES = [
        ('pending',  '待巡护'),
        ('ongoing',  '巡护中'),
        ('done',     '已完成'),
        ('skipped',  '已跳过'),
    ]
    region      = models.CharField(max_length=80)
    station     = models.ForeignKey(MonitorStation, null=True, blank=True, on_delete=models.SET_NULL)
    assigned_to = models.ForeignKey(
        settings.AUTH_USER_MODEL, null=True, blank=True,
        on_delete=models.SET_NULL, related_name='patrol_tasks_assigned',
    )
    created_by  = models.ForeignKey(
        settings.AUTH_USER_MODEL, null=True, blank=True,
        on_delete=models.SET_NULL, related_name='patrol_tasks_created',
    )
    date        = models.DateField()
    priority    = models.IntegerField(default=0)
    alert_count = models.IntegerField(default=0)
    status      = models.CharField(max_length=20, choices=STATUS_CHOICES, default='pending')
    note        = models.TextField(blank=True)
    completed_at = models.DateTimeField(null=True, blank=True)
    created_at  = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ['priority']

    def __str__(self):
        return f'{self.date} {self.region} → {self.assigned_to}'
