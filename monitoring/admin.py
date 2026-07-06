from django.contrib import admin

from .models import (
    AiInference,
    AlertRecord,
    CameraEvent,
    HdfsArtifact,
    IntegrationEvent,
    MonitorStation,
    ProcessingRun,
    SensorReading,
    TuningExperiment,
)


@admin.register(HdfsArtifact)
class HdfsArtifactAdmin(admin.ModelAdmin):
    list_display = ('path', 'size', 'content_type', 'owner', 'updated_at')
    search_fields = ('path',)


@admin.register(ProcessingRun)
class ProcessingRunAdmin(admin.ModelAdmin):
    list_display = ('job_name', 'source_path', 'status', 'duration_ms', 'record_count', 'created_at')
    list_filter = ('job_name', 'status')


@admin.register(AiInference)
class AiInferenceAdmin(admin.ModelAdmin):
    list_display = ('model_name', 'label', 'score', 'created_by', 'created_at')
    list_filter = ('model_name', 'label')


@admin.register(TuningExperiment)
class TuningExperimentAdmin(admin.ModelAdmin):
    list_display = ('parameter', 'baseline_value', 'tuned_value', 'improvement')


@admin.register(IntegrationEvent)
class IntegrationEventAdmin(admin.ModelAdmin):
    list_display = ('module', 'owner_name', 'result', 'verified_at')


@admin.register(MonitorStation)
class MonitorStationAdmin(admin.ModelAdmin):
    list_display = ('station_id', 'name', 'region', 'longitude', 'latitude', 'altitude')
    list_filter = ('region',)


@admin.register(SensorReading)
class SensorReadingAdmin(admin.ModelAdmin):
    list_display = ('station', 'timestamp', 'temperature', 'humidity', 'pm25', 'fire_risk', 'alert_level')
    list_filter = ('alert_level', 'station')


@admin.register(CameraEvent)
class CameraEventAdmin(admin.ModelAdmin):
    list_display = ('camera_id', 'region', 'timestamp', 'species', 'confidence', 'event_type', 'smoke_score')
    list_filter = ('event_type', 'region', 'species')


@admin.register(AlertRecord)
class AlertRecordAdmin(admin.ModelAdmin):
    list_display = ('alert_level', 'station', 'source', 'message', 'created_at')
    list_filter = ('alert_level', 'source')

# Register your models here.
