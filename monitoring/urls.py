from django.urls import path

from . import views

urlpatterns = [
    path('', views.dashboard, name='dashboard'),
    path('register/', views.register, name='register'),
    path('hdfs/', views.hdfs_browser, name='hdfs_browser'),
    path('hdfs/file/<path:hdfs_path>/', views.hdfs_detail, name='hdfs_detail'),
    path('hdfs/download/<path:hdfs_path>/', views.hdfs_download, name='hdfs_download'),
    path('processing/', views.processing_center, name='processing'),
    path('ai/', views.ai_lab, name='ai_lab'),
    path('analytics/', views.analytics, name='analytics'),
    path('tuning/', views.tuning, name='tuning'),
    path('integration/', views.integration, name='integration'),
    path('api/status/', views.api_status, name='api_status'),
    path('patrol/', views.patrol_dashboard, name='patrol_tasks'),
    path('patrol/create/', views.patrol_create, name='patrol_create'),
    path('patrol/<int:pk>/status/', views.patrol_update_status, name='patrol_status'),
    path('patrol/<int:pk>/feedback/', views.patrol_feedback, name='patrol_feedback'),
    path('briefing/', views.daily_briefing, name='daily_briefing'),
    path('species-timeline/', views.species_timeline, name='species_timeline'),
    path('sensor-data/', views.sensor_data, name='sensor_data'),
    path('camera-events/', views.camera_events, name='camera_events'),
    path('export/sensor/', views.export_sensor_csv, name='export_sensor_csv'),
    path('export/alerts/', views.export_alerts_csv, name='export_alerts_csv'),
    path('api/sensor/push/', views.api_sensor_push, name='api_sensor_push'),
]
