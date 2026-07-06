from django.db import migrations, models


class Migration(migrations.Migration):

    dependencies = [
        ("monitoring", "0005_add_ai_inference_model_key_image"),
    ]

    operations = [
        migrations.AddConstraint(
            model_name="sensorreading",
            constraint=models.UniqueConstraint(
                fields=["station", "timestamp"],
                name="unique_station_timestamp",
            ),
        ),
    ]
