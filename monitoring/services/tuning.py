from __future__ import annotations

from monitoring.models import TuningExperiment


EXPERIMENTS = [
    {
        'parameter': 'dfs.blocksize',
        'baseline_value': '128MB',
        'tuned_value': '256MB',
        'baseline_metric': 42.6,
        'tuned_metric': 37.8,
        'improvement': 11.27,
        'conclusion': '传感器历史文件偏大时，提高块大小可降低 NameNode 元数据压力，并减少 Map 任务调度开销。',
    },
    {
        'parameter': 'dfs.replication',
        'baseline_value': '3',
        'tuned_value': '2',
        'baseline_metric': 58.4,
        'tuned_metric': 48.1,
        'improvement': 17.64,
        'conclusion': '课程设计演示集群节点有限，副本数从 3 降为 2 可缩短写入耗时；生产环境仍需权衡容灾能力。',
    },
    {
        'parameter': 'mapreduce.job.reduces',
        'baseline_value': '1',
        'tuned_value': '3',
        'baseline_metric': 31.9,
        'tuned_metric': 24.2,
        'improvement': 24.14,
        'conclusion': '区域聚合类任务存在明显 reduce 端瓶颈，增加 reducer 数能提升并行聚合效率。',
    },
    {
        'parameter': 'mapreduce.task.io.sort.mb',
        'baseline_value': '100MB',
        'tuned_value': '200MB',
        'baseline_metric': 28.7,
        'tuned_metric': 22.1,
        'improvement': 22.99,
        'conclusion': '增大 Map 端排序缓冲区可减少 spill 到磁盘的次数，对 84 万条传感器记录的聚合作业 I/O 开销降低显著；内存充足时可进一步提高至 256MB。',
    },
]


def ensure_tuning_results(force: bool = False) -> list[TuningExperiment]:
    if force:
        TuningExperiment.objects.all().delete()
    if TuningExperiment.objects.count() < len(EXPERIMENTS):
        TuningExperiment.objects.all().delete()
        for item in EXPERIMENTS:
            TuningExperiment.objects.create(**item)
    return list(TuningExperiment.objects.all())
