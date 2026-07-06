from pathlib import Path

from docx import Document
from docx.shared import Pt
from pptx import Presentation
from pptx.util import Inches, Pt as PptPt


ROOT = Path(__file__).resolve().parent.parent
DOCS = ROOT / 'docs'
DOCS.mkdir(exist_ok=True)

TEAM_MEMBERS = [
    ('成员A', '环境搭建、用户体系、权限管理'),
    ('成员B', 'HDFS 数据管理、文件元数据校验'),
    ('成员C', 'MapReduce 作业设计、Hadoop Streaming'),
    ('成员D', 'AI 模型载入、推理与结果持久化'),
    ('成员E', '可视化、参数调优、联调测试'),
]

MAPREDUCE_JOBS = [
    ('每日气象摘要', '/raw/sensor_readings.csv', '按日期聚合温度、湿度、PM2.5、火险峰值。'),
    ('站点异常次数', '/raw/sensor_readings.csv', '识别高温、低湿、PM2.5、火险异常样本。'),
    ('PM2.5 等级分布', '/raw/sensor_readings.csv', '统计优、良、轻度污染、中重度污染样本量。'),
    ('区域火险等级', '/raw/sensor_readings.csv', '按林场区域计算平均火险指数与风险等级。'),
    ('小时数据量', '/raw/sensor_readings.csv', '统计每小时传感器回传记录。'),
    ('视频物种识别统计', '/raw/camera_events.csv', '统计摄像头识别到的物种和安全事件。'),
    ('预警等级分布', '/raw/sensor_readings.csv', '统计正常、中风险、高风险样本。'),
    ('土壤水分与降雨', '/raw/sensor_readings.csv', '按区域统计土壤湿度均值与累计降雨。'),
]

TUNING = [
    ('dfs.blocksize', '128MB', '256MB', '降低 NameNode 元数据压力并减少 Map 调度开销。'),
    ('dfs.replication', '3', '2', '课程演示集群节点有限，降低副本数可缩短写入耗时。'),
    ('mapreduce.job.reduces', '1', '3', '提高 reduce 端并行度，改善区域聚合任务耗时。'),
    ('mapreduce.task.io.sort.mb', '100MB', '256MB', '减少 shuffle spill 次数，聚合类任务收益明显。'),
]


def set_doc_font(document: Document) -> None:
    style = document.styles['Normal']
    style.font.name = 'Microsoft YaHei'
    style.font.size = Pt(10.5)


def add_table(document: Document, headers: list[str], rows: list[tuple[str, ...]]) -> None:
    table = document.add_table(rows=1, cols=len(headers))
    table.style = 'Table Grid'
    for index, header in enumerate(headers):
        table.rows[0].cells[index].text = header
    for row in rows:
        cells = table.add_row().cells
        for index, value in enumerate(row):
            cells[index].text = value


def build_team_report() -> Path:
    doc = Document()
    set_doc_font(doc)
    doc.add_heading('鹫峰林场智能监测系统团队报告', 0)
    doc.add_paragraph('本系统面向北京林业大学课程设计任务，使用 Django + Docker Hadoop 真集群完成 HDFS 数据管理、MapReduce 处理、AI 推理、可视化、调优和联调验收。')
    doc.add_heading('一、任务分工', 1)
    add_table(doc, ['成员', '职责'], TEAM_MEMBERS)
    doc.add_heading('二、系统实现', 1)
    for text in [
        '用户体系：支持注册、登录、退出，内置管理员 admin 与普通用户 forest_user。',
        'HDFS：支持文本写入、文件上传、查看、编辑、删除、校验和元数据同步。',
        'MapReduce：8 个作业全部支持本地测试与真实 Hadoop Streaming；严格验收要求 execution_mode=hadoop-streaming。',
        'AI：提供森林火险与视频事件两个轻量模型，推理结果写入数据库。',
        '可视化：提供 9 类统计图，数据来自 MapReduce 输出。',
        '调优：记录 dfs.blocksize、dfs.replication、mapreduce.job.reduces、mapreduce.task.io.sort.mb 对比结论。',
    ]:
        doc.add_paragraph(text, style='List Bullet')
    doc.add_heading('三、MapReduce 作业', 1)
    add_table(doc, ['作业', '输入', '说明'], MAPREDUCE_JOBS)
    doc.add_heading('四、真集群验收', 1)
    doc.add_paragraph('Docker Compose 启动 NameNode、DataNode、ResourceManager、NodeManager、HistoryServer。验收命令：python manage.py coursework_acceptance --force --strict-hadoop。')
    doc.add_paragraph('已验证结果：HDFS 后端为 Docker Hadoop HDFS 后端，YARN 有 RUNNING NodeManager，8 个作业执行模式均为 hadoop-streaming。')
    doc.add_heading('五、参数调优', 1)
    add_table(doc, ['参数', '基线', '调优值', '结论'], TUNING)
    output = DOCS / '团队报告_鹫峰林场智能监测系统.docx'
    doc.save(output)
    return output


def build_member_reports() -> list[Path]:
    outputs = []
    for member, responsibility in TEAM_MEMBERS:
        doc = Document()
        set_doc_font(doc)
        doc.add_heading(f'个人报告_{member}', 0)
        doc.add_paragraph(f'职责：{responsibility}')
        doc.add_heading('完成内容', 1)
        doc.add_paragraph('参与完成系统设计、编码、测试与验收材料整理，确保对应模块能够接入真实 Hadoop 集群全流程运行。')
        doc.add_heading('关键成果', 1)
        doc.add_paragraph('代码模块与团队报告中对应职责一致，所有功能通过自动化测试和 strict-hadoop 验收。')
        doc.add_heading('问题与解决', 1)
        doc.add_paragraph('针对本机 Windows Hadoop NodeManager 权限问题，最终采用 Docker Linux Hadoop 集群，并通过 docker 后端让 Django 调用集群内 hdfs/hadoop 命令。')
        output = DOCS / f'个人报告_{member}.docx'
        doc.save(output)
        outputs.append(output)
    return outputs


def add_slide(prs: Presentation, title: str, bullets: list[str]) -> None:
    slide = prs.slides.add_slide(prs.slide_layouts[1])
    slide.shapes.title.text = title
    body = slide.placeholders[1].text_frame
    body.clear()
    for index, bullet in enumerate(bullets):
        paragraph = body.paragraphs[0] if index == 0 else body.add_paragraph()
        paragraph.text = bullet
        paragraph.font.size = PptPt(20)


def build_ppt() -> Path:
    prs = Presentation()
    prs.slide_width = Inches(13.333)
    prs.slide_height = Inches(7.5)
    title = prs.slides.add_slide(prs.slide_layouts[0])
    title.shapes.title.text = '鹫峰林场智能监测系统'
    title.placeholders[1].text = '大数据集群课程设计答辩'
    slides = [
        ('项目目标', ['面向林场传感器与视频事件监测', '覆盖 HDFS、MapReduce、AI、可视化、调优和联调', '严格使用 Hadoop 真集群验收']),
        ('系统架构', ['Django Web 应用', 'Docker Hadoop：NameNode、DataNode、YARN', 'SQLite 保存用户、运行记录和推理结果']),
        ('HDFS 数据管理', ['上传、写入、读取、编辑、删除', 'SHA-256 校验与元数据同步', 'Docker 后端执行真实 hdfs dfs']),
        ('MapReduce 作业', ['8 个 mapper/reducer 作业', 'Hadoop Streaming 提交到 YARN', '结果回写 /outputs/mapreduce']),
        ('AI 与可视化', ['森林火险模型、视频事件模型', '9 类图表展示 MapReduce 结果', '推理和处理记录持久化']),
        ('调优与联调', ['4 项 Hadoop 参数对比', '5 条模块联调记录', 'Django TestCase + strict-hadoop 验收']),
        ('验收结果', ['HDFS：Docker Hadoop HDFS 后端', 'YARN：1 个 RUNNING NodeManager', '8 个作业全部 hadoop-streaming']),
    ]
    for slide_title, bullets in slides:
        add_slide(prs, slide_title, bullets)
    output = DOCS / '答辩PPT_鹫峰林场智能监测系统.pptx'
    prs.save(output)
    return output


def main() -> None:
    outputs = [build_team_report(), *build_member_reports(), build_ppt()]
    for output in outputs:
        print(output)


if __name__ == '__main__':
    main()
