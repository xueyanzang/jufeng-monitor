import argparse
import shutil
from pathlib import Path


ROOT = Path(__file__).resolve().parent.parent
DEFAULT_NAME = '鹫峰林场智能监测系统_课程设计提交包'
EXCLUDE_DIRS = {
    '.git',
    '__pycache__',
    '.pytest_cache',
    'data',
    'logs',
    'outputs',
    'release_package',
    'media',
    'staticfiles',
    'vendor',
}
EXCLUDE_FILES = {'db.sqlite3', 'runserver.pid', 'task.pdf', 'task_text.txt'}
EXCLUDE_SUFFIXES = {'.pyc', '.pyo'}
INCLUDE_ROOTS = [
    'manage.py',
    'requirements.txt',
    'README.md',
    '.gitignore',
    '.dockerignore',
    'docker-compose.yml',
    'jufeng_monitor',
    'monitoring',
    'templates',
    'ml_models',
    'scripts',
    'docs',
]


def should_skip(path: Path) -> bool:
    relative = path.relative_to(ROOT)
    if any(part in EXCLUDE_DIRS for part in relative.parts):
        return True
    if path.name in EXCLUDE_FILES:
        return True
    return path.suffix in EXCLUDE_SUFFIXES


def copy_item(src: Path, dst: Path) -> None:
    if should_skip(src):
        return
    if src.is_dir():
        dst.mkdir(parents=True, exist_ok=True)
        for child in src.iterdir():
            copy_item(child, dst / child.name)
    else:
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dst)


def build_package(name: str) -> Path:
    package_root = ROOT / 'release_package'
    stage = package_root / name
    zip_base = package_root / name
    if package_root.exists():
        shutil.rmtree(package_root)
    stage.mkdir(parents=True)
    for item in INCLUDE_ROOTS:
        src = ROOT / item
        if src.exists():
            copy_item(src, stage / item)
    archive = shutil.make_archive(str(zip_base), 'zip', stage)
    return Path(archive)


def main() -> None:
    parser = argparse.ArgumentParser(description='Build the coursework release package.')
    parser.add_argument('--name', default=DEFAULT_NAME)
    args = parser.parse_args()
    archive = build_package(args.name)
    files = sum(1 for path in (ROOT / 'release_package' / args.name).rglob('*') if path.is_file())
    print(f'created={archive}')
    print(f'files={files}')
    print(f'bytes={archive.stat().st_size}')


if __name__ == '__main__':
    main()
