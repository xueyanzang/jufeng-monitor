from __future__ import annotations

import hashlib
import mimetypes
import os
import shlex
import shutil
import subprocess
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

from django.conf import settings


@dataclass(frozen=True)
class HdfsFile:
    path: str
    size: int
    modified_at: float
    content_type: str
    checksum: str


class HdfsClient(Protocol):
    backend_name: str

    def clean_path(self, path: str) -> str: ...
    def display_path(self, path: str) -> str: ...
    def put_bytes(self, path: str, data: bytes) -> HdfsFile: ...
    def put_text(self, path: str, content: str) -> HdfsFile: ...
    def read_bytes(self, path: str) -> bytes: ...
    def read_text(self, path: str) -> str: ...
    def delete(self, path: str) -> None: ...
    def list_files(self) -> list[HdfsFile]: ...
    def describe(self, path: str) -> HdfsFile: ...
    def exists(self, path: str) -> bool: ...


class PathMixin:
    def clean_path(self, path: str) -> str:
        raw_path = (path or '').replace('\\', '/').strip()
        if raw_path.startswith('/'):
            raw_path = raw_path[1:]
        parts = [part for part in raw_path.split('/') if part not in ('', '.')]
        if not parts or any(part == '..' for part in parts):
            raise ValueError('HDFS 路径不能为空，也不能包含上级目录引用。')
        return '/'.join(parts)

    def display_path(self, path: str) -> str:
        return '/' + self.clean_path(path)


class LocalHdfsClient(PathMixin):
    """HDFS-compatible adapter backed by local files for unit tests only."""

    backend_name = '本地 HDFS 兼容后端'

    def __init__(self, root: Path | None = None):
        self.root = Path(root or settings.LOCAL_HDFS_ROOT)
        self.root.mkdir(parents=True, exist_ok=True)

    def local_path(self, path: str) -> Path:
        # clean_path() 已验证无 '..' 遍历攻击，直接拼接即可，无需 resolve()
        clean = self.clean_path(path)
        return self.root / clean

    def put_bytes(self, path: str, data: bytes) -> HdfsFile:
        target = self.local_path(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
        content_type = mimetypes.guess_type(target.name)[0] or 'application/octet-stream'
        return HdfsFile(
            path=self.display_path(path),
            size=len(data),
            modified_at=target.stat().st_mtime,
            content_type=content_type,
            checksum=hashlib.sha256(data).hexdigest()[:16],
        )

    def put_text(self, path: str, content: str) -> HdfsFile:
        return self.put_bytes(path, content.encode('utf-8'))

    def read_bytes(self, path: str) -> bytes:
        return self.local_path(path).read_bytes()

    def read_text(self, path: str) -> str:
        return self.read_bytes(path).decode('utf-8')

    def delete(self, path: str) -> None:
        target = self.local_path(path)
        if target.exists():
            target.unlink()

    def list_files(self) -> list[HdfsFile]:
        # os.scandir() 在 Windows 上通过 FindFirstFile 一次获取 size/mtime，
        # entry.stat() 复用缓存数据，不产生额外系统调用
        files: list[HdfsFile] = []

        def _scan(directory: str) -> None:
            with os.scandir(directory) as it:
                for entry in it:
                    if entry.is_file(follow_symlinks=False):
                        st = entry.stat(follow_symlinks=False)
                        rel = '/' + os.path.relpath(entry.path, self.root).replace('\\', '/')
                        content_type = mimetypes.guess_type(entry.name)[0] or 'application/octet-stream'
                        checksum_src = f'{st.st_size}:{st.st_mtime}'.encode()
                        files.append(HdfsFile(
                            path=rel,
                            size=st.st_size,
                            modified_at=st.st_mtime,
                            content_type=content_type,
                            checksum=hashlib.sha256(checksum_src).hexdigest()[:16],
                        ))
                    elif entry.is_dir(follow_symlinks=False):
                        _scan(entry.path)

        _scan(str(self.root))
        files.sort(key=lambda f: f.path)
        return files

    def describe(self, path: str) -> HdfsFile:
        target = self.local_path(path)
        stat = target.stat()
        content_type = mimetypes.guess_type(target.name)[0] or 'application/octet-stream'
        # 用 size+mtime 生成 checksum，避免读取大文件（sensor_readings.csv 等）
        checksum_src = f'{stat.st_size}:{stat.st_mtime}'.encode()
        return HdfsFile(
            path=self.display_path(path),
            size=stat.st_size,
            modified_at=stat.st_mtime,
            content_type=content_type,
            checksum=hashlib.sha256(checksum_src).hexdigest()[:16],
        )

    def exists(self, path: str) -> bool:
        return self.local_path(path).exists()

    def append_text(self, path: str, line: str) -> None:
        """直接以追加模式写入单行，避免读回整个文件。"""
        target = self.local_path(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        with open(target, 'a', encoding='utf-8') as f:
            f.write(line)
        # 同步 HdfsArtifact 元数据（size 字段），避免 DB 与文件失步
        try:
            from django.apps import apps
            HdfsArtifact = apps.get_model('monitoring', 'HdfsArtifact')
            display = self.display_path(path)
            new_size = target.stat().st_size
            HdfsArtifact.objects.filter(path=display).update(size=new_size)
        except Exception:
            pass


class HadoopCliHdfsClient(PathMixin):
    """HDFS backend using real `hdfs dfs` commands."""

    backend_name = 'Hadoop CLI HDFS 后端'

    def __init__(self, hdfs_root: str | None = None, command: str | None = None, timeout: int = 60):
        self.hdfs_root = (hdfs_root or settings.HADOOP_HDFS_ROOT).rstrip('/') or '/'
        self.command = command or settings.HDFS_COMMAND
        self.timeout = timeout

    @classmethod
    def is_available(cls) -> bool:
        command = getattr(settings, 'HDFS_COMMAND', 'hdfs')
        return shutil.which(command) is not None

    def hdfs_path(self, path: str) -> str:
        clean = self.clean_path(path)
        if self.hdfs_root == '/':
            return '/' + clean
        return f'{self.hdfs_root}/{clean}'

    def _run(self, args: list[str], input_bytes: bytes | None = None, check: bool = True) -> subprocess.CompletedProcess:
        proc = subprocess.run(
            [self.command, 'dfs', *args],
            input=input_bytes,
            capture_output=True,
            timeout=self.timeout,
        )
        if check and proc.returncode != 0:
            stderr = proc.stderr.decode('utf-8', errors='replace').strip()
            raise RuntimeError(f'HDFS 命令执行失败：hdfs dfs {" ".join(args)}\n{stderr}')
        return proc

    def put_bytes(self, path: str, data: bytes) -> HdfsFile:
        hdfs_path = self.hdfs_path(path)
        parent = hdfs_path.rsplit('/', 1)[0] or '/'
        self._run(['-mkdir', '-p', parent])
        with tempfile.NamedTemporaryFile(delete=False) as handle:
            handle.write(data)
            temp_name = handle.name
        try:
            self._run(['-put', '-f', temp_name, hdfs_path])
        finally:
            os.unlink(temp_name)
        return self.describe(path)

    def put_text(self, path: str, content: str) -> HdfsFile:
        return self.put_bytes(path, content.encode('utf-8'))

    def read_bytes(self, path: str) -> bytes:
        return self._run(['-cat', self.hdfs_path(path)]).stdout

    def read_text(self, path: str) -> str:
        return self.read_bytes(path).decode('utf-8')

    def delete(self, path: str) -> None:
        self._run(['-rm', '-f', self.hdfs_path(path)], check=False)

    def append_text(self, path: str, line: str) -> None:
        """用 hdfs dfs -appendToFile 追加单行，符合 HDFS 原生追加语义。"""
        hdfs_path = self.hdfs_path(path)
        parent = hdfs_path.rsplit('/', 1)[0] or '/'
        self._run(['-mkdir', '-p', parent], check=False)
        self._run(['-appendToFile', '-', hdfs_path], input_bytes=line.encode('utf-8'))

    def exists(self, path: str) -> bool:
        return self._run(['-test', '-e', self.hdfs_path(path)], check=False).returncode == 0

    def describe(self, path: str) -> HdfsFile:
        hdfs_path = self.hdfs_path(path)
        stat = self._run(['-stat', '%b\t%Y', hdfs_path]).stdout.decode('utf-8').strip()
        size_text, modified_text = stat.split('\t')
        size = int(size_text)
        modified_at = float(modified_text)
        content_type = mimetypes.guess_type(path)[0] or 'application/octet-stream'
        checksum_src = f'{size}:{modified_at}'.encode()
        return HdfsFile(
            path=self.display_path(path),
            size=size,
            modified_at=modified_at,
            content_type=content_type,
            checksum=hashlib.sha256(checksum_src).hexdigest()[:16],
        )

    def list_files(self) -> list[HdfsFile]:
        proc = self._run(['-ls', '-R', self.hdfs_root], check=False)
        if proc.returncode != 0:
            return []
        files: list[HdfsFile] = []
        for line in proc.stdout.decode('utf-8', errors='replace').splitlines():
            parts = line.split()
            if len(parts) < 8 or parts[0].startswith('d'):
                continue
            full_path = parts[-1]
            prefix = self.hdfs_root.rstrip('/') + '/'
            if full_path.startswith(prefix):
                files.append(self.describe(full_path[len(prefix):]))
        return files


class DockerComposeHdfsClient(HadoopCliHdfsClient):
    """HDFS backend executed inside the Docker Hadoop cluster."""

    backend_name = 'Docker Hadoop HDFS 后端'

    def __init__(self, hdfs_root: str | None = None, timeout: int = 90):
        super().__init__(hdfs_root=hdfs_root, command='hdfs', timeout=timeout)
        self.service = getattr(settings, 'HADOOP_DOCKER_HDFS_SERVICE', 'namenode')
        self.compose = shlex.split(getattr(settings, 'DOCKER_COMPOSE_COMMAND', 'docker compose'))

    @classmethod
    def is_available(cls) -> bool:
        return shutil.which('docker') is not None

    def _run(self, args: list[str], input_bytes: bytes | None = None, check: bool = True) -> subprocess.CompletedProcess:
        command = [*self.compose, 'exec', '-T', self.service, 'hdfs', 'dfs', *args]
        proc = subprocess.run(
            command,
            input=input_bytes,
            capture_output=True,
            timeout=self.timeout,
            cwd=settings.BASE_DIR,
        )
        if check and proc.returncode != 0:
            stderr = proc.stderr.decode('utf-8', errors='replace').strip()
            raise RuntimeError(f'Docker HDFS 命令执行失败：{" ".join(command)}\n{stderr}')
        return proc

    def put_bytes(self, path: str, data: bytes) -> HdfsFile:
        hdfs_path = self.hdfs_path(path)
        parent = hdfs_path.rsplit('/', 1)[0] or '/'
        self._run(['-mkdir', '-p', parent])
        self._run(['-put', '-f', '-', hdfs_path], input_bytes=data)
        return self.describe(path)


def create_hdfs_client() -> HdfsClient:
    backend = getattr(settings, 'HDFS_BACKEND', 'auto').lower()
    if backend == 'hadoop':
        return HadoopCliHdfsClient()
    if backend == 'docker':
        return DockerComposeHdfsClient()
    if backend == 'auto' and HadoopCliHdfsClient.is_available():
        return HadoopCliHdfsClient()
    return LocalHdfsClient()


_backend_status_cache: dict | None = None


def hdfs_backend_status() -> dict[str, str | bool]:
    global _backend_status_cache
    if _backend_status_cache is None:
        client = create_hdfs_client()
        _backend_status_cache = {
            'backend': client.backend_name,
            'hadoop_available': HadoopCliHdfsClient.is_available() or DockerComposeHdfsClient.is_available(),
            'mode': getattr(settings, 'HDFS_BACKEND', 'auto'),
            'root': getattr(settings, 'HADOOP_HDFS_ROOT', '/jufeng_monitor'),
        }
    return _backend_status_cache
