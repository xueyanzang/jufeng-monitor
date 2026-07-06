"""Debug CSRF login issue"""
import os
import re

os.environ['DJANGO_SETTINGS_MODULE'] = 'jufeng_monitor.settings'

import django
django.setup()

from django.contrib.auth import authenticate
from django.test import Client

# ===== 1. 测试密码 =====
print("=" * 50)
print("1. 密码测试")
print("=" * 50)

for username, pwd in [('admin','admin123456'), ('admin','admin123')]:
    u = authenticate(username=username, password=pwd)
    print(f'  {username} / {pwd}: {"OK" if u else "密码错误"}')

# ===== 2. 测试 CSRF 登录 =====
print()
print("=" * 50)
print("2. CSRF 登录测试")
print("=" * 50)

c = Client(enforce_csrf_checks=True)

# GET 登录页
resp = c.get('/accounts/login/')
print(f'  GET status={resp.status_code}')

# 找 CSRF token
match = re.search(
    r'name="csrfmiddlewaretoken" value="([^"]+)"',
    resp.content.decode()
)
if match:
    token = match.group(1)
    print(f'  CSRF token: {token[:30]}...')
else:
    print('  ❌ 未找到 CSRF token')
    print(resp.content.decode()[:500])

# POST 登录
resp2 = c.post('/accounts/login/', {
    'username': 'admin',
    'password': 'admin123456',
    'csrfmiddlewaretoken': token,
})
print(f'  POST status={resp2.status_code}')

if resp2.status_code == 302:
    print('  ✅ 登录成功（302 重定向到首页）')
    # 跟随重定向
    resp3 = c.get('/')
    print(f'  GET / status={resp3.status_code}')
    if resp3.status_code == 200:
        print('  ✅ 已登录，成功访问首页')
    # 测试 api
    resp4 = c.get('/api/status/')
    print(f'  GET /api/status/ status={resp4.status_code}')
    if resp4.status_code == 200:
        import json
        data = resp4.json()
        print(f'  ✅ API: {json.dumps(data, ensure_ascii=False)}')
else:
    html = resp2.content.decode()
    print(f'  ❌ 登录失败（状态码 {resp2.status_code}）')
    if 'csrf' in html.lower():
        print('  → CSRF token 问题')
    if '错误' in html or 'correct' in html.lower():
        print('  → 用户名或密码错误')

# ===== 3. 检查密码是否缓存 =====
print()
print("=" * 50)
print("3. 密码哈希检查")
print("=" * 50)

from django.contrib.auth.models import User
u = User.objects.get(username='admin')
print(f'  admin 密码哈希: {u.password[:30]}...')
# 尝试各种可能的密码
for pwd_attempt in ['admin123456', 'admin123', 'admin1234', 'password', '123456']:
    if u.check_password(pwd_attempt):
        print(f'  ✅ 实际密码是: {pwd_attempt}')
        break
