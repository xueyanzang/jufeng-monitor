import os
os.environ['DJANGO_SETTINGS_MODULE'] = 'jufeng_monitor.settings'

import django
django.setup()

from django.contrib.auth.models import User
from django.contrib.auth import authenticate

users_passwords = {
    'admin': 'admin123456',
    'forest_admin': 'fadmin123456',
    'patrol_user': 'patrol123456',
    'researcher': 'research123456',
    'forest_user': 'forest123456',
}

for username, pwd in users_passwords.items():
    try:
        u = User.objects.get(username=username)
        u.set_password(pwd)
        u.save()
        check = authenticate(username=username, password=pwd)
        status = '通过' if check else '失败'
        print(f'{username}: 密码 {pwd} → {status}')
    except User.DoesNotExist:
        print(f'{username}: 用户不存在')
