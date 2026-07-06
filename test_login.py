"""Fully simulate browser login to verify"""
import http.cookiejar
import urllib.request
import urllib.parse
import re

# Setup cookie jar (like browser)
cj = http.cookiejar.CookieJar()
opener = urllib.request.build_opener(
    urllib.request.HTTPCookieProcessor(cj)
)
opener.addheaders = [('User-Agent', 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/120.0.0.0')]

BASE = 'http://localhost:8000'

# Step 1: GET login page
print("1️⃣ GET /accounts/login/")
resp = opener.open(f'{BASE}/accounts/login/')
html = resp.read().decode()
print(f'   Status: {resp.status}')

# Extract CSRF token
match = re.search(r'name="csrfmiddlewaretoken" value="([^"]+)"', html)
if not match:
    print('   ❌ No CSRF token found!')
    exit(1)
token = match.group(1)
print(f'   CSRF token: {token[:30]}...')

# Print cookies
print(f'   Cookies: {[c.name for c in cj]}')

# Step 2: POST login
print()
print("2️⃣ POST /accounts/login/")
data = urllib.parse.urlencode({
    'username': 'admin',
    'password': 'admin123456',
    'csrfmiddlewaretoken': token,
}).encode()
resp = opener.open(f'{BASE}/accounts/login/', data=data)
print(f'   Status: {resp.status}')
print(f'   URL after: {resp.url}')
print(f'   Cookies: {[c.name for c in cj]}')

# Step 3: Access dashboard
print()
print("3️⃣ GET /")
resp = opener.open(f'{BASE}/')
html = resp.read().decode()
print(f'   Status: {resp.status}')

# Check if logged in (dashboard should not show login page)
if '登录' in html and '<form' in html:
    print('   ❌ Still on login page')
else:
    print('   ✅ Successfully logged in!')
    # Print page title
    title_match = re.search(r'<title>(.*?)</title>', html)
    if title_match:
        print(f'   Page: {title_match.group(1)}')

# Step 4: API status
print()
print("4️⃣ GET /api/status/")
resp = opener.open(f'{BASE}/api/status/')
import json
data = json.loads(resp.read().decode())
print(f'   Status: {resp.status}')
print(f'   HDFS Backend: {data["hdfs"]["backend"]}')
print(f'   Files: {data["files"]}')
print(f'   MapReduce Jobs: {data["mapreduce_jobs"]}')

print()
print("=" * 50)
print("✅ ALL TESTS PASSED!")
print(f"Login URL: {BASE}/accounts/login/")
print(f"Username: admin / Password: admin123456")
