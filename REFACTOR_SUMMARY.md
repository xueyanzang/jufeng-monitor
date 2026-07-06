# 导航结构重构总结

## 概述
将现有的平铺式侧边栏（14个导航项）重构为"大类侧边栏 + 顶部快捷入口"的两层导航结构。

---

## 修改文件

### 1. `templates/monitoring/base.html` - 侧边栏结构重构

#### 侧边栏改进
- **从 `.nav-list` 改为 `.nav-categories`**：5个大类导航，取代原有的14个平铺项
  - 📊 监测总览（全角色）
  - 🌿 生态监测（全角色）
  - 🗄️ 数据管理（管理员/林场管理员/巡护员/科研）
  - 🛡️ 巡护安防（管理员/林场管理员/巡护员，科研隐藏）
  - ⚙️ 系统管理（管理员/林场管理员，其余隐藏）

- **新增侧边栏收缩功能**：
  - 底部添加 `.sidebar-footer` 和 `#sidebarToggle` 按钮
  - 点击切换侧边栏宽度（展开 200px / 收缩 64px）
  - 收缩状态会触发 CSS 过渡动画
  - 收缩状态存入 `localStorage`，刷新后保持

#### 大类导航激活规则 (JavaScript)
```javascript
{
  'overview': ['/', '/dashboard/'],
  'ecology': ['/analytics/', '/species-timeline/', '/camera-events/', '/ai/'],
  'data': ['/sensor-data/', '/hdfs/', '/processing/'],
  'patrol': ['/patrol/'],
  'system': ['/tuning/', '/integration/', '/api/status/', '/admin/', '/briefing/']
}
```

#### 快捷入口条 (`.quick-nav-bar`)
在 topbar 下方、内容区上方，根据激活的大类动态显示对应的快捷入口：

**监测总览激活** (URL = `/`)
- [系统总览] [每日简报*] [生态监测分析]

**生态监测激活** (URL 包含 `/analytics/` 或 `/species-timeline/` 等)
- [物种活动记录] [摄像头事件录入**] [智能分析识别***]
- ** 除科研人员外全部可见
- *** 除安全巡护员外可见

**数据管理激活** (URL 包含 `/sensor-data/` 等)
- [传感器数据录入] [数据文件管理****] [数据分析中心****]
- **** 仅管理员/林场管理员/科研人员

**巡护安防激活** (URL = `/patrol/`)
- [巡护任务安排]

**系统管理激活** (URL 包含 `/tuning/` 等)
- [系统性能调优] [系统自检报告*****] [运行状态*****] [后台管理*****]
- ***** 仅系统管理员

---

### 2. `monitoring/static/monitoring/styles.css` - 样式扩展

#### 新增样式类

**侧边栏改进**
- `.sidebar` - 支持宽度过渡 `width: 200px`，过渡时间 `0.3s`
- `.sidebar.collapsed` - 收缩状态 `width: 64px`
- `.sidebar.collapsed .brand-text` - 文字隐藏 (opacity/width 过渡)
- `.nav-categories` - 大类导航容器 (flexbox 竖排)
- `.nav-category` - 大类导航链接（带 hover/active 状态）
- `.nav-category.active::before` - 左侧高亮条
- `.sidebar-toggle` - 底部收缩按钮

**快捷入口条**
- `.quick-nav-bar` - 容器样式
  - 高度：52px
  - 背景：`rgba(255,255,255,0.48)` (比 topbar 略深)
  - 边框：细线 `1px solid rgba(168,230,207,0.35)`
  - 横向胶囊按钮布局

- `.quick-btn` - 胶囊按钮样式
  - 默认状态：浅色透明背景 + 边框
  - Hover：背景加深 + 按钮上移
  - Active：绿色描边（`#6BBF9A`） + 阴影

- `.quick-btn.active` - 当前页面高亮
  - 背景：`rgba(168,230,207,0.30)`
  - 边框：`1.5px solid #6BBF9A`
  - 阴影：`0 0 8px rgba(107,191,154,0.25)`

#### 响应式调整
- 768px 以下：调整快捷入口条高度、按钮大小和间距
- 侧边栏收缩按钮在移动设备上仍可用

---

## 功能特性

✅ **侧边栏收缩**
- 点击底部按钮切换展开/收缩
- 平滑 CSS 过渡（0.3s）
- localStorage 持久化状态
- 图标翻转指示方向

✅ **大类激活判断**
- 基于 URL 路径映射
- JavaScript 自动高亮对应大类
- 左侧高亮条视觉反馈

✅ **快捷入口条**
- 纯 Django 模板条件渲染（无 JS 动态变化）
- 根据 `request.path` 显示对应的快捷入口
- 角色权限过滤（复用 `role_name` 模板变量）
- 当前页面按钮自动 active

✅ **样式主题**
- 符合现有薄荷绿主题 (`#6BBF9A`)
- 玻璃质感背景 + 毛玻璃效果
- 细致的过渡动画

---

## 不影响的部分

- ✓ 顶部栏用户信息区保持不变
- ✓ 内容区域布局不变
- ✓ 所有页面具体内容模板不变
- ✓ 其他 CSS 选择器不修改

---

## 测试检查清单

- [ ] 访问 `/` 时，侧边栏"监测总览"高亮，快捷入口显示系统总览/生态监测分析
- [ ] 访问 `/analytics/` 时，侧边栏"生态监测"高亮，快捷入口显示物种记录/摄像头/智能分析
- [ ] 点击侧边栏底部按钮，侧边栏在 200px 和 64px 之间切换
- [ ] 刷新页面，侧边栏收缩状态保持
- [ ] 不同角色登录，导航项和快捷入口根据权限显示/隐藏
- [ ] 移动设备上快捷入口条布局合理
- [ ] 导航项 hover 效果正常，active 状态高亮

---

## 实现细节

### 大类导航激活 (JavaScript)
```javascript
// 根据当前路径返回激活的大类
function getActiveCategory() {
  var categories = {
    'overview': ['/', '/dashboard/'],
    'ecology': ['/analytics/', '/species-timeline/', '/camera-events/', '/ai/'],
    'data': ['/sensor-data/', '/hdfs/', '/processing/'],
    'patrol': ['/patrol/'],
    'system': ['/tuning/', '/integration/', '/api/status/', '/admin/', '/briefing/']
  };
  // ...匹配逻辑...
}
```

### 快捷入口条渲染 (Django 模板)
```django
{% if request.path == '/' %}
  {# 监测总览激活 #}
  <a href="..." class="quick-btn active">系统总览</a>
  ...
{% elif '/analytics/' in request.path or ... %}
  {# 生态监测激活 #}
  ...
{% endif %}
```

### 侧边栏收缩 (CSS 过渡)
```css
.sidebar {
  width: 200px;
  transition: width 0.3s cubic-bezier(0.4, 0, 0.2, 1);
}
.sidebar.collapsed {
  width: 64px;
}
.sidebar.collapsed .nav-label {
  opacity: 0;
  width: 0;
  overflow: hidden;
}
```
