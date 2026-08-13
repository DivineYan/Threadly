# M4 前端设计:Cogniflow 运营控制台

> 设计准则落实用户 7 条:**Swiss spa 极简 / Jobs-grade 物有所值 / 克制调色板 / 专业图标(无 emoji)/ 间距平衡 / 响应式**。
>
> 本文档即设计样品——用规矩层级、克制语言、精确数值体现审美标准。

---

## 1. 设计原则(落实 7 条)

| # | 用户要求 | 落实 |
|---|---|---|
| 1 | 无 Emoji,专业图标 | 全站 `lucide-react` 线性图标,1.5px stroke,18-20px,色随文,不入色块 |
| 2 | 间距平衡 | 8pt grid;section 32/48px,组件 12/16px,密度统一,不挤不散 |
| 3 | Swiss spa 纯净 | 大量留白,细线分隔(1px #E8E6E1),无重阴影,无渐变,克制动效 |
| 4 | Jobs-grade 物有所值 | Inter 字体 + 精确字号层级 + tabular-nums 数据 + 微妙过渡 150ms |
| 5 | 克制调色板 | 2 色(墨 + 暖象牙底)+ 1 低饱和强调(sage)+ 灰阶 4 级,严格遵守 |
| 6 | 响应式 | 移动优先;sm 单列 drawer,lg sidebar 常驻,xl 内容 max-w 1200 居中 |

**核心信条**:减法。每个元素都要有存在的理由;没有理由就删。

---

## 2. 色板(严格遵守)

```
// 基底(Swiss spa 暖象牙,非纯白)
--canvas:        #FAFAF7   // 页面底
--surface:       #FFFFFF   // 卡片/面板
--surface-alt:   #F4F2ED   // 次级面(表头/hover)

// 墨(文字)
--ink:           #1A1A1A   // 主文字
--ink-soft:      #6E6B65   // 次文字
--ink-faint:     #B5B2AB   // 辅助/meta

// 线(分隔)
--line:          #E8E6E1   // 1px 分隔
--line-strong:   #D4D1CA   // 强分隔

// 强调(唯一彩色,低饱和 sage — 水疗静谧感)
--accent:        #6B7F6E   // 主 CTA/active/链接/灰度可视化
--accent-soft:   #E8ECE7   // accent 底色

// 状态(全部低饱和,不用 web 亮色)
--ok:            #6B7F6E   // 成功(同 accent,克制=成功即常态)
--warn:          #B8916A   // 琥珀(低饱和)
--err:           #9B4A3D   // 暗红(低饱和)
--info:          #5A6B7A   // 暗蓝灰

// 严格遵守:不引入第 3 个彩色。状态色仅用于 dot/badge,不做大面积。
```

**禁忌**:纯黑(#000)、纯白(#fff 作底)、亮红/亮绿/亮黄、渐变、品牌色堆叠。

---

## 3. 字体 & 字号层级

```
字体: Inter(西文)+ 系统中文回退; 数字 tabular-nums
字重: 400 正文 / 500 强调 / 600 标题

H1 页面标题      24px / 600 / -0.01em
H2 区块标题      18px / 600
H3 卡片标题      15px / 600
正文 body        14px / 400 / 1.5 行高
meta/label       12px / 500 / uppercase / letter-spacing 0.08em  ← Swiss 经典
数据数字         14-20px / 500 / tabular-nums
mono(代码/id)    13px / JetBrains Mono / 0.95em
```

**meta uppercase + letter-spacing** 是 Massimo Vignelli / Swiss 那一脉的克制仪式感,用但不滥用。

---

## 4. 间距 & 栅格(8pt grid)

```
// Tailwind spacing 映射(8pt = 2 unit)
8px  = 2   组件内紧贴
12px = 3   组件内
16px = 4   组件间
24px = 6   区块内
32px = 8   区块间
48px = 12  大区段
64px = 16  页面主分割

布局栅格:
- sidebar 固定 240px(窄,克制)
- content max-w 1200px 居中(xl)
- content padding: 32px desktop / 16px mobile
- 卡片 padding: 24px / 内元素 16px
- 表格行高: 48px(呼吸感)
```

**密度原则**:宁可多留白,不挤。Jobs 级 = 空间即奢侈。

---

## 5. 图标规范

- 库:`lucide-react`(线性,1.5px stroke,极简)
- 尺寸:18px(导航/操作)/ 20px(标题伴)/ 14px(meta)
- 颜色:随当前文字色(`currentColor`),不单独着色
- **不放色块/圆背景里**(除 sidebar active 指示,用一条 2px 竖线而非色块)
- 禁:emoji、彩色图标、填充图标、立体阴影

**图标映射**:
- 作业:`Workflow`; 详情:`PanelRight`; 轨迹:`GitBranch`
- 灰度:`GitFork`/`Scale`; 回滚:`Undo2`; 影子:`Eye`
- 分析:`BarChart3`; 对比:`Columns2`
- 触发器:`Clock`/`Webhook`; 叶子:`Plug`; 熔断:`Zap`
- 状态:ok `Check`/warn `AlertCircle`/err `XCircle`/running `Loader`(转,克制速率 1.2s)

---

## 6. 组件原则

- **无圆角过大**:卡片 6px、按钮 4px、输入 4px(瑞士方正感,不软糯)
- **无重阴影**:仅 `0 1px 2px rgba(26,26,26,0.04)` 极浅浮起;大数据面板用 1px 线分隔代替阴影
- **动效**:`150ms cubic-bezier(0.4,0,0.2,1)`,仅 opacity/translate,不用 scale/bounce/elastic
- **状态点**:8px 圆点 + 文字,不用 badge 色块
- **表格**:无外框,仅行间 1px line;表头 meta uppercase 12px ink-faint;无斑马纹(hover 用 surface-alt)
- **按钮**:primary(ink 底白字)/ ghost(透明 ink 字 ink 边)/ text(无底)。**accent 色按钮仅用于 irreversible primary**(如回滚),克制使用
- **抽屉/面板**右侧滑出(右对齐数据核对感),不弹窗居中(Spa 不打断)

---

## 7. 信息架构(8 个页面)

```
App Shell(240 sidebar + content)
├── 1. Overview        总览(系统脉搏)
├── 2. Jobs            作业管理(列表+轨迹)
├── 3. Workflows       工作流模板(DAG 可视化)
├── 4. Prompts         Prompt 版本 + 灰度控制(核心)
├── 5. Analysis        分析结果 + 口径对比
├── 6. Triggers        触发器(webhook/cron)
├── 7. Leaves          叶子注册 + 熔断状态
└── 8. Settings        权限/审计(留位)
```

### 7.1 Overview(总览)
- 4 个指标卡(queued/running/failed/24h succeeded),数字大字号 + meta label
- 作业趋势折线(7 日,recharts,单色 ink 线 + accent 填充极淡)
- 系统状态条(各叶子熔断绿/琥珀点列)

### 7.2 Jobs(作业管理)
- 列表:表格(id/status/business/template/trigger/耗时/创建时间),筛选(status/business),搜索
- 点击行 → 右抽屉详情:Job 元数据 + **Span 树(SVG 自绘)** + 节点列表
- 操作:Cancel / Resume(克制按钮,危险用 err 色)
- Span 树:纵向树形,缩进+连接线(1px ink-faint),每 span 一行(name/status/duration/iteration),失败红点

### 7.3 Workflows(模板)
- 列表 → 详情:DAG **SVG 可视化**(节点框+箭头,seq 线/loop 回边虚线)
- 节点配置表格(只读 M3,编辑留后期)

### 7.4 Prompts(**核心**)
- Prompt 列表 → Variant 管理
- **灰度控制面板**(你的新旧更替需求直观化):
  - 当前 variant 版本链(v1 full → v2 canary 5%)
  - 流量比例 slider(0-100%,改可调 canary)
  - 一键 `Rollback`(err 色克制按钮,二次确认)
  - `Shadow` 开关
  - **对照视图**:v1 vs v2 metrics 列表(orders/likes/ctr),差异高亮(accent)

### 7.5 Analysis(分析 + 口径对比)
- 结果列表(快照指纹/口径/主因/样本/时间)
- **对比视图**:选快照 → v1/v2 并列 breakdown(横向条形,克制单色堆叠)
- 回填入口(选历史快照 + 新口径)

### 7.6 Triggers
- 列表(webhook/cron/manual),cron 表达式 + 下次触发时间
- 新建触发器表单

### 7.7 Leaves
- 叶子注册表(code/kind/base_url/熔断状态/失败计数)
- 熔断状态点 + `Reset` 操作

### 7.8 Settings(留位)
- 权限策略(ABAC)/审计日志(后期)

---

## 8. 数据流 & API 对接

- `@tanstack/react-query` 缓存 GET(作业列表/模板/分析结果),poll 作业状态 2s
- 所有 API 前缀 `/api/v1`(对齐后端)
- 错误:统一 toast(顶部,克制,150ms 滑入,err 色 1px 左边线)
- 加载:骨架屏(ink-faint 块),不用 spinner 全屏(Spa 不打扰)

---

## 9. 响应式断点

```
sm  640   移动:sidebar 变 drawer(hamburger),单列,表格横向滚动
md  768   平板:2 列指标卡
lg  1024  桌面:sidebar 常驻 240px
xl  1280  内容 max-w 1200 居中
2xl 1536  大屏不继续放宽(克制=不贪)
```

**移动端**:抽屉变底部 sheet(predicate 优雅降级),表格转卡片列表。

---

## 10. 技术栈

| 层 | 选型 | 理由 |
|---|---|---|
| 构建 | Vite + React 18 + TS | 快、现代 |
| 样式 | Tailwind(自定义主题,严控色板) | 精确控制,无预制风格污染 |
| 图标 | lucide-react | 线性极简,符合 Swiss |
| 字体 | Inter(+JetBrains Mono id/代码) | 现代 Swiss 感 |
| 路由 | react-router v6 | 主流 |
| 数据 | @tanstack/react-query | 缓存/poll,简约 |
| 图表 | recharts(克制单色) | 分析/dashboard 唯一彩色需求 |
| 工具 | clsx | 条件 class |

**不引**:antd/MUI/chakra(UI 库默认风格重、企业感)、redux(过重)、emotion(styled 复杂)。

---

## 11. 动效(克制)

- 路由切换:opacity 150ms(无 slide)
- 抽屉:translateX 200ms ease-out
- hover:bg 150ms(无 scale)
- 状态点变化:opacity 200ms
- **禁**:bounce/elastic/parallax/自动轮播/大面积动画。Spa 静谧。

---

## 12. 实现顺序

| 步 | 内容 |
|---|---|
| 0 | 设计 review(色板/字体/间距/图标方向对不对) ← **现在这里** |
| 1 | 项目骨架(Vite+TS+Tailwind 主题+Inter)+ AppShell(sidebar/topbar) |
| 2 | Overview + Jobs(列表/抽屉/Span 树 SVG) |
| 3 | Prompts + 灰度控制(核心,你的需求) |
| 4 | Analysis + 口径对比 |
| 5 | Workflows DAG / Triggers / Leaves |
| 6 | 响应式打磨 + 动效 + 响应式移动端 |

---

## 13. 待你确认的审美方向

1. **强调色 sage `#6B7F6E`**(水疗静谧绿)— 还是你想要 slate blue / 暖陶土 / 纯墨黑单色?
2. **字体 Inter** — 还是用更人文的 Fraunces 衬线作标题(Spa 高端感可加人文衬线)?我倾向 Inter 全站统一更克制。
3. **圆角 4-6px 方正** — 还是 0(极端 Vignelli 方正)/ 8(略柔)?我倾向 4-6。

这 3 点你有倾向就说;没倾向我按上面默认走。
