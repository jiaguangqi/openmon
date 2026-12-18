# Openmon

**面向 HPC 集群的轻量级实时监控面板**——一台节点一个单体窗口，上千节点一屏总览。

Openmon 用极简的方式实现了"单体窗口"式的集群监控体验：每个计算节点被压缩成一个黑底彩色的"单体窗口"瓦片，CPU、内存、SWAP、磁盘、NFS、网络、IB 等指标在同一块区域里同时呈现；放大即可看到每核 CPU 的实时柱状、进程与作业，缩小则变成整面节点墙，集群健康状态一目了然。

> 单文件 agent（Python 3 标准库）+ 单页 HTML（无第三方依赖），零安装、零配置、零数据库，可直接在现有集群的任意节点上运行。

## 界面预览

集群监控窗口（2 台真实节点，实时数据）：

![集群监控窗口](docs/screenshots/cluster-wall.png)

鼠标悬停任意节点弹出该节点的完整单体窗口大图：

![悬停大图](docs/screenshots/hover-card.png)

单节点实时单体窗口（每核一列 CPU 柱 + 历史曲线 / 进程 / 作业）：

![单节点单体窗口](docs/screenshots/node-window.png)

1000 节点演示集群（`?demo=1`）：

![1000 节点演示](docs/screenshots/demo-1000-nodes.png)

## 产品用途

### 解决什么问题

- **集群巡检**：值班/运维需要几秒内判断"哪台节点不对劲"——红色/离线瓦片直接标出异常节点，无需逐台 SSH。
- **负载与性能分析**：某台节点 CPU 打满？打开单体窗口立刻看到是哪些核被占满、SYWA 是否偏高、是哪类作业、哪个进程在跑。
- **作业排障**：内置 Slurm 与 LSF 作业采集，节点页直接列出当前运行作业（作业号、用户、作业名、状态、CPU 核数、耗时、节点）。
- **同屏对比**：集群墙把每个节点画成同构的"单体窗口"，不同节点的 CPU/内存/网络形态可以直接用眼睛横向比较。
- **演示与培训**：`?demo=1` 提供 1000 个模拟节点，可离线演示整套监控交互。

### 主要特性

| 特性 | 说明 |
|---|---|
| 单体窗口 | 一个节点 = 一个黑底彩色窗口：左列 SWAP/内存读写/内存使用，中间每核 CPU 柱，右列网络与 IB，底部磁盘/NFS 读写 2×2 |
| 每核 CPU | 有多少核画多少列，常驻浅色底柱，绿色 = CPU ALL，深红 = SYWA，空闲核也清晰可见 |
| 集群节点墙 | 任意数量节点左上角起排、每行列数随窗口宽度自适应；滚轮缩放 / 拖拽平移 / 双击复位；瓦片文字与虚线随缩放等比变化 |
| 缩放分级 | 远看是热力块，放大依次出现色块布局、节点名、数值、完整单体窗口标签；悬停始终弹出完整大图 |
| 筛选与排序 | 全部 / 异常 / 高负载 / 空闲 / 离线 一键筛选；按节点名、CPU、内存、磁盘、作业数排序；支持搜索节点名 |
| 指标全覆盖 | CPU ALL、CPU SYWA、内存使用、内存读/写、SWAP 实时与使用率、磁盘读/写、NFS 读/写、网络收/发、IB 收/发，另含 GPU/功耗/温度扩展位 |
| 作业采集 | Slurm（`squeue`）与 LSF（`bjobs`）双调度器，可同时存在于同一批节点 |
| 历史与详情 | 单节点页提供 15 分钟环形历史曲线、每核/进程列表、作业表；节点墙单击节点打开详情抽屉 |
| 多节点聚合 | 任选一台节点作为聚合端（`PARAMON_NODES`），每秒并发拉取各节点快照；其余节点只跑 agent |
| 零依赖 | Python 3.6+ 标准库、原生 JavaScript + Canvas，无数据库、无第三方包、不落盘 |

## 快速开始

### 1. 在每台被监控节点部署 agent

```bash
mkdir -p /opt/paramon-lite
scp agent.py index.html cluster.html root@<node>:/opt/paramon-lite/
ssh root@<node> 'cd /opt/paramon-lite && setsid python3 agent.py > /var/log/paramon-lite.log 2>&1 < /dev/null &'
```

默认监听 `0.0.0.0:18080`，可用环境变量 `PARAMON_LITE_PORT` 修改端口。

访问 `http://<node>:18080/node` 即可看到该节点的实时单体窗口。

### 2. 配置集群聚合（可选）

选一台节点（通常是管理节点）作为聚合端，启动时告知各节点地址：

```bash
cd /opt/paramon-lite
PARAMON_NODES="node01=http://node01:18080,node02=http://node02:18080" \
  setsid python3 agent.py > /var/log/paramon-lite.log 2>&1 < /dev/null &
```

- `http://<聚合端>:18080/` → 集群监控窗口（节点墙）
- `http://<聚合端>:18080/?demo=1` → 1000 节点演示集群
- `http://<聚合端>:18080/node` → 本机单体窗口
- 每台节点自己的 `http://<node>:18080/node` → 该节点单体窗口

> 聚合端同样需要运行本机 agent（`/api/snapshot` 由它提供），所以每台节点部署的 `agent.py` 是同一份文件。

### 3. systemd 常驻（生产建议）

```ini
[Unit]
Description=Openmon node agent
After=network.target

[Service]
Environment=PARAMON_NODES=node01=http://node01:18080,node02=http://node02:18080
ExecStart=/usr/bin/python3 /opt/paramon-lite/agent.py
Restart=always
RestartSec=3

[Install]
WantedBy=multi-user.target
```

## 使用说明

### 集群监控窗口 `/`

- **鼠标悬停**：弹出该节点完整单体窗口大图 + 指标明细（CPU/内存/SWAP/磁盘/网络/IB/作业数）
- **单击节点**：右侧详情抽屉，真实节点可跳转其单体窗口
- **滚轮缩放**：以左上角为锚点放大/缩小，文字与线框等比变化
- **拖拽 / 双击**：平移画布 / 重置到适应窗口（左上角对齐）
- **工具栏**：筛选（全部/异常/高负载/空闲/离线）、排序、搜索、缩放 ±、适应窗口、暂停刷新
- **汇总条**：节点数、在线/离线/异常数、CPU 均值、内存均值、磁盘/网络/IB 合计、作业节点占比
- **离线/异常**：整块红底瓦片 + 黑窗格剪影

### 单节点窗口 `/node`

- 快捷键 `W` 历史曲线、`P` 每核与进程、`J` 作业（Slurm + LSF）
- 每核 CPU 柱悬停显示核号 / ALL / SYWA / 占用进程
- 顶部显示节点型号、核数、内存、load、运行时长

### 指标与数据源

| 指标 | 数据源 | 满量程 |
|---|---|---|
| CPU ALL | `/proc/stat` | 100% |
| CPU SYWA | `/proc/stat` (sys+iowait) | 100% |
| 内存使用率 | `/proc/meminfo` (MemAvailable) | 100% |
| 内存读/写速率 | `/proc/vmstat` pgpgin/pgpgout（代理） | 100 GB/s |
| SWAP 实时 / 使用率 | `/proc/meminfo` | 100% |
| 磁盘读/写 | `/proc/diskstats` 整盘差分 | 100 MB/s |
| NFS 读/写 | `/proc/self/mountstats` | 100 MB/s |
| 网络收/发 | `/proc/net/dev`（排除 lo/veth/docker 等） | 120 MB/s |
| IB 收/发 | `/sys/class/infiniband/*/ports/*/counters` | 1500 MB/s |
| 每核 CPU | `/proc/stat` cpuN | — |
| 进程 | `/proc/<pid>/stat` + `statm` | — |
| 作业 | `squeue`（Slurm）+ `bjobs`（LSF） | — |
| 扩展项 | GPU `/sys/class/drm`、powercap 功耗、thermal 温度（按硬件存在与否显示） | — |

## 架构

```
                ┌─────────────── 被监控节点（每台一个 agent.py） ───────────────┐
                │  /proc、/sys、squeue、bjobs  ──►  Sampler（1s 采样）            │
                │  HTTP :18080  /api/snapshot /api/history /node                  │
                └───────────────────────────┬────────────────────────────────────┘
                                            │ 每秒并发拉取 /api/snapshot
                ┌───────────────────────────▼────────────────────────────────────┐
                │  聚合端（PARAMON_NODES 指定的节点，同样跑 agent.py）              │
                │  RealCluster ──► /api/cluster ──► cluster.html（节点墙）         │
                │  DemoCluster ──► /api/cluster?demo=1（1000 节点模拟）            │
                └────────────────────────────────────────────────────────────────┘
```

- **无独立 server**：聚合逻辑内置于 `agent.py`，指定 `PARAMON_NODES` 的那台节点兼任聚合端
- **纯内存**：只有 15 分钟 @1s 环形缓冲，不写磁盘（实测 1000 节点演示约 19MB 内存、磁盘占用约 100KB、日志约 4KB）
- **HTTP 接口**：`/api/snapshot`（本机最新快照）、`/api/history`（历史序列）、`/api/cluster`（集群聚合，支持 `?demo=1`）、`/api/health`
- **前端**：单页原生 JS + Canvas，设备像素比自适应；瓦片细节按设备像素宽度分级，页面缩放即升级细节；快照 gzip 压缩、`Cache-Control: no-store`

## 已知限制（PoC 阶段）

- 无认证、无 HTTPS：仅适合内网/受信网络使用（接口监听 0.0.0.0:18080）
- CPU 有效计算比例 / AVX% / CPI / LLCM% 等微架构指标未实现（需 perf 硬件计数器）
- 历史数据仅内存保留 15 分钟，无持久化、无告警规则引擎
- 内存读写为 vmstat 代理，非真实内存带宽
- 聚合端每秒串行/并发拉取各节点快照，节点规模很大时（>1000）建议改为推送或分层聚合
- 无 GPU 实机验证、无 IB 实机验证（代码已按 `/sys/class/infiniband` 实现）

## 路线图

- [ ] 服务端历史落库（VictoriaMetrics / ClickHouse）与告警规则（离线 >10s 黄 / >30s 红、CPU/内存/SWAP 阈值）
- [ ] 认证与只读/管理员权限，HTTPS
- [ ] WebSocket / SSE 增量推送，支撑 1000+ 真实节点
- [ ] perf 硬件计数器接入（有效计算比例、CPI、LLCM）
- [ ] 作业基线对比、异常检测
- [ ] 节点分组/机柜视图、搜索高亮

## 文件说明

| 文件 | 说明 |
|---|---|
| `agent.py` | 节点采集 agent + 集群聚合 + HTTP 服务（Python 3.6+ 标准库） |
| `cluster.html` | 集群监控窗口（节点墙）前端 |
| `index.html` | 单节点实时单体窗口前端（历史 / 每核 / 进程 / 作业） |
| `docs/screenshots/` | 界面截图 |

## 生产集群部署：推送模式（v14）

- 拓扑：只有管理节点 `monitor01` 跑 Web 服务；各计算节点只跑采集端，不监听任何端口
- 节点端：systemd `paramon-lite.service`，环境变量 `PARAMON_PUSH=http://monitor01:18080`、`PARAMON_JOBS_INTERVAL=10`；`PushAgent` 每秒把本机快照 gzip 后 POST 到聚合端 `/api/push`（约 7KB/s/节点）
- 聚合端（`monitor01`）：环境变量 `PARAMON_NODES=node1,node2,...`（纯节点名列表）；`Handler.push_store` 保存各节点最新快照，`RealCluster` 直接从 push_store 组装 `/api/cluster`；`monitor01` 自身也经本地 HTTP 推送进集群墙
- 节点新鲜度用服务端接收时间 `_recv_ts` 判断（集群内时钟可能不同步，以服务端接收时间为准）
- 单节点详情也从 `monitor01` 提供：`/node?node=<节点名>`，对应 `/api/snapshot?node=`、`/api/history?node=` 从 push_store 取；集群墙抽屉链接改为 `/node?node=...`
- 作业数只统计 nodelist 含本节点的作业（PENDING 不再计入每个节点）
- 部署范围：Slurm 全部计算节点 + 管理节点自身；已 drained/down 的节点显示为离线红瓦片
- 访问：`http://<管理节点>:18080/`（客户端需能路由到集群内网）

## 交互优化（v15–v17）

- 集群墙滚轮：普通滚轮为上下翻页（纵向滚动节点网格）；**Ctrl + 滚轮** 才缩放（0.5×–8×，左上角对齐）
- 缩放后自动重排：按缩放后的瓦片宽度重新计算列数（自适应窗口宽度），放大时列数减少、行数增多可纵向滚动，缩小时全部节点收回一屏；窗口尺寸变化时也按当前倍率重排
- 工具栏 `＋/－`、`适应窗口`、双击空白区域、URL `?zoom=` 与滚轮缩放统一使用同一倍率
- **双击某个节点**：直接进入该节点的单节点页面 `/node?node=<节点名>`（由管理节点提供）；单击仍打开右侧详情抽屉
- 拖拽改为仅纵向平移，并限制在第一行到最后一行之间

## 分区筛选与按分区分组排序（v18）

- 聚合端定期（30s）从管理节点本地的 `sinfo -h -N -o "%N %P"` 读取节点→Slurm 分区映射，节点数据新增 `partitions` 字段，`/api/cluster` 顶层新增 `partitions` 分区名列表（demo 演示模式无分区）
- 集群墙工具栏在筛选按钮右侧新增「分区」下拉框：选择某个分区后只显示该分区内的节点（可与异常/空闲等状态筛选、搜索叠加），选「全部分区」恢复全部
- 排序下拉新增「分区」：按节点所属第一个分区名分组排列（组内按节点名），便于按分区查看整行节点
- 节点悬停大图与详情抽屉显示该节点所属分区；URL 支持 `?part=<分区名>` 直达

## 管理节点筛选（v19）

- 聚合端根据 Slurm 分区节点表自动为节点分类：在 Slurm 里的为 `compute`，聚合端自身为 `master`，其余（登录/存储/IO/管理节点）为 `service`
- 集群墙筛选栏新增「管理节点」按钮（`?filter=mgmt`）：只显示所有非 Slurm 的服务类节点（登录节点、存储/IO 节点、其他管理节点）
- 节点详情抽屉与悬停大图的「类型」列会显示 `service` / `master` / `compute`

## VictoriaMetrics 数据源模式（v20）

- 聚合端设置 `PARAMON_VM_URL=http://<victoriametrics-host>:8428` 后进入 VM 模式：**计算节点上不需要任何 agent**，只有管理节点一个 Web 进程每 2 秒向 VictoriaMetrics 发约 18 条 PromQL 查询（`/api/v1/query`，POST form），一次返回全集群指标
- 节点名解析：新 node_exporter 的序列只有 `instance` 标签，主机名取自 `node_uname_info{nodename}`，按 `instance -> nodename` 映射
- 指标映射：CPU ALL/SYWA 与每核柱（`rate(node_cpu_seconds_total[1m])`，SYWA = system+iowait）、内存（MemAvailable/MemTotal）、SWAP、磁盘读/写、网络收/发、IB 收/发、内存读/写（`node_vmstat_pgpgin/pgpgout` 页/秒换算 MB/s）、RAPL 功耗、hwmon 温度、load1
- 在线判断用 `up` + 样本新鲜度（`time() - timestamp(node_boot_time_seconds)`，>120s 视为离线）
- 作业数/作业列表：聚合端每 3 秒执行一次 `squeue -t RUNNING,COMPLETING` 取全集群作业，按展开后的 nodelist 分发到各节点
- 单节点页 `/node?node=<名>`：VM 模式下的快照由聚合端按 node 汇总构造；历史曲线来自聚合端内存环形缓冲（每 2s 一点，最多 900 点）
- 混合模式：VM 里没有的节点（如未装 node_exporter 的存储节点）可以继续用推送 agent，聚合端会用 push_store 的数据补位（`PARAMON_PUSH=http://<monitor-host>:18080`）
- 未设置 `PARAMON_VM_URL` 时行为不变（推送/拉取/演示模式）
