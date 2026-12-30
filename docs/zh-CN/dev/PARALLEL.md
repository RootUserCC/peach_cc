# 并行处理与复核

## 从源码运行

使用 Python 3.14、uv、Node.js 24 以上，按 [开发环境](DEVELOPING.md) 准备依赖和媒体工具。前端改动仅提交源码，切换分支或首次检出后必须重建。以下命令在仓库根目录用 PowerShell 执行。

```powershell
uv sync --locked --all-extras
npm --prefix frontend ci
npm --prefix frontend run build
$env:PEACH_DATA_ROOT = Join-Path $env:LOCALAPPDATA 'PeachParallelExample'
& .\.venv\Scripts\python.exe scripts/serve_parallel.py --setup --port 18980 --no-mdns --no-ledger-sync
```

仅在空目录首次设置时带 `--setup`，访问 http://127.0.0.1:18980/ 。完成设置后按提示退出并去掉该参数重启。入口默认仅监听本机，沿用 Peach 的认证和数据库选择。不要让两个实例同时打开同一数据目录。FFmpeg、ffprobe 可通过 PEACH_FFMPEG 和 PEACH_FFPROBE 指定，入口也识别仓库 tools/ffmpeg/bin 和 tools/face-models。模型、运行时、凭据均需自行准备。

## 并发及边界

- 入口默认 PEACH_PREFETCH=8，已有环境变量优先。普通入口也可显式设置此值。选择全速后，外采最多同时处理 8 部，暂存窗口最多 24 部，慢片等待期间继续补位。写库及断点按序提交，已预取不等于已成功。单片站点排队从单片计时中扣除，全局时间、请求、流量及冷却仍有效。
- 全量与增量扫描可提前探测已登记的影片，范围核对和去重后再分批交叠处理配套、预览、垃圾检查及外采。目录、探测、NFO、本地海报、OCR 上限各 8，预览 6，独立封面补修 4。本地读盘上限 8，云盘共享 3，慢读或异常降压。PEACH_CLOUD_ROOTS 可用分号分隔挂载路径前缀。直连 SMB 等兼容路径可能串行。
- Windows D3D11VA 最多 3 路，自动识别常见独显，PEACH_GPU_NAME 可指定 FFmpeg 设备名片段。失败或持续慢于 CPU 时软解。垃圾识别使用资产身份、算法版本及预览摘要。旧预览迁移后可设置 PEACH_LEGACY_SNAPSHOTS 为原预览目录绝对路径，PEACH_BACKUP_SNAPSHOTS 为保留时间戳的可信只读副本绝对路径，PEACH_DATA_ROOT 为新数据根。只校验对应备份，不写旧库。不匹配时重新识别。
- 外采按 AV01、JavDB、其他适用来源依次补缺，保留本地及人工资料，沿用来源分支的 AV01 解析和 DMM 封面证据。默认 www.av01.media，设置 PEACH_AV01_DOMAIN=av01.tv 可指定 www.av01.tv，不在访问受限时切换域名。站点不可用会减少命中。手工复核页刷新后按显示顺序预选首个有效来源，手动选择优先。卡片仍需自行勾选和确认，重载页面会丢失未提交选择。

## 验证与回退

```powershell
npm --prefix frontend run typecheck
npm --prefix frontend test -- test/react/review.test.tsx
& .\.venv\Scripts\python.exe -m unittest discover -s tests -p "test_parallel*.py"
```

Windows 安装 OCR、FFmpeg 和 ffprobe 后可设置 PEACH_TEST_PIPELINE=1 重跑上面的 Python 测试，验证合成视频全量、增量和缓存，外采使用模拟响应。需要降载时先保存进度，停止服务，再设置 PEACH_PREFETCH=1 并重启。回退代码前备份完整数据及断点，停服后使用原分支和相应前端构建，保留新写入，避免将不同时间点的 SQLite 主文件与 WAL 混用。
