# Decode 保存开启与 On-Evict 开启的整日实验交接计划

在 n15 的 `/home/yzh/projects/kv-ssd-sim` 接通 Mooncake 原生 On-Evict，用两个小用例验收，然后只跑 **一次正式整日回放**，参数为 `save_decode_cache=true`、`offload_on_evict=true`。以已封存的同输入 **Decode 开启、Eager** 组作对照，回答 KDA 和 MLA 各有多少数据写入 DRAM、多少因内存压力落到 SSD、多少后来被读回。

**已完成并封存（2026-12-08，北京时间）** 两个原生小用例通过后，n15 于 12 月 7 日 10:35 启动唯一一次正式 On-Evict 回放，18:57 确认 14,216 条请求全部完成，21:07 正常退出。独立审计和原始文件哈希于 12 月 8 日 01:14 完成封存。启动分支为 `refactor/object-replay`，HEAD 为 `3ab0c4f`。实际执行源码含工作树中既有的加速改动，已单独冻结。[中文结果报告](Decode保存开启与On-Evict整日实验结果.md) · [两组对象读写明细](../../evidence/kvlab-day-on-evict-20261207/object-io.csv) · [最终验收回执](/data/yzh/kv-ssd-sim-day4x-decode-on-evict-20261207/final-verification.json) · [启动配置与源码](../../evidence/kvlab-day-on-evict-20261207/launch-provenance.json)

| 正式运行前的检查 | n15 验收结果 |
|---|---|
| 无压力 | 108 次 DRAM PUT，1,411,817,472 B。跨过心跳与最终维护后，SSD 写 0 B，原生目录仍有主存副本。 |
| 有压力 | 108 个卸载任务全部发布，释放 9 个主存副本。后继请求从 SSD 自然取回 2 个对象，共 37,447,680 B，均已完成传入 HBM。 |
| 既有路径与源码 | 两个指定测试文件合计 29 项通过，另有 133 项非集成测试通过。两份 Eager 小回放逐事件对账通过。新原生驱动 SHA-256 为 `048b8bceb93678c9bb439ebf82231f32a5797e5f30bd32aa5b3cca27faa1941c`。 |

正式组在预热中已出现自然回读。首个样本是 1,769,472 B 的 MLA 对象，PUT 到任务交付约隔 4 个虚拟小时。SSD 读提交到盘读完成为 65,055 ns，到 H2D 完成为 2,183,884 ns。写入和回读都来自预热请求，关闭后的完整账本也逐项复现了这条事件链。[预热期间的首个正式样本](../../evidence/kvlab-day-on-evict-20261207/first-restore-warmup.json) · [全程逐键审计](../../evidence/kvlab-day-on-evict-20261207/metrics-on-evict.json)

北京时间 12:02，6,285 条预热请求全部完成，已进入当天测量。当天首请求在两组的目标接纳时刻恰好相同，为 87,971,195,484,902 ns。此时 Eager 盘上已发布 10,774,979,813,376 B，On-Evict 已发布 10,293,301,075,968 B，相差 481,678,737,408 B。这是测量起点的副本存量。[两组测量起点快照](../../evidence/kvlab-day-on-evict-20261207/measurement-anchor-live.json)

正式运行结束后，独立审计先核对请求、虚拟时钟、恢复和对象提交，再生成按请求来源与对象类型的对照表。最终核验状态为 `sealed` 时，数据卷原件与证据目录校验清单均已复验。[审计进度](/data/yzh/kv-ssd-sim-day4x-decode-on-evict-20261207/postprocess.log) · [封存状态](/data/yzh/kv-ssd-sim-day4x-decode-on-evict-20261207/seal-status.json) · [新组实际启动参数](../../evidence/kvlab-day-on-evict-20261207/launch-on-evict.json) · [小用例回读事件链](../../evidence/kvlab-day-on-evict-20261207/gate-source-audit.json)

## 1. 正式输入与对照

| 项目 | 执行时使用的值 |
|---|---|
| 冻结输入 | 仓库下 `.object-replay-build/trials/kvlab-pilot-4x-tjA19Nlo/input-day/` 中的 `input.json` 和 `window.json`。复用已编译的文件。 |
| 源请求范围 | 北京时间 2026-09-07 00:00 至 09-08 00:00，左闭右开。先回放日前 6,285 条预热请求，携带缓存、租约和在途队列进入当天 7,931 条测量请求，共 14,216 条。测量锚点为 `ad41e11b-8bdf-41b4-b3f4-0c7120f97c7b/1973443` 在新组的目标端接纳时刻。 |
| 对照原件 | 同一试验目录下的 `recovery-20261127/day-on/` 已完成并通过审计。IDE 中的 `recovery-20261127/progress.json` 属于这次历史运行。对照数取已封存的 `raw-day-on.json`。 |
| 计算与缓存 | `reference-context`，TP8，每卡 55 GiB 本地 KV、2,781 个管理块，并发 8、每步 4,096 token。开启 Decode 保存，启动清单中的实际 checkpoint 间隔应为 1,536 token。 |
| 主存与逻辑盘 | 8 客户端各 128 GB DRAM，总计 1.024 TB，内存高水位 90%、回收比例参数 5%、普通租约 10 秒。单逻辑 SSD、单 FIFO、4×，读 27.2 GB/s、写 20.0 GB/s。每客户端 3 TB 配额和 4 GiB staging，盘高低水位 90%/80%。 |
| 唯一策略变量 | 基线为 PUT 后主动落盘，新组由原生内存淘汰路径选择落盘对象。两组均启用 SSD offload，使用 FIFO、`flush_partial_buckets=true`、10 秒客户端心跳、首轮相位 0。热点回迁和 `offload_force_evict` 均关闭。 |

核对基线时，按**当天源请求归属**的 SSD 写为 **37,075,369,568,256 B**、读为 **44,307,272,856,576 B**。从预热开始到排空，全程写为 **47,850,349,381,632 B**、读为 **45,442,864,321,536 B**。134/359 短窗的零读结果仅作为历史参考。[输入审计](../../evidence/kvlab-day-4x-20261126/day-input-audit.json) · [Eager 启动清单](../../.object-replay-build/trials/kvlab-pilot-4x-tjA19Nlo/recovery-20261127/day-on/launch.json) · [Eager 字节对账](../../evidence/kvlab-day-4x-20261126/raw-day-on.json) · [封存验收](../../evidence/kvlab-day-4x-20261126/day-on-audited.json)

## 2. 代码修改顺序

1. **贯通开关。** 给 `simulate` 增加 `--offload-on-evict`，默认关闭。经参数解析、`StoreConfig`、Python 适配层传入 C++ 的 `MasterServiceConfig.offload_on_evict`。继续调用固定版本 Mooncake 0.3.14 的原生选择逻辑，包括任务队列上限和单轮配额。把实际模式写入 `launch.json` 的存储配置及 `service_model`，后者当前写死了 eager。[运行入口](../../src/kv_ssd_sim/experiments/runner.py) · [配置解析](../../src/kv_ssd_sim/experiments/settings.py) · [StoreConfig](../../src/kv_ssd_sim/simulation/storage/config.py) · [原生适配层](../../src/kv_ssd_sim/adapters/mooncake.py) · [C++ 驱动](../../native/object_replay_master.cpp)
2. **保留写入来源，按原生任务落盘。** 当前 `finish_put()` 调用 `enqueue()`，而 `_poll()` 会清空本轮未交付任务的 `pending`。On-Evict 需要把仍驻留的对象及其写入请求、rank、group、owner、大小保留到后续心跳。以原生 `OffloadObjectHeartbeat` 实际交付的任务驱动分桶与 SSD 提交，正确处理延后、拒绝及同键重新入存。SSD 写归属该次驻留的 PUT 来源，读归属发起恢复的请求。[主存副本状态](../../src/kv_ssd_sim/simulation/storage/store.py) · [轮询、分桶与发布](../../src/kv_ssd_sim/simulation/storage/offload.py)
3. **接好内存压力、心跳与排空。** 原生淘汰轮次可能先排入卸载任务，主存用量要等后续步骤才下降。即使没有新 PUT、该轮释放字节为零，也要能在正确的虚拟心跳取到任务。按原生副本状态处理发布、源副本保护及释放，覆盖请求空闲期和最后一个请求结束后的维护边界。收尾只排空实际待办和在途 I/O，允许未获选的 KV 驻留 DRAM，并保证空队列时能退出。[虚拟时钟](../../src/kv_ssd_sim/simulation/clock.py) · [前台与后台结束边界](../../src/kv_ssd_sim/experiments/runner.py)
4. **让每笔写都可解释。** 复用现有对象键和 `io_id`，补齐“原生卸载任务交付 → SSD 提交 → 发布”缺失的关联。保留 PUT 来源、任务交付时刻、实际提交时刻与后续淘汰/GET 事件，区分落盘成功、延期和拒绝。整日只记录实际状态变化，避免按空心跳逐键重复打印。[原始 SSD 提交归属脚本](../../scripts/audit_decode_submissions.py)

## 3. 用两个小用例验收，再启动整日

| 用例 | 通过条件 |
|---|---|
| 无压力，Decode 开、On-Evict 开 | 有成功的 DRAM PUT，跨过客户端心跳并排空后，SSD 写为 0 B。原生目录仍能查到相应内存副本。 |
| 有压力，同一策略 | 用小型确定性工作负载触发原生淘汰，让一个对象在写入后跨过空闲期，再安排后继请求访问。逐键核对原生任务、盘写提交与发布、内存副本释放，以及仅余盘副本时的 `get_disk → disk_read_complete → h2d_complete`。同时检查一笔延迟落盘仍归给原始写入请求，发布的对象字节与盘账本相等。 |

将两例放入 `tests/test_object_replay.py`，同时用既有测试检查默认 Eager 行为。小用例可以调整压力和工作集来覆盖两条路径，正式回放使用第 1 节的原容量。[原生存储测试](../../tests/test_object_replay.py) · [Decode 调度测试](../../tests/test_context_replay.py)

## 4. 构建、启动与监控

以下是**实现开关后**在 n15 上使用的 Bash 模板。两段在同一持久 shell 中依次执行。新组的驱动、原始日志及审计放在独立的数据卷目录。若该目录已有内容，先查进程、启动清单和完成状态，接续已在进行的工作。既有 Eager 原始事件约 258 GB，整日入口默认检查 300 GiB 可用空间。[数据卷输出与构建说明](整日回放加速与数据卷验收.md)

```bash
set -euo pipefail
cd /home/yzh/projects/kv-ssd-sim
source .object-replay-build/trials/kvlab-20261124/env.sh
export PYTHONHASHSEED=0 PYTHONTZPATH=/usr/share/zoneinfo
trace_dir="$PWD/.object-replay-build/trials/kvlab-pilot-4x-tjA19Nlo/input-day"
case_root=/data/yzh/kv-ssd-sim-day4x-decode-on-evict-20261207
mountpoint -q /data
df -h /data/yzh
printf '%s  %s\n' \
  c3e6327ebf0eadf8ac50751988945215608de3dc167e55b969553b9a5f740c8e "$trace_dir/input.json" \
  08fd46b6fad80b1b2602e063873de3b9d9c15c6facb29e9c941aaa1e6b13a483 "$trace_dir/window.json" | sha256sum -c -
mkdir -- "$case_root"
export KV_SSD_OBJECT_MASTER_DIR="$case_root/build"
"$py" scripts/build_object_master.py \
  --archive .object-replay-build/sources/Mooncake-e1ea5d31bb5e46ff2df9f90e7c2fbaf52fcdee8c.tar.gz \
  --wheel-dir "$pkg/mooncake" --libpython /home/yzh/miniconda3/lib/libpython3.13.so \
  --out "$KV_SSD_OBJECT_MASTER_DIR" > "$case_root/build.log" 2>&1
KV_SSD_RUN_NATIVE_TESTS=1 "$py" -m pytest -q tests/test_object_replay.py tests/test_context_replay.py \
  > "$case_root/tests.log" 2>&1
```

小用例通过后启动这一次整日回放。启动即核对 `run/launch.json` 的 Decode、On-Evict、1,536-token 间隔、输入摘要及原生驱动身份，并核对 `run/output-storage.json` 的物理位置。进度按已完成的预热/测量请求和日志增量读取。前台完成后继续等待后台与恢复审计结束，以命令成功退出且 `summary.json` 标记 `complete` 为准。

```bash
/usr/bin/time -o "$case_root/run.time" -f '%e s wall, %M KiB peak RSS, %x exit' \
  "$py" -m kv_ssd_sim simulate "$trace_dir/input.json" \
  --profile reference-context --volume-service 4x --save-decode-cache --offload-on-evict \
  --data-root /data/yzh --min-free-gib 300 --output "$case_root/run" \
  > "$case_root/run.log" 2>&1
"$py" scripts/audit_decode_submissions.py "$trace_dir/window.json" "$case_root/run" \
  > "$case_root/ssd-by-source.json"
"$py" - "$trace_dir/window.json" "$case_root/run" > "$case_root/audit.json" <<'PY'
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path.cwd() / "scripts"))
from compare_decode_pair import audit_case, measurement_window

window, cohorts = measurement_window(Path(sys.argv[1]))
report = audit_case(window, cohorts, Path(sys.argv[2]), enabled=True)
if report["settings"]["store"].get("offload_on_evict") is not True:
    raise ValueError("Expected offload_on_evict=true in launch.json")
print(json.dumps(report["metrics"], indent=2))
PY
```

## 5. 交付与完成条件

- **配置与工作负载。** 调用 `audit_case(..., enabled=True)` 做新组单独审计，再对照两组 `launch.json` 的生效参数，单列新适配器、构建与代码摘要。核对 14,216 条请求身份、prompt 摘要、输入输出长度、依赖和测量锚点。策略会改变虚拟时序，两组分别使用自己的接纳时刻。[现有单组审计函数](../../scripts/compare_decode_pair.py)
- **主要结果。** 主表按 7,931 个测量源请求分别列 Eager、On-Evict 和差值（On-Evict 减 Eager）。按 KDA、MLA 给出 DRAM PUT/GET、SSD 写/读的对象次数与字节。落盘比例取同一来源、同一类型的 `disk_write_submit` 累计字节除以 `put_complete` 累计字节。另列预热、全程、锚点后提交、最后响应后的尾写。按对象类型与请求归属分别求和，对账至全程字节。自然盘读须可追溯到当时已发布的盘副本。
- **机制与代价。** 给出主存与盘淘汰、实际卸载和发布数、10 秒读写峰值、本地复用/外部恢复/实际计算的输入 token。HBM 单列 D2H 保存和 H2D 恢复的有效字节。正式组有自然回读时，附一个对象从 PUT、延迟落盘到回读的请求与时间。若自然回读为零，正式结果填 0，链路验证引用有压力的小用例并标明来源。
- **交回执行结果。** 在新的 `evidence/kvlab-day-on-evict-20261207/` 保存测试与审计摘要、两组对比表、启动配置和原始运行目录指针。大型逐事件账本留在数据卷。给用户的结论应同时说明 SSD 少写或多写了多少、读回和重算怎样变化。此处统计的是对象有效载荷与逻辑盘 I/O。

## 6. 从已结束的两份回放复算对照表

第 4 节的 `audit.json` 核对请求、依赖、FIFO 及恢复，`ssd-by-source.json` 独立汇总 SSD 提交。以下命令从两份关闭的原始日志另算 DRAM PUT、主存命中、盘读写、HBM 传输及原生卸载事件，再与前两份账本交叉核对。复算使用新的输出目录，读取历史 Eager 原件即可。

```bash
cd /home/yzh/projects/kv-ssd-sim
source .object-replay-build/trials/kvlab-20261124/env.sh
study="$PWD/.object-replay-build/trials/kvlab-pilot-4x-tjA19Nlo"
case_root=/data/yzh/kv-ssd-sim-day4x-decode-on-evict-20261207
review_dir=$(mktemp -d "$case_root/check-policy.XXXXXXXX")
"$py" scripts/audit_offload_policy.py "$study/input-day/window.json" \
  "$study/recovery-20261127/day-on" > "$review_dir/metrics-eager.json"
"$py" scripts/audit_offload_policy.py "$study/input-day/window.json" \
  "$case_root/run" > "$review_dir/metrics-on-evict.json"
cp -- "$case_root/ssd-by-source.json" "$case_root/audit.json" "$review_dir/"
"$py" scripts/compare_offload_policy.py evidence/kvlab-day-4x-20261126 \
  "$review_dir" --output "$review_dir/paired"
"$py" scripts/report_offload_policy.py "$review_dir/paired/comparison.json" \
  evidence/kvlab-day-on-evict-20261207 "$case_root/run.time" > "$review_dir/report.md"
```

`object-io.csv` 的 `measurement` 按写入或恢复来自哪条源请求归属。时间口径 `after_anchor` 取各组自己的锚点，`after_last_response` 仅计最后响应之后新提交的工作。页数、擦除次数与写放大需在 FEMU 或物理盘上观测。

## 执行结果

14,216 条请求已完成，原生、恢复与两份 SSD 归属账本已对账，校验清单已复验。[整日结果与对象账本](Decode保存开启与On-Evict整日实验结果.md)

按**当天请求来源**，On-Evict 比 Eager 少写 297.45 GB，多读 9.239 TB，新增盘读的 99.84% 来自 MLA。按**目标 SSD 从测量锚点起接收的提交**，On-Evict 反而多收 184.23 GB 写入。两种口径之间的 481.68 GB 来自预热请求，其写入延后到测量期才提交。测量锚点后的最大 10 秒写提交量从 8.22 GB 升至 200.83 GB，约为原来的 24.4 倍。以上采用十进制 GB、TB。[两组完整账本](../../evidence/kvlab-day-on-evict-20261207/comparison.json) · [锚点副本存量](../../evidence/kvlab-day-on-evict-20261207/measurement-anchor-live.json)
