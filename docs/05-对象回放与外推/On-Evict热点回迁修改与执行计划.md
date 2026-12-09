# On-Evict 热点回迁修改与执行计划

研究问题是同一八卡服务开启 Mooncake 热点回迁后，单逻辑 SSD 在测量窗口实际少读或多读多少字节，以及写入量如何变化。2026-12-08 登记。关闭组取已封存的 [On-Evict 整日实验](../../evidence/kvlab-day-on-evict-20261207/report.md)。

2026-12-09 已完成小窗、整日和独立成对核查。可从逐字节对照表查看结果，也可按下文步骤复跑。[整日中文报告](../../evidence/kvlab-day-promotion-20261208/report.md)

## 运行条件

沿用固定 Mooncake 0.3.14、TP8、Decode 保存、每客户端 128 GB 主存与 3 TB 盘配额、每客户端 4 GiB 暂存、4× 单 FIFO 逻辑盘、10 秒心跳及第一个心跳相位 0。从冷启动启用回迁。输入为原 6,285 条预热与 7,931 条测量请求，沿用编译后的 input.json、window.json 和各自 SHA-256。两组均开启 On-Evict。处理变量为 promotion_on_hit，开启组准入阈值取原生默认 2。吞吐和流量为对象层模型结果。

在 `kv-ssd-sim simulate` 上用 `--offload-on-evict --promotion-on-hit --promotion-admission-threshold 2` 选择本次存储策略。持盘客户端管理对象所在的 bucket，八个客户端的读写共用一个逻辑盘队列。Master 可以把同一个对象的 DRAM 副本放到另一个客户端。下文的整日启动器还会核对输入、容量、盘速和 Decode 保存参数。[完整启动参数](../../evidence/kvlab-day-promotion-20261208/launch-checked.json)

## 修改和执行顺序

| 顺序 | 修改 | 可检查的完成条件 | 代码入口 |
|---|---|---|---|
| 1 | CLI、Store、原生适配器和启动清单传递开关及阈值。沿用现有共享库，在新目录构建驱动。 | 回读原生生效开关、阈值、队列容量、每次心跳任务上限，记录源码和二进制摘要。 | [启动参数](../../src/kv_ssd_sim/experiments/runner.py) · [原生适配器](../../src/kv_ssd_sim/adapters/mooncake.py) |
| 2 | 保留 Master 原生频次估计、水位、去重、选键和分配。磁盘持有者通过心跳执行落盘、回迁、磁盘水位检查。将候选重试与过期清理接入虚拟时钟。 | GET 在无新 PUT 时也能启动回迁。默认每客户端每次心跳最多领一个任务。等待时间和截止状态可复核。 | [Master 驱动](../../native/object_replay_master.cpp) · [客户端心跳](../../src/kv_ssd_sim/simulation/storage/offload.py) |
| 3 | 区分磁盘持有者和目标 DRAM 段。申请内存后，使用持盘客户端的暂存和共享盘读，再传输到目标段，完成时发布。处理失败、超时与源保护。 | 发布前只剩盘副本的对象仍从盘恢复。发布后命中主存，旧盘副本可查，已发生的读字节在失败时也入账。 | [回迁执行器](../../src/kv_ssd_sim/simulation/storage/promotion.py) · [共享暂存](../../src/kv_ssd_sim/simulation/storage/staging.py) |
| 4 | 分开记录请求恢复和后台回迁，按盘提交时间统计两者。后台传输到 Store DRAM 单列。 | 前台磁盘 GET 对齐前台读，所有读提交对齐盘账本。对账任务交付、发布、失败、排空时待办，并分别检查预热、锚点后与尾部。 | [传输核查](../../src/kv_ssd_sim/analysis/promotion.py) · [成对流量核查](../../scripts/compare_promotion.py) |
| 5 | 先跑确定性原生小例，覆盖阈值、同键在途、两个位置、空闲心跳、水位重试及关闭组回归，再启动一次开启组整日。 | 用同一冻结输入核对请求身份、测量锚点及有效参数。关闭组短窗通过后复用封存整日。日志从启动时落在数据卷独立目录。 | [回迁测试](../../tests/test_promotion.py) · [整日启动器](../../scripts/run_promotion_day.py) |

## 统计口径

设备主表以各组首个测量请求的目标接纳时刻至排空结束为窗口。关闭组读 53,545,936,859,136 B。净减少量等于关闭组总读减去开启组的前台恢复读和后台回迁读。另列 SSD 写、预热、全程、最后响应后的尾部、MLA/KDA 各自的贡献和 DRAM GET。按请求来源统计前台流量，后台工作单列，可能跨越测量边界。所有比较使用十进制 TB。主存目标传输带宽的取值与依据随启动清单记录。

## 实现记录与小例验收

原生驱动接入 PromotionObjectHeartbeat、PromotionAllocStart 和成功或失败回报。GET 继续按原来的 rank 顺序进入固定版本 Master。驱动在虚拟维护线程时刻调用原生候选重试和过期清理，领取任务时仍由 Master 决定最近触及的键。原生无偏好的回迁分配使用种子 0 的独立随机序列。客户端按实际分配端点记账，复制成功后原盘文件仍然可读。[原生驱动](../../native/object_replay_master.cpp) · [回迁执行器](../../src/kv_ssd_sim/simulation/storage/promotion.py)

前台恢复与回迁都使用持盘客户端的暂存区和同一逻辑盘。回迁申请暂存失败时向 Master 回报，再由原生策略决定是否重试。主存复制与来自同一目标内存段的前台读共享该内存端口。正式组以已有 `memory_mib_s` 的 53,119.659423828125 MiB/s（55.7 GB/s）近似同一台服务器上从持盘客户端的暂存区复制到目标 DRAM 段的带宽。这个每目标段的取值尚待 B300 同机校准。命令行 `--promotion-copy-mib-s` 支持单独改变它做敏感性对照。[启动清单](../../evidence/kvlab-day-promotion-20261208/launch.json) · [传输端口](../../src/kv_ssd_sim/simulation/storage/transfer.py)

| 验收 | 执行结果 |
|---|---|
| 原生准入、在途去重、跨客户端发布 | 同一请求对只在盘上的 4 MiB 键重复查询，先有一次频次拒绝。持盘客户端 0 领取一项任务，目标段为客户端 1。发布前四次前台读和一次后台读均来自盘，发布后下一次查询命中目标 DRAM。最终只有一次成功回迁。 |
| 暂存压力与空闲重试 | 两次前台读占满 8 MiB 暂存，第一次回迁申请失败。没有新 GET 或 PUT，候选经虚拟时钟重试成功。原生在途、候选、暂存最终归零。 |
| 主存高水位 | 受控用例先产生一次水位拒绝，压力解除后原生重试成功，未再发起热点查询。 |
| 在途过期 | 刻意放慢主存复制，虚拟时刻 600.32 s 回收预留副本，晚到的发布失败。后台已完成的 4 MiB 盘读计入总量，最终主存账面用量等于可读的内存对象总和。 |
| 正常 CLI 读取对账 | 阈值 2、Decode 保存和 On-Evict 开启，一个小窗记录 11 次前台盘读共 70,327,296 B、1 次后台盘读 1,769,472 B。总计 72,096,768 B。该次回迁成功发布。重复运行的事件、对象、请求和盘账本逐项相同。 |
| 关闭组回归与测试 | 无压力和有压力两个旧 On-Evict 窗口逐项通过确定性对账。有压力窗口原始事件 SHA-256 为 131cac0b47dba80ed5a22bb3fa82ff77d549519f821229eb0d95f9248e8cfc6c。非集成测试 137 项通过。包含原生驱动、调度器与回迁小例的三个测试文件 33 项通过，两次统计有重叠。 |

受控小例、原生计数、正常 CLI 的恢复审计，以及两份关闭组逐文件校验均附在[短窗证据目录](../../evidence/kvlab-day-promotion-20261208/gates)。原生共享库与关闭组相同，新适配器二进制 SHA-256 为 49b8f21122975bd16de7be1f5ac8262d6095989100077e663b709e090ae86261。[构建清单](../../evidence/kvlab-day-promotion-20261208/build.json)

补充回归还验证了旧盘文件释放后，下一轮可以从新 DRAM 持有者重新落盘，并把写入归给后台驻留。最终整个仓库 140 项非集成测试和 11 项原生集成测试全部通过。本机 socket 用例在允许本地连接的 n15 宿主执行。[非集成测试](../../evidence/kvlab-day-promotion-20261208/gates/nonintegration-final.log) · [原生集成测试](../../evidence/kvlab-day-promotion-20261208/gates/integration-final.log)

## 整日执行与复现

正式组在北京时间 2026-12-08 12:15 启动。启动时数据卷可用 769,399,799,808 B。已核对两组全部生效配置、输入哈希、原生库、采样边界和数据卷位置。日志直接写入数据卷的独立目录。正式回放及内置导出校验用时 38,744.56 秒，峰值 RSS 为 40,017,576 KiB，退出码为 0。独立成对核查在次日 03:01 完成。[启动核对回执](../../evidence/kvlab-day-promotion-20261208/launch-checked.json) · [运行计时](../../evidence/kvlab-day-promotion-20261208/run.time) · [完成回执](../../evidence/kvlab-day-promotion-20261208/progress.json) · [启动源码快照](../../evidence/kvlab-day-promotion-20261208/sources.tar.xz)

以下命令在 n15 项目根目录以 Bash 执行。通过已封存的小窗后，可把 new_case 设为新的空数据卷目录复跑相同输入。启动器逐项验证驱动身份。正式回放结束后自动按原始事件和设备账本独立对账。

```bash
source .object-replay-build/trials/kvlab-20261124/env.sh
export PYTHONHASHSEED=0 PYTHONTZPATH=/usr/share/zoneinfo KV_SSD_RUN_NATIVE_TESTS=1
export KV_SSD_OBJECT_MASTER_DIR="$PWD/.object-replay-build/trials/promotion-20261208/build"
"$py" scripts/build_object_master.py \
  --archive .object-replay-build/sources/Mooncake-e1ea5d31bb5e46ff2df9f90e7c2fbaf52fcdee8c.tar.gz \
  --wheel-dir "$pkg/mooncake" --libpython /home/yzh/miniconda3/lib/libpython3.13.so \
  --out "$KV_SSD_OBJECT_MASTER_DIR"
"$py" -m pytest -q tests/test_promotion.py tests/test_object_replay.py tests/test_context_replay.py
new_case=$(mktemp -d /data/yzh/kv-ssd-sim-promotion-repeat.XXXXXXXX)
"$py" scripts/run_promotion_day.py "$new_case" evidence/kvlab-day-promotion-20261208/gates
```

单独复算已关闭的实验时，将下列 case_dir 设为原始数据卷目录、audit_dir 设为尚未使用的输出路径。

```bash
case_dir=/data/yzh/kv-ssd-sim-day4x-promotion-20261208
audit_dir="$case_dir/independent-repeat"
"$py" scripts/compare_promotion.py evidence/kvlab-day-on-evict-20261207 \
  "$case_dir/run" .object-replay-build/trials/kvlab-pilot-4x-tjA19Nlo/input-day/window.json "$audit_dir"
```

短窗后额外用两个同客户端的热点键核对了邮箱节流。100 ms 心跳下，每轮交付一个键，最近触及的 A 先于 B。把心跳拉长到 700 秒后，两项原生任务都在领取前过期，客户端收到旧邮箱项时均未产生后台 SSD 读。另一次独立目录构建产生了相同的驱动二进制。[心跳用例](../../tests/test_promotion.py) · [补充测试](../../evidence/kvlab-day-promotion-20261208/gates/heartbeat-tests.log) · [两次构建哈希](../../evidence/kvlab-day-promotion-20261208/gates/repeat-build.json)

正式样本另按每次成功回迁跟踪后续 GET，直到该内存副本释放或窗口结束。一个键的下一次回迁单独算一次驻留。复算已结束的运行时，可执行以下命令；第二条同时归档汇总、报告与原件校验清单。后台回迁保持独立来源，按目标时钟计入流量。来源账本可以识别跨界的前台请求，无法单凭后台读的提交时刻确定是哪条请求触发了回迁。

```bash
ev=evidence/kvlab-day-promotion-20261208
win=.object-replay-build/trials/kvlab-pilot-4x-tjA19Nlo/input-day/window.json
"$py" scripts/audit_promotion_reuse.py "$case_dir/run" "$win" "$ev/promotion-reuse.json"
"$py" scripts/report_promotion.py "$case_dir" "$ev"
```

正式流的首次回迁发生在预热。两组日志逐字节共有 1,066,769,420 B 的相同前缀，第一条不同的完整记录在开启组为回迁任务交付。该 MLA 对象大小 1,769,472 B，持盘客户端 4 读取原先已发布的 bucket 11，SSD 服务 65,055 ns，随后用 31,768 ns 传到客户端 1 的 DRAM。第一条不同记录的偏移和两组原文摘要均已保留。[公共日志前缀](../../evidence/kvlab-day-promotion-20261208/common-journal-prefix.json) · [首次回迁时序](../../evidence/kvlab-day-promotion-20261208/first-formal-promotion.json)

实时显示复用次数的辅助进程最后一次更新在 16:45，随后以状态 143 退出。主回放继续向同一原始日志写入。23:23 已用上述离线命令从已关闭日志的第一个事件重算。38,003 次发布、72,840,185,856 B 与原生 Master 完全一致。21,035 次驻留后来服务过前台 GET，36,442 次驻留最终被释放，1,561 次保留到结束。前台命中是开启组内的观测，SSD 净少读的字节数另从两组设备账本计算。[逐次驻留复用](../../evidence/kvlab-day-promotion-20261208/promotion-reuse.json) · [离线复核回执](../../evidence/kvlab-day-promotion-20261208/reuse-audit-execution.json)

20:43 的进度回执确认全部 14,216 条请求完成。最后一次响应到最后一条后台事件相隔 150,561.695 个仿真秒（41.82 小时）。这段时间里客户端按心跳领取了 118,772 条回迁任务，申请目标内存时 77,169 次返回对象不存在、41,603 次返回副本未就绪。记录中 SSD 读写提交和完成均为零。统计盘忙碌时间时应从设备提交、开始和完成时刻取数。复核这段原始日志可从字节偏移 271,333,526,273 一直读到 EOF，其 SHA-256 已随回执保存。[前台完成回执](../../evidence/kvlab-day-promotion-20261208/foreground-complete.json) · [最后响应后的逐事件统计](../../evidence/kvlab-day-promotion-20261208/foreground-tail.json)

## 整日实测结论

两组都完整回放了 6,285 条前史和 2026-09-07 的 7,931 条合格测量请求，后者覆盖源日请求的 62.19%。逐条核对请求身份、token 数、提示词摘要和依赖到达时刻后，两组的测量锚点均为目标时钟 87,971,195,484,902 ns。下表覆盖该锚点至各自排空结束的对象载荷。[成对账本](../../evidence/kvlab-day-promotion-20261208/comparison.json)

| `promotion_on_hit` | 前台恢复读 B | 后台回迁读 B | SSD 总读 B | SSD 总写 B |
|---|---:|---:|---:|---:|
| 关闭 | 53,545,936,859,136 | 0 | 53,545,936,859,136 | 37,259,601,386,496 |
| 开启，阈值 2 | 50,998,705,072,128 | 54,080,176,128 | 51,052,785,248,256 | 37,302,864,006,144 |

开启回迁使前台少读 2.547 TB。扣除后台新增读后，SSD **净少读 2.493 TB（4.66%）**。其中 MLA 少读 2.486 TB，KDA 少读 6.778 GB。按读写字节合计，读占比从 58.97% 降至 57.78%。SSD 写入增加 43.263 GB（0.12%）。按写入来源分解，其中 0.909 GB 是已回迁驻留再次落盘的 504 个对象写提交，其余 42.354 GB 是普通来源落盘量的增量。[按窗口、对象类型及来源的原始事件核查](../../evidence/kvlab-day-promotion-20261208/metrics-on.json)

原生 Master 全程准入 226,492 次，成功 38,003 次，过期 188,423 次，取消 66 次。结束时在途和候选均为零。恢复审计、已发布副本、逐请求前台读、单 FIFO 服务时间、按客户端和类型合计均已对账。结论适用于本次输入、八卡容量与 4× 单逻辑盘工作点。NAND 编程和 GC 属于后续设备层测量的指标。[FIFO 核查](../../evidence/kvlab-day-promotion-20261208/fifo-audit.json) · [恢复传输核查](../../evidence/kvlab-day-promotion-20261208/restore-totals.json) · [原始文件及校验值](../../evidence/kvlab-day-promotion-20261208/raw-files.json)

12 月 9 日 03:26 完成封存。13 个原始文件均有路径、字节数与 SHA-256。271,436,218,795 B 的事件日志在独立审计和归档时得到相同摘要。48 个归档条目、93 份启动源码及其归档副本和关闭组原有的 35 个条目均通过校验。在项目根目录运行以下命令可复核本次归档。[证据校验清单](../../evidence/kvlab-day-promotion-20261208/SHA256SUMS)

```bash
(cd evidence/kvlab-day-promotion-20261208 && sha256sum --check --quiet SHA256SUMS)
```
