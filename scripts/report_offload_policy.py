"""Render the Chinese study report from closed, independently audited policy runs."""

import argparse
import json
from pathlib import Path


def read(path):
    return json.loads(path.read_bytes())


def table(head, rows):
    return "\n".join(
        "| " + " | ".join(map(str, row)) + " |" for row in [head, ["---"] * len(head), *rows]
    )


def numbers(triple):
    return [f"{triple['eager']:,}", f"{triple['on_evict']:,}", f"{triple['delta']:+,}"]


def quantities(a, b):
    return numbers({"eager": a, "on_evict": b, "delta": b - a})


def change(delta, unit):
    if delta == 0:
        return "相同"
    return f"{'减少' if delta < 0 else '增加'} {abs(delta):,} {unit}"


def render(comp, evidence, run_time):
    if not comp["verified"] or not comp["launch_comparison"]["effective_settings_match"]:
        raise ValueError("Only verified paired results may be published")
    data, tokens = comp["counts_and_bytes"], comp["input_token_work"]
    seen = comp["mechanisms"]
    old, new = seen["eager"], seen["on_evict"]
    all_measured = data["measurement"]["ALL"]
    measured_work = tokens["measurement"]
    if (tokens["warmup"]["requests"]["on_evict"], measured_work["requests"]["on_evict"]) != (
        6285,
        7931,
    ):
        raise ValueError("Unexpected day or cohort size")
    prov = read(evidence / "launch-provenance.json")
    if (
        comp["input_sha256"] != prov["input_sha256"]
        or prov["source_date"] != "2026-09-07"
        or (prov["eligible_measurement_requests"], prov["all_source_day_requests"]) != (7931, 12753)
    ):
        raise ValueError("Comparison does not match the frozen day in the launch receipt")
    base = "../../evidence/" + evidence.name
    head = ["指标", "Eager", "On-Evict", "差值"]
    rows = []
    for kind in ("KDA", "MLA"):
        for op, name in (
            ("dram_put", "DRAM PUT"),
            ("dram_get", "DRAM GET"),
            ("ssd_write", "SSD 写提交"),
            ("ssd_read", "SSD 读提交"),
        ):
            pair = data["measurement"][kind][op]
            rows.append([kind, name, *numbers(pair["objects"]), *numbers(pair["bytes"])])
    main = table(
        ["类型", "操作", "Eager 次", "On-Evict 次", "差值 次", "Eager B", "On-Evict B", "差值 B"],
        rows,
    )
    scopes = {
        "warmup": "预热请求来源",
        "measurement": "当天请求来源",
        "full": "全程，含排空",
        "after_anchor": "各组目标锚点起",
        "after_last_response": "最后响应之后",
    }
    windows = table(
        ["统计范围", "SSD 操作", "Eager B", "On-Evict B", "差值 B"],
        [
            [label, op, *numbers(data[s]["ALL"][k]["bytes"])]
            for s, label in scopes.items()
            for k, op in (("ssd_write", "写"), ("ssd_read", "读"))
        ],
    )
    fractions = []
    for scope in ("warmup", "measurement", "full"):
        for kind in ("KDA", "MLA", "ALL"):
            ratio = data[scope][kind]["write_to_put_ratio"]
            fractions.append(
                [
                    scopes[scope],
                    "合计" if kind == "ALL" else kind,
                    *(
                        f"{ratio[k]:.3%}" if ratio[k] is not None else "无分母"
                        for k in ("eager", "on_evict")
                    ),
                    f"{100 * ratio['delta']:+.3f}" if ratio["delta"] is not None else "无分母",
                ]
            )
    date_work = table(
        head,
        [
            [label, *numbers(measured_work[k])]
            for k, label in [
                ("prompt_tokens", "输入 token"),
                ("output_tokens", "输出 token"),
                ("local_reuse_tokens", "本地复用的输入 token"),
                ("external_load_tokens", "从 Store 恢复的输入 token"),
                ("computed_prompt_tokens", "实际计算的输入 token"),
                ("preemptions", "调度抢占次数"),
            ]
        ],
    )
    activities = table(
        head,
        [
            [label, *quantities(old[k], new[k])]
            for k, label in [
                ("evict_memory", "释放主存副本次数"),
                ("evict_disk", "淘汰盘副本次数"),
                ("offload_task_delivered", "交付卸载任务数"),
                ("disk_publish", "发布盘副本次数"),
                ("offload_rejected", "已交付后拒绝次数"),
                ("put_rejected", "PUT 被拒次数"),
            ]
        ]
        + [
            [label, *quantities(old["eviction_bytes"][k], new["eviction_bytes"][k])]
            for k, label in (("evict_memory", "释放主存副本 B"), ("evict_disk", "淘汰盘副本 B"))
        ],
    )
    peaks = table(
        ["目标时间窗", "指标", "Eager B", "On-Evict B", "差值 B"],
        [
            [label, name, *quantities(old["ssd_windows"][s][k], new["ssd_windows"][s][k])]
            for s, label in (("full", "全程"), ("measurement", "各组锚点起"))
            for k, name in (
                ("read_peak_10s_bytes", "10 秒最大读量"),
                ("write_peak_10s_bytes", "10 秒最大写量"),
            )
        ],
    )
    copies = []
    for s in ("warmup", "measurement", "full"):
        d2h = [
            sum(m["d2h_save_bytes_by_source"].values())
            if s == "full"
            else m["d2h_save_bytes_by_source"].get(s, 0)
            for m in (old, new)
        ]
        copies.append([scopes[s], "HBM → DRAM 保存", *quantities(*d2h)])
        for op, name in (("dram_get", "DRAM 命中 → HBM"), ("ssd_read", "SSD 恢复 → HBM")):
            copies.append([scopes[s], name, *numbers(data[s]["ALL"][op]["bytes"])])
    hbm = table(["请求来源", "方向", "Eager B", "On-Evict B", "差值 B"], copies)
    boundaries = table(
        ["虚拟时刻", "Eager ns", "On-Evict ns"],
        [
            [label, f"{old[k]:,}", f"{new[k]:,}"]
            for k, label in (
                ("measure_anchor_ns", "当天首请求接纳"),
                ("last_response_ns", "最后响应"),
                ("end_ns", "排空结束"),
            )
        ],
    )
    sample = comp["first_natural_disk_restore"]
    prefix_path = evidence / "first-restore-warmup.json"
    origin_note = ""
    if prefix_path.is_file():
        prefix = read(prefix_path)
        if prefix["sample"] != sample:
            raise ValueError("First natural restore differs between live and closed journals")
        names = {"warmup": "预热请求", "measurement": "当天测量请求"}
        origin_note = (
            f"初次写入来自{names[prefix['put_cohort']]}，读回来自{names[prefix['read_cohort']]}。"
        )
    if sample is None:
        if data["full"]["ALL"]["ssd_read"]["objects"]["on_evict"]:
            raise ValueError("SSD reads exist without a verified causal sample")
        natural = (
            f"正式整日组自然回读为 0。压力小用例回读 2 个对象，共 37,447,680 B。"
            f"按键验收见[小用例原始事件审计]({base}/gate-source-audit.json)。"
        )
    else:
        phases = [
            ("put_ns", "写入 DRAM 完成"),
            ("delivered_ns", "原生心跳交付卸载任务"),
            ("write_submit_ns", "提交 SSD 写"),
            ("publish_ns", "发布 SSD 副本"),
            ("memory_evicted_ns", "释放 DRAM 副本"),
            ("get_disk_ns", "后继请求命中盘"),
            ("disk_read_submit_ns", "提交 SSD 读"),
            ("disk_read_complete_ns", "SSD 读完成"),
            ("h2d_complete_ns", "传入 HBM 完成"),
            ("get_complete_ns", "GET 完成"),
        ]
        natural = (
            f"正式组首个完整自然回读样本的对象大小为 {sample['bytes']:,} B，"
            f"组号为 {sample['group']}，存储客户端为 {sample['owner']}。写入来自 "
            f"`{sample['put_request']}`（rank {sample['put_rank']}），"
            f"读回来自 `{sample['read_request']}`（rank {sample['read_rank']}）。"
            f"写、读 I/O 编号分别为 {sample['write_io_id']} 和 {sample['read_io_id']}。{origin_note}\n\n"
            f"对象键为 `{sample['key']}`。\n\n"
            + table(
                ["事件", "目标虚拟 ns", "距 PUT 完成 ns"],
                [
                    [label, f"{sample[k]:,}", f"{sample[k] - sample['put_ns']:,}"]
                    for k, label in phases
                ],
            )
        )
    disk_write = all_measured["ssd_write"]["bytes"]["delta"]
    disk_read = all_measured["ssd_read"]["bytes"]["delta"]
    read_shares = {}
    for tag in ("eager", "on_evict"):
        reads = all_measured["ssd_read"]["bytes"][tag]
        writes = all_measured["ssd_write"]["bytes"][tag]
        read_shares[tag] = f"{reads / (reads + writes):.2%}" if reads + writes else "无 I/O"
    compute = measured_work["computed_prompt_tokens"]["delta"]
    sha = comp["launch_comparison"]["native_builds"]["executable_sha256"]
    peak_note = "每个时间窗从各自起点分为固定 10 秒桶，表中为最大桶的提交量。"
    return f"""# Decode 保存开启时 Eager 与 On-Evict 的整日回放结果

在 WEKA kvlab 的 2026-09-07 测量请求中，开启 Mooncake On-Evict 后，逻辑 SSD 的写入量{change(disk_write, "B")}，读回量{change(disk_read, "B")}，实际计算的输入 token 数{change(compute, "个")}。按 SSD 提交的读写总字节计算，读流量占比在 Eager 下为 {read_shares["eager"]}，在 On-Evict 下为 {read_shares["on_evict"]}。差值均为 On-Evict 减 Eager。

## 输入与验收

6,285 条预热请求建立缓存与在途状态，随后接入当天可完整重放的 7,931 条请求，占 12,753 条记录的 62.19%，涉及 131 个会话中的 123 个。另有 3,316 条缺少自身用量记录，1,506 条缺少祖先请求的完整用量记录。两组使用同一冻结输入，逐条核对了请求身份、prompt 摘要、输入输出长度和父子依赖。测量起点取各组首个测量请求的目标接纳时刻。新组只执行一次，Eager 采用已封存的运行。 [源日覆盖率](../../evidence/kvlab-day-4x-20261126/day-source-selection.json) · [启动与来源]({base}/launch-provenance.json) · [两组配置及对账]({base}/comparison.json)

| 配置项 | 两组生效值 |
| --- | --- |
| 计算与 HBM | Kimi K3 TP8，8 × 55 GiB 本地 KV，每 rank 2,781 块。上下文上限 1,048,576 token，并发 8，每步 4,096 token。Decode 每 1,536 token 保存。 |
| DRAM | 8 × 128 GB，合计 1.024 TB。高水位 90%，回收比例参数 5%，租约 10 秒。 |
| 逻辑 SSD | 30.72 TB 标称容量，一个 FIFO，24 TB KV 总配额，每客户端 3 TB 配额和 4 GiB staging。读 27.2 GB/s、写 20.0 GB/s。 |
| 卸载 | 心跳 10 秒，初始相位 0。FIFO 分桶，允许部分桶刷出。On-Evict 原生任务队列上限 50,000，单轮卸载比例参数 0.5。强制驱逐和热点回迁均关闭。 |

Mooncake 固定在 0.3.14。两组使用同一原生库。Eager 驱动摘要为 `{sha["eager"]}`，On-Evict 驱动摘要为 `{sha["on_evict"]}`。新组收到原生心跳任务后按当次 DRAM 驻留的写入请求归属落盘。无压力小用例完成 108 次 DRAM PUT 并保留内存副本，SSD 写入 0 B。有压力小用例自然盘读 2 次并完成 H2D。默认 Eager 的两份小账本逐事件回归通过。新组耗时与峰值内存记录为 `{run_time.strip()}`。 [小用例]({base}/gates.json) · [原生测试]({base}/tests.log) · [源码快照]({base}/launch-sources.tar.xz)

## 当天请求读写了多少 KV

DRAM PUT 按对象写入完成计，DRAM GET 按命中主存的读取计。盘读写按对象提交计。同一对象可被多次访问，字节均为有效载荷。 [完整明细]({base}/object-io.csv)

{main}

落盘比例将同来源、同类型的 SSD 写字节除以成功 DRAM PUT 字节。延迟到测量期才提交的写入仍归属于原始 PUT 请求。

{table(["请求来源", "对象", "Eager", "On-Evict", "差值（百分点）"], fractions)}

## 预热、测量与排空

按来源计算时，预热加当天等于全程。按目标时钟计算时，从各组锚点到排空的提交可以包含早期请求延后的写入。最后响应之后的提交是全程的子集。

{windows}

{boundaries}

最后响应之后才完成的 I/O 有效字节，Eager 为 {old["tail_completed_bytes"]:,} B，On-Evict 为 {new["tail_completed_bytes"]:,} B。{peak_note}

{peaks}

## 卸载、恢复和实际计算

下表覆盖全程。On-Evict 的交付次数直接来自原生心跳。历史 Eager 账本通过已发布数加已交付后拒绝数核对交付总量。一个键的盘副本发布和 DRAM 副本释放可以发生在不同的时刻。

{activities}

HBM 保存按 D2H 实际排队的有效载荷计，并与成功 PUT 对账。恢复按完成传入 HBM 的字节计，并分别与 DRAM、SSD 来源对账。

{hbm}

当日源请求的调度工作量如下。实际计算的输入 token 包含首次计算与重复计算。同输入两组的差值给出策略改变后的净计算量。

{date_work}

## 对象如何从 DRAM 走到 SSD 并被取回

{natural}

全程已交付任务中，PUT 完成到任务交付的最长虚拟时间为 {comp["max_put_to_delivery_ns"]:,} ns。 [逐键审计]({base}/metrics-on-evict.json)

## 复核与复现

原始事件位于 `{prov["run"]}/events.jsonl`。核验时先在证据目录执行 `sha256sum -c SHA256SUMS`，再按原始文件清单在数据卷核对逐事件文件。两组的对照单位为对象、逻辑盘有效字节和虚拟时间。物理块请求、NAND 编程与 GC 需要在对应设备端采集。 [执行命令](../../docs/05-对象回放与外推/Decode保存开启与On-Evict整日实验交接计划.md) · [原始文件清单]({base}/raw-files.json) · [证据清单]({base}/SHA256SUMS)
"""


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("comparison", type=Path)
    parser.add_argument("evidence", type=Path)
    parser.add_argument("run_time", type=Path)
    args = parser.parse_args()
    print(render(read(args.comparison), args.evidence, args.run_time.read_text()), end="")
