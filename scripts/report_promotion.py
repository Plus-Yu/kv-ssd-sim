"""Archive the verified promotion comparison and render its device-window results in Chinese."""

import argparse
import hashlib
import json
import shutil
from pathlib import Path


def read(path):
    return json.loads(path.read_bytes())


def sha(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def save(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")


def render(comparison, summary, timing, usage=None):
    windows = comparison["windows_bytes"]
    main = windows["after_anchor"]["ALL"]
    off, on = main["off"], main["on"]
    net = main["net_read_saved"]
    fraction = abs(net) / off["total_read"] * 100
    result = "减少" if net >= 0 else "增加"
    p = comparison["native_promotion"]
    text = [
        "# On-Evict 开启热点回迁的整日结果",
        "",
        (f"在各组首个测量请求接纳至排空结束的设备窗口，开启热点回迁后，单逻辑 SSD 总读从 "
        f"{off['total_read'] / 1e12:.3f} TB 变为 {on['total_read'] / 1e12:.3f} TB，"
        f"净{result} {abs(net) / 1e12:.3f} TB（{fraction:.2f}%）。开启组的前台恢复读为 "
        f"{on['demand_read'] / 1e12:.3f} TB，后台回迁读为 {on['promotion_read'] / 1e9:.3f} GB。"
        "下表给出未舍入的对象有效载荷字节。[成对账本](comparison.json)"),
        "",
        "| 设备窗口与类型 | 关闭组总读 B | 开启组前台读 B | 开启组回迁读 B | 开启组总读 B | 净少读 B | 关闭组写 B | 开启组写 B |",
        "|---|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for label, scope, kind in (
        ("测量锚点起合计", "after_anchor", "ALL"),
        ("测量锚点起 MLA", "after_anchor", "MLA"),
        ("测量锚点起 KDA", "after_anchor", "KDA"),
        ("全程含预热与排空", "full", "ALL"),
        ("最后响应后的提交", "after_last_response", "ALL"),
    ):
        row = windows[scope][kind]
        a, b = row["off"], row["on"]
        values = (
            a["total_read"],
            b["demand_read"],
            b["promotion_read"],
            b["total_read"],
            row["net_read_saved"],
            a["write"],
            b["write"],
        )
        text.append(f"| {label} | " + " | ".join(f"{n:,}" for n in values) + " |")
    text.extend(
        [
            "",
            "## 来源、缓存命中和任务去向",
            "",
            (f"两组使用相同的 {comparison['warmup_source_requests']:,} 条预热请求和 "
            f"{comparison['measurement_source_requests']:,} 条可完整回放的测量请求。"
            "两组均开启 Decode 保存与 On-Evict，阈值为 2 的热点回迁从预热第一条请求起生效。"
            "下表按发起请求的来源分组，后台读取单独记账。[两组配置核对](launch-checked.json) · [请求及 FIFO 复核](fifo-audit.json)"),
            "",
            "| 请求来源 | 关闭组前台 SSD 读 B | 开启组前台 SSD 读 B | 关闭组 DRAM GET B | 开启组 DRAM GET B |",
            "|---|---:|---:|---:|---:|",
        ]
    )
    for scope, label in (("warmup", "预热"), ("measurement", "测量")):
        a, b = windows[scope]["ALL"]["off"], windows[scope]["ALL"]["on"]
        text.append(
            f"| {label} | {a['demand_read']:,} | {b['demand_read']:,} | {a['dram_get']:,} | {b['dram_get']:,} |"
        )
    text.extend(
        [
            "",
            (f"原生 Master 全程准入 {p['admitted']:,} 次，成功 {p['completed']:,} 次，失败 "
            f"{p['failed']:,} 次，过期 {p['expired']:,} 次，取消 {p['cancelled']:,} 次。"
            f"其中 {p['retry_admitted']:,} 次准入来自重试。发布到 Store 的主存载荷为 "
            f"{p['completed_bytes']:,} B。结束时在途 {p['in_flight']:,}，候选 {p['candidates']:,}。"
            "原生任务与客户端领取是两套计数，已过期的邮箱项仍可能被交给客户端。"
            "[原生与客户端计数](summary.json) · [恢复和回迁传输对账](restore-totals.json)"),
            "",
            (f"按访问频次、水位、队列上限拒绝的尝试分别为 {p['frequency_rejections']:,}、"
            f"{p['watermark_rejections']:,}、{p['cap_rejections']:,} 次，同一个键可以多次触发尝试。"
            f"原生目录逐键核对了 {summary['native_master']['admin_verified_keys']:,} 个对象。"),
        ]
    )
    if usage:
        text.extend(
            [
                "",
                (f"已发布的主存驻留中，{usage['lifetimes_with_a_later_get']:,} 次在同次驻留内又服务过前台 GET，"
                f"{usage['published'] - usage['lifetimes_with_a_later_get']:,} 次在释放或观测结束前没有再次服务 GET。"
                "一个共享 MLA 对象可以服务多个 TP rank。这里的命中量描述开启组的访问，净节省量由上表的两次实际回放给出。"
                "[逐次回迁后的实际复用](promotion-reuse.json)"),
            ]
        )
    text.extend(
        [
            "",
            "## 适用范围与复现",
            "",
            ("本次使用八卡容量、1.024 TB Store DRAM、总计 24 TB KV 配额和一个 4× 逻辑 SSD FIFO。"
            "主存复制采用每目标段 55.7 GB/s 的有效带宽工作点，与该段上的前台读共享端口。"
            "后续可用 B300 主机间或节点内对应路径的实测带宽校准。实验覆盖源日记录的 62.19%，"
            "设备量是该工作负载的对象级读写。物理地址、NAND 编程与 GC 需要设备层实验。"),
            "",
            (f"本次回放的计时记录为 `{timing.strip()}`。"
            "[原始文件位置与 SHA-256](raw-files.json) · [修改、验收及复现命令](../../docs/05-对象回放与外推/On-Evict热点回迁修改与执行计划.md)"),
        ]
    )
    return "\n".join(text) + "\n"


def archive(case, out):
    audit, run = case / "audit", case / "run"
    comp = read(audit / "comparison.json")
    if comp["status"] != "verified" or read(case / "progress.json")["phase"] != "verified":
        raise ValueError("Both the formal run and the paired comparison must be complete")
    for name in ("comparison.json", "metrics-on.json", "fifo-audit.json"):
        shutil.copyfile(audit / name, out / name)
    for name in ("summary.json", "ssd-summary.json"):
        shutil.copyfile(run / name, out / name)
    for name in ("run.time", "progress.json"):
        shutil.copyfile(case / name, out / name)
    restore = read(run / "restore-summary.json")
    restore["load_count"] = len(restore.pop("loads"))
    save(out / "restore-totals.json", restore)
    files = {}
    for p in sorted(run.iterdir()):
        if p.is_file():
            stat = p.stat()
            files[p.name] = {"path": str(p.resolve()), "bytes": stat.st_size, "sha256": sha(p)}
            if stat.st_mtime_ns != p.stat().st_mtime_ns:
                raise ValueError(f"Raw artifact changed during verification: {p}")
    if files["events.jsonl"]["sha256"] != comp["events_sha256"]:
        raise ValueError("Raw journal digest differs from the completed independent audit")
    save(out / "raw-files.json", files)
    reuse = out / "promotion-reuse.json"
    (out / "report.md").write_text(
        render(
            comp,
            read(run / "summary.json"),
            (case / "run.time").read_text(),
            read(reuse) if reuse.exists() else None,
        )
    )
    checks = {
        p.relative_to(out).as_posix(): sha(p)
        for p in sorted(out.rglob("*"))
        if p.is_file() and p != out / "SHA256SUMS"
    }
    (out / "SHA256SUMS").write_text("".join(f"{h}  {name}\n" for name, h in checks.items()))
    if any(sha(out / name) != h for name, h in checks.items()):
        raise ValueError("Evidence digest changed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("case", type=Path)
    parser.add_argument("evidence", type=Path)
    args = parser.parse_args()
    archive(args.case, args.evidence)
