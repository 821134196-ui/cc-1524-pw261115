"""回放执行与文本报告：通知时间线、合并依据、两种策略并排对比。"""

from __future__ import annotations

import unicodedata

from .engine import AlertEngine, STRATEGY_REVISE, STRATEGY_WAIT
from .model import Event, EventState, MergeRecord, Notification, NotifyType
from .scenarios import ALL_SPECS, Fragment

STRATEGY_LABEL = {
    STRATEGY_WAIT: "策略A 等完迟到窗口再关闭",
    STRATEGY_REVISE: "策略B 先暂结再修订",
}


# --------------------------------------------------------------------- #
# 中文等宽对齐
# --------------------------------------------------------------------- #
def _width(text: str) -> int:
    return sum(2 if unicodedata.east_asian_width(ch) in ("F", "W") else 1 for ch in text)


def _pad(text: str, width: int) -> str:
    gap = width - _width(text)
    return text + " " * max(0, gap)


def _table(headers: list[str], rows: list[list[str]]) -> str:
    widths = [_width(h) for h in headers]
    for row in rows:
        for i, cell in enumerate(row):
            widths[i] = max(widths[i], _width(cell))
    lines = ["  ".join(_pad(h, widths[i]) for i, h in enumerate(headers))]
    lines.append("  ".join("-" * w for w in widths))
    for row in rows:
        lines.append("  ".join(_pad(cell, widths[i]) for i, cell in enumerate(row)))
    return "\n".join(lines)


# --------------------------------------------------------------------- #
# 回放
# --------------------------------------------------------------------- #
def run_fragment(fragment: Fragment, strategy: str) -> AlertEngine:
    engine = AlertEngine(ALL_SPECS, strategy)
    engine.ingest_all(fragment.samples)
    engine.drain()  # 片段结束后排空定时器，让所有事件走到终态
    return engine


def run_both(fragment: Fragment) -> tuple[AlertEngine, AlertEngine]:
    return run_fragment(fragment, STRATEGY_WAIT), run_fragment(fragment, STRATEGY_REVISE)


# --------------------------------------------------------------------- #
# 单策略视图
# --------------------------------------------------------------------- #
def _event_lifecycle(event: Event) -> str:
    parts = [
        f"{event.event_id}[{event.state.value}]",
        f"故障采集区间[{event.failure_start},{event.last_violation_at}]",
    ]
    if event.recovered_at is not None:
        parts.append(f"恢复采集点={event.recovered_at}")
    if event.closed_at is not None:
        parts.append(f"关闭处理时间={event.closed_at}")
    if event.revision:
        parts.append(f"修订次数={event.revision}")
    if event.superseded_by:
        parts.append(f"被 {event.superseded_by} 取代")
    return "  ".join(parts)


def _notify_line(note: Notification) -> str:
    tag = "发送" if note.delivered else "抑制"
    interval = f"采集区间[{note.failure_start},{note.failure_end}]"
    return (
        f"t={note.at:>4} {tag} {note.ntype.value:<17} {note.event_id} "
        f"key={note.dedup_key}  {interval}  // {note.reason}"
    )


def render_engine(engine: AlertEngine) -> str:
    lines = [f"## {STRATEGY_LABEL[engine.strategy]}", ""]
    lines.append("事件生命周期：")
    for event in engine.events:
        lines.append("  " + _event_lifecycle(event))
    lines.append("")
    lines.append("通知时间线（含被去重抑制的尝试）：")
    for note in engine.notifications:
        lines.append("  " + _notify_line(note))
    lines.append("")
    lines.append("每条样本的合并依据：")
    rows = []
    for record in engine.merge_log:
        rows.append(
            [
                str(record.sample_received_at),
                str(record.sample_collected_at),
                "故障" if record.violating else "健康",
                record.basis.value,
                record.event_id or "-",
                record.detail,
            ]
        )
    lines.append(
        _table(
            ["到达t", "采集t", "样本", "合并依据", "事件", "说明"],
            rows,
        )
    )
    return "\n".join(lines)


# --------------------------------------------------------------------- #
# 双策略对比
# --------------------------------------------------------------------- #
def _timeline_lines(engine: AlertEngine) -> list[str]:
    out = []
    for note in engine.notifications:
        # 策略B关闭时的内部留痕（抑制的 recovered）不放进对比时间线
        if not note.delivered and note.reason.startswith("迟到窗口结束"):
            continue
        out.append(_notify_line(note))
    return out


def _block(text_lines: list[str], width: int) -> list[str]:
    padded = [_pad(line, width) for line in text_lines] or [_pad("", width)]
    return padded


def render_comparison(fragment: Fragment, wait: AlertEngine, revise: AlertEngine) -> str:
    col = 92
    lines: list[str] = []
    left_head = f"策略A 等完窗口再关闭（wait）"
    right_head = f"策略B 先暂结再修订（revise）"
    lines.append(_pad(left_head, col) + " | " + right_head)
    lines.append("=" * col + "-+-" + "=" * col)

    left, right = _timeline_lines(wait), _timeline_lines(revise)
    lb, rb = _block(left, col), _block(right, col)
    for i in range(max(len(lb), len(rb))):
        l = lb[i] if i < len(lb) else _pad("", col)
        r = rb[i] if i < len(rb) else ""
        lines.append(f"{l} | {r}")

    # 恢复通知时间差：A 的恢复（窗口结束才发）对比 B 的首次恢复（暂结即发）
    lines.append("")
    lines.append("恢复通知时间对比（同一事件，按故障区间配对；B 取首次暂结恢复）：")
    rows = []
    a_recovered = [
        n for n in wait.delivered_notifications() if n.ntype == NotifyType.RECOVERED
    ]
    b_first_recovered = [
        n for n in revise.delivered_notifications() if n.ntype == NotifyType.RECOVERED
    ]
    b_revisions = [
        n
        for n in revise.delivered_notifications()
        if n.ntype in (NotifyType.REOPENED, NotifyType.REVISED_RECOVERY)
    ]
    for a, b in zip(a_recovered, b_first_recovered):
        rows.append(
            [
                a.event_id,
                a.metric,
                f"[{a.failure_start},{a.failure_end}]",
                str(a.at),
                str(b.at),
                f"A 比 B 晚 {a.at - b.at}s",
            ]
        )
    lines.append(
        _table(
            ["事件", "指标", "故障采集区间", "A恢复通知t", "B首次恢复t", "首次恢复差值"],
            rows,
        )
    )
    if b_revisions:
        lines.append("")
        lines.append("策略B 的修订通知（策略A 无对应物，窗口内迟到被静默吸收）：")
        lines.append(
            "\n".join(
                f"  t={n.at:>4} {n.ntype.value:<17} {n.event_id} // {n.reason}"
                for n in b_revisions
            )
        )

    # 发送量统计
    lines.append("")
    lines.append("通知数量统计：")
    stats_rows = []
    for label, engine in ((STRATEGY_LABEL[STRATEGY_WAIT], wait), (STRATEGY_LABEL[STRATEGY_REVISE], revise)):
        delivered = engine.delivered_notifications()
        suppressed = [n for n in engine.notifications if not n.delivered]
        stats_rows.append(
            [
                label,
                str(len(engine.events)),
                str(len(delivered)),
                ", ".join(sorted({n.ntype.value for n in delivered})) or "-",
                str(len(suppressed)),
            ]
        )
    lines.append(
        _table(
            ["策略", "事件数", "实发通知", "通知类型", "抑制次数"],
            stats_rows,
        )
    )
    return "\n".join(lines)


def render_fragment(fragment: Fragment) -> str:
    wait, revise = run_both(fragment)
    lines = [
        "=" * 100,
        f"片段 {fragment.key}：{fragment.title}",
        "-" * 100,
        fragment.description,
        "",
        "输入样本（按到达顺序回放）：",
        _table(
            ["到达t", "采集t", "指标", "值", "判定"],
            [
                [
                    str(s.received_at),
                    str(s.collected_at),
                    s.metric,
                    str(s.value),
                    "故障" if s.violating else "健康",
                ]
                for s in sorted(samples_of(fragment), key=lambda x: (x.received_at, x.collected_at))
            ],
        ),
        "",
        render_engine(wait),
        "",
        render_engine(revise),
        "",
        render_comparison(fragment, wait, revise),
    ]
    return "\n".join(lines)


def samples_of(fragment: Fragment) -> list:
    return fragment.samples
