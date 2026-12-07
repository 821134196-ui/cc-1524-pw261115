"""回放片段：用固定脚本化样本复现迟到与复发。

三个指标，上报周期与迟到窗口各不相同：
- latency   延迟：    周期 10s，迟到窗口 20s，阈值 200ms（高于即故障）
- availability 可用率：周期 30s，迟到窗口 60s，阈值 99.5%（低于即故障）
- queue     队列积压：周期 15s，迟到窗口 45s，阈值 100（高于即故障）

每个片段同时给两种策略回放，保证输入完全一致、只有策略不同。
"""

from __future__ import annotations

from dataclasses import dataclass

from .model import MetricSpec, Sample

# --------------------------------------------------------------------- #
# 指标规格
# --------------------------------------------------------------------- #
LATENCY = MetricSpec(name="latency", period=10, late_window=20, threshold=200, direction="above")
AVAILABILITY = MetricSpec(
    name="availability", period=30, late_window=60, threshold=99.5, direction="below"
)
QUEUE = MetricSpec(name="queue", period=15, late_window=45, threshold=100, direction="above")

ALL_SPECS = [LATENCY, AVAILABILITY, QUEUE]


@dataclass(frozen=True)
class Fragment:
    key: str
    title: str
    description: str
    samples: list[Sample]


def _s(spec: MetricSpec, collected_at: int, received_at: int, value: float) -> Sample:
    return Sample.of(spec, collected_at, received_at, value)


# --------------------------------------------------------------------- #
# 片段 R：恢复 + 迟到故障（窗口内迟到 → 合并；关闭后迟到 → 仅留痕）
# 指标 queue：周期 15s，迟到窗口 45s
# --------------------------------------------------------------------- #
def fragment_recovery() -> Fragment:
    samples = [
        _s(QUEUE, 100, 105, 250),   # 故障开始，采集 100
        _s(QUEUE, 115, 120, 300),   # 故障持续
        _s(QUEUE, 130, 135, 40),    # 健康，恢复点 = 130
        # 迟到的故障样本：采集 115（落在旧故障区间内），处理时间 150 才到
        _s(QUEUE, 115, 150, 280),
        _s(QUEUE, 160, 165, 30),    # 再次健康，新恢复点 = 160
        # 关闭后又来一条迟到故障（采集 115），此时窗口已过，只能留痕
        _s(QUEUE, 115, 240, 260),
    ]
    return Fragment(
        key="R",
        title="恢复片段：迟到故障的窗口内合并与关闭后留痕",
        description=(
            "queue 在采集 100~115 故障、130 恢复；一条采集 115 的故障样本迟到至 150 到达。"
            "策略A 撤回关闭继续等；策略B 重开修订。窗口结束关闭后，240 又到一条同采集时间的"
            "迟到故障，两种策略都只能留痕、不得复活事件。"
        ),
        samples=samples,
    )


# --------------------------------------------------------------------- #
# 片段 F：真正复发（采集时间晚于恢复点，旧事件不得吞掉新故障）
# 指标 queue
# --------------------------------------------------------------------- #
def fragment_recurrence() -> Fragment:
    samples = [
        _s(QUEUE, 100, 105, 250),   # 第一次故障开始
        _s(QUEUE, 115, 120, 300),   # 故障持续
        _s(QUEUE, 130, 150, 40),    # 恢复点=130，样本延迟到达；定时器 150+45=195
        # 采集 180 的全新故障：晚于恢复点，是真复发，不是迟到；t=185 到达时两策略都仍在窗口内
        _s(QUEUE, 180, 185, 400),
        _s(QUEUE, 195, 205, 30),    # 第二次恢复，新定时器 205+45=250
    ]
    return Fragment(
        key="F",
        title="复发片段：恢复点之后的真正复发必须开新事件",
        description=(
            "第一次故障在采集 130 恢复（恢复样本延迟到 t=150 才到）。采集 180 的新故障晚于"
            "恢复点，按采集时间归因属于复发，且到达 t=185 时两种策略的迟到窗口都尚未结束："
            "策略A 中旧事件处于 WAITING，提前关闭补发恢复并新开 E002；策略B 中暂结事件直接"
            "定稿，E002 独立触发，绝不与旧事件合并。"
        ),
        samples=samples,
    )


# --------------------------------------------------------------------- #
# 片段 M：三指标混合，验证各自独立水位线/定时器互不干扰
# --------------------------------------------------------------------- #
def fragment_mixed() -> Fragment:
    samples = [
        # latency：窗口 20s，故障 100~110，恢复 120
        _s(LATENCY, 100, 105, 350),
        _s(LATENCY, 110, 115, 400),
        _s(LATENCY, 120, 125, 80),
        # availability：窗口 60s，故障 90~120，恢复 150
        _s(AVAILABILITY, 90, 100, 99.0),
        _s(AVAILABILITY, 120, 130, 98.7),
        _s(AVAILABILITY, 150, 160, 99.9),
        # queue：窗口 45s，故障 100~115，恢复 130；含一条窗口内迟到故障与重开后的再恢复
        _s(QUEUE, 100, 105, 250),
        _s(QUEUE, 115, 120, 300),
        _s(QUEUE, 130, 135, 40),
        _s(QUEUE, 115, 150, 280),   # 迟到故障，撤回/修订 queue 事件
        _s(QUEUE, 160, 165, 30),    # 重开后再次健康，新恢复点=160，定时器 165+45=210
    ]
    return Fragment(
        key="M",
        title="混合片段：三种周期/窗口并行，水位线与定时器互相独立",
        description=(
            "latency(窗口20s)、availability(窗口60s)、queue(窗口45s) 同时故障并各自恢复。"
            "queue 还有一条窗口内迟到故障。期望三个事件的关闭时间严格等于各自"
            "「恢复样本到达时间 + 本指标迟到窗口」，互不影响。"
        ),
        samples=samples,
    )


def all_fragments() -> list[Fragment]:
    return [fragment_recovery(), fragment_recurrence(), fragment_mixed()]
