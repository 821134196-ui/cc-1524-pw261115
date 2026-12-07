"""领域模型：指标规格、样本、告警事件、合并依据与通知。

时间约定（全部用整数秒，便于回放与断言）：
- collected_at : 采集时间（样本产生的时间，归因一律按它）
- received_at  : 到达引擎的处理时间（驱动水位线与通知时间）
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum


class EventState(str, Enum):
    """事件生命周期状态。"""

    FIRING = "FIRING"            # 故障持续中
    WAITING = "WAITING"          # 策略A：已观测恢复，等迟到窗口结束再关闭
    TENTATIVE = "TENTATIVE"      # 策略B：先暂结（已发恢复通知），窗口内可修订
    CLOSED = "CLOSED"            # 终态，迟到样本只能留痕，不再改变状态


class NotifyType(str, Enum):
    FIRING = "firing"            # 故障触发
    RECOVERED = "recovered"      # 恢复（策略A的正式恢复 / 策略B的暂结恢复）
    REOPENED = "reopened"        # 策略B：暂结后被窗口内迟到故障样本修订重开
    REVISED_RECOVERY = "revised_recovery"  # 策略B：重开后再次恢复（修订）


class MergeBasis(str, Enum):
    """每条样本合并到事件（或被丢弃）的依据，归因全部基于 collected_at。"""

    NEW_EVENT = "new_event"                       # 无活动事件，开新事件
    MERGE_FIRING = "merge_firing"                 # 采集时间落入活动 FIRING 区间
    MERGE_WAITING_LATE = "merge_waiting_late"     # 策略A：WAITING 窗口内迟到故障，延长区间
    EXTEND_RECOVERY = "extend_recovery"           # 恢复后又出现的故障样本，把恢复点向后推
    REOPEN_TENTATIVE = "reopen_tentative"         # 策略B：TENTATIVE 窗口内迟到故障，重开修订
    START_NEW_AFTER_TENTATIVE = "start_new_after_tentative"  # 策略B：暂结后真正复发，开新事件
    START_NEW_AFTER_WAITING = "start_new_after_waiting"      # 策略A：等待期内真正复发（旧事件提前关闭）
    LATE_AFTER_CLOSE = "late_after_close"         # 迟到样本落在已关闭事件的旧故障区间，仅留痕
    IGNORE_HEALTHY = "ignore_healthy"             # 健康样本：无活动事件或恢复后的重复确认
    RECOVERY_SAMPLE = "recovery_sample"           # 触发恢复判定的健康样本


@dataclass(frozen=True)
class MetricSpec:
    """一个指标的判定规格。

    period      上报周期（秒），仅用于说明，引擎不依赖它做归因
    late_window 迟到窗口（秒）：水位线 now - late_window 之前的采集时间视为彻底定稿
    threshold   判定阈值
    direction   "above" 表示 value > threshold 为故障，"below" 表示 value < threshold
    """

    name: str
    period: int
    late_window: int
    threshold: float
    direction: str = "above"

    def is_violating(self, value: float) -> bool:
        if self.direction == "above":
            return value > self.threshold
        if self.direction == "below":
            return value < self.threshold
        raise ValueError(f"unknown direction: {self.direction}")


@dataclass(frozen=True)
class Sample:
    metric: str
    collected_at: int
    received_at: int
    value: float
    violating: bool

    @staticmethod
    def of(spec: MetricSpec, collected_at: int, received_at: int, value: float) -> "Sample":
        return Sample(
            metric=spec.name,
            collected_at=collected_at,
            received_at=received_at,
            value=value,
            violating=spec.is_violating(value),
        )


@dataclass
class MergeRecord:
    """一次样本归并的审计记录：依据是什么、并到了哪个事件。"""

    seq: int
    sample_collected_at: int
    sample_received_at: int
    violating: bool
    basis: MergeBasis
    event_id: str | None
    detail: str = ""


@dataclass
class Notification:
    seq: int
    at: int                       # 通知发出时间（处理时间）
    event_id: str
    metric: str
    ntype: NotifyType
    dedup_key: str
    delivered: bool               # False 表示被去重抑制
    reason: str = ""
    # 关联的采集时间区间，方便核对"通知时间 vs 采集时间"
    failure_start: int | None = None
    failure_end: int | None = None


@dataclass
class Event:
    event_id: str
    metric: str
    state: EventState
    failure_start: int                        # 首个故障样本的采集时间
    last_violation_at: int                    # 最近一个故障样本的采集时间
    recovered_at: int | None = None           # 恢复点（健康样本的采集时间）
    closed_at: int | None = None              # 关闭时间（处理时间）
    close_timer_at: int | None = None         # 待触发的关闭定时器（处理时间）
    revision: int = 0                         # 策略B的修订次数
    merge_records: list[MergeRecord] = field(default_factory=list)
    notifications: list[Notification] = field(default_factory=list)
    late_annotations: list[MergeRecord] = field(default_factory=list)
    superseded_by: str | None = None          # 策略A：等待期复发，旧事件被哪个新事件取代

    def contains_collection_time(self, ts: int) -> bool:
        """采集时间是否落在本事件的故障区间内（含边界）。"""
        return self.failure_start <= ts <= self.last_violation_at
