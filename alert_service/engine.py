"""告警引擎。

两个可回放的关闭策略：
- "wait"   策略A：等完迟到窗口再关闭（恢复通知延后到窗口结束）
- "revise" 策略B：先暂结再修订（恢复即通知，窗口内迟到故障可重开修订）

驱动方式：按 received_at 顺序喂样本；引擎内部维护处理时钟、每指标水位线
和事件关闭定时器。所有归因判断只看 collected_at，所有通知时间只看处理时钟。
"""

from __future__ import annotations

import heapq

from .model import (
    Event,
    EventState,
    MergeBasis,
    MergeRecord,
    MetricSpec,
    Notification,
    NotifyType,
    Sample,
)

STRATEGY_WAIT = "wait"
STRATEGY_REVISE = "revise"


class AlertEngine:
    def __init__(self, specs: list[MetricSpec], strategy: str):
        if strategy not in (STRATEGY_WAIT, STRATEGY_REVISE):
            raise ValueError(f"unknown strategy: {strategy}")
        self.specs = {s.name: s for s in specs}
        self.strategy = strategy
        self.now = 0
        self._seq = 0
        self._event_seq = 0
        self._timers: list[tuple[int, str]] = []  # (触发处理时间, event_id)
        self.events: list[Event] = []
        self.notifications: list[Notification] = []
        self.merge_log: list[MergeRecord] = []
        # 已发送过的去重键，键存在即抑制
        self._delivered_keys: set[str] = set()

    # ------------------------------------------------------------------ #
    # 回放驱动
    # ------------------------------------------------------------------ #
    def ingest_all(self, samples: list[Sample]) -> None:
        """按 (received_at, 输入顺序) 回放整批样本。"""
        ordered = sorted(samples, key=lambda s: (s.received_at, s.collected_at))
        for sample in ordered:
            self.advance_time(sample.received_at)
            self.ingest(sample)

    def advance_time(self, t: int) -> None:
        """把处理时钟推进到 t，沿途触发到期的关闭定时器。"""
        while self._timers and self._timers[0][0] <= t:
            due, event_id = heapq.heappop(self._timers)
            event = self._find_event(event_id)
            # 定时器可能已被取消（重开/复发时 close_timer_at 被置空）
            if event is None or event.close_timer_at != due or event.state == EventState.CLOSED:
                continue
            self.now = due
            self._close_event(event, at=self.now)
        self.now = t

    def drain(self) -> None:
        """推进处理时钟直到所有待触发定时器都完成（回放结束时定稿全部事件）。"""
        while self._timers:
            due, event_id = heapq.heappop(self._timers)
            event = self._find_event(event_id)
            if event is None or event.close_timer_at != due or event.state == EventState.CLOSED:
                continue
            self.now = due
            self._close_event(event, at=self.now)

    def watermark(self, metric: str) -> int:
        """某指标的定稿水位线：采集时间 <= watermark 的样本理论上都已到齐。"""
        return self.now - self.specs[metric].late_window

    # ------------------------------------------------------------------ #
    # 样本入口
    # ------------------------------------------------------------------ #
    def ingest(self, sample: Sample) -> None:
        if sample.metric not in self.specs:
            raise KeyError(f"unknown metric: {sample.metric}")
        if sample.received_at < self.now:
            raise ValueError("样本必须按 received_at 非递减喂入，请使用 ingest_all")
        self.now = sample.received_at
        if sample.violating:
            self._handle_violating(sample)
        else:
            self._handle_healthy(sample)

    # ------------------------------------------------------------------ #
    # 归因：找活动事件 / 开新事件
    # ------------------------------------------------------------------ #
    def _active_event(self, metric: str) -> Event | None:
        """该指标当前唯一的活动事件（FIRING / WAITING / TENTATIVE）。"""
        for event in reversed(self.events):
            if event.metric == metric and event.state != EventState.CLOSED:
                return event
        return None

    def _latest_closed(self, metric: str) -> Event | None:
        for event in reversed(self.events):
            if event.metric == metric and event.state == EventState.CLOSED:
                return event
        return None

    def _new_event(self, sample: Sample) -> Event:
        self._event_seq += 1
        event = Event(
            event_id=f"E{self._event_seq:03d}",
            metric=sample.metric,
            state=EventState.FIRING,
            failure_start=sample.collected_at,
            last_violation_at=sample.collected_at,
        )
        self.events.append(event)
        self._record_merge(event, sample, MergeBasis.NEW_EVENT, "无活动事件，开新事件")
        self._notify(
            event,
            NotifyType.FIRING,
            sample.received_at,
            reason="故障首次触发",
            failure_start=event.failure_start,
            failure_end=event.last_violation_at,
        )
        return event

    # ------------------------------------------------------------------ #
    # 故障样本
    # ------------------------------------------------------------------ #
    def _handle_violating(self, sample: Sample) -> None:
        event = self._active_event(sample.metric)

        if event is None:
            closed = self._latest_closed(sample.metric)
            if closed is not None and closed.contains_collection_time(sample.collected_at):
                # 事件已关闭：迟到样本只留痕，绝不能把已关闭事件"复活"
                self._annotate(
                    closed,
                    sample,
                    MergeBasis.LATE_AFTER_CLOSE,
                    f"采集时间 {sample.collected_at} 落在已关闭事件 {closed.event_id} "
                    f"故障区间[{closed.failure_start},{closed.last_violation_at}]，仅留痕不通知",
                )
                return
            # 真正的复发（采集时间在上一事件故障区间之后）→ 新事件，旧事件吞不掉它
            self._new_event(sample)
            return

        if event.state == EventState.FIRING:
            if sample.collected_at <= event.last_violation_at:
                basis, detail = (
                    MergeBasis.MERGE_FIRING,
                    f"采集时间 {sample.collected_at} 落入 FIRING 区间"
                    f"[{event.failure_start},{event.last_violation_at}]，合并去重",
                )
            else:
                basis, detail = (
                    MergeBasis.EXTEND_RECOVERY,
                    f"采集时间 {sample.collected_at} 晚于当前故障末端 {event.last_violation_at}，故障延长",
                )
            event.last_violation_at = max(event.last_violation_at, sample.collected_at)
            event.recovered_at = None
            self._record_merge(event, sample, basis, detail)
            # 去重演示：同一事件同一故障周期不再发 firing
            self._notify(
                event,
                NotifyType.FIRING,
                sample.received_at,
                reason=f"合并依据={basis.value}",
                failure_start=event.failure_start,
                failure_end=event.last_violation_at,
            )
            return

        if event.state == EventState.WAITING:  # 策略A
            event.close_timer_at = None  # 取消原定关闭
            if sample.collected_at <= event.last_violation_at:
                basis, detail = (
                    MergeBasis.MERGE_WAITING_LATE,
                    f"等待迟到窗口期间到达的迟到故障样本（采集 {sample.collected_at} "
                    f"<= 故障末端 {event.last_violation_at}），撤回关闭流程",
                )
            else:
                # 恢复点之后的真正复发：旧事件提前关闭，另开新事件
                self._close_waiting_for_recurrence(event, sample)
                self._new_event(sample)
                return
            event.state = EventState.FIRING
            event.recovered_at = None
            self._record_merge(event, sample, basis, detail)
            self._notify(
                event,
                NotifyType.FIRING,
                sample.received_at,
                reason=f"合并依据={basis.value}，故障未真正结束",
                failure_start=event.failure_start,
                failure_end=event.last_violation_at,
            )
            return

        if event.state == EventState.TENTATIVE:  # 策略B
            if sample.collected_at <= event.last_violation_at:
                basis, detail = (
                    MergeBasis.REOPEN_TENTATIVE,
                    f"暂结窗口内到达的迟到故障样本（采集 {sample.collected_at} "
                    f"<= 故障末端 {event.last_violation_at}），重开修订，不重发 firing",
                )
                event.revision += 1
                event.close_timer_at = None
                event.state = EventState.FIRING
                event.recovered_at = None
                self._record_merge(event, sample, basis, detail)
                self._notify(
                    event,
                    NotifyType.REOPENED,
                    sample.received_at,
                    reason=f"合并依据={basis.value}，第 {event.revision} 次修订",
                    failure_start=event.failure_start,
                    failure_end=event.last_violation_at,
                )
            else:
                # 恢复点之后的真正复发：暂结事件定稿关闭，复发开新事件
                basis = MergeBasis.START_NEW_AFTER_TENTATIVE
                self._annotate(
                    event,
                    sample,
                    basis,
                    f"采集时间 {sample.collected_at} 晚于恢复点 {event.recovered_at}，"
                    "判定为真正复发；暂结事件定稿，另开新事件",
                )
                event.close_timer_at = None
                self._close_event(event, at=sample.received_at)
                self._new_event(sample)
            return

    # ------------------------------------------------------------------ #
    # 健康样本与恢复
    # ------------------------------------------------------------------ #
    def _handle_healthy(self, sample: Sample) -> None:
        event = self._active_event(sample.metric)
        if event is None or event.state == EventState.CLOSED:
            self._record_merge(
                None,
                sample,
                MergeBasis.IGNORE_HEALTHY,
                "无活动事件的健康样本，忽略",
            )
            return
        if sample.collected_at <= event.last_violation_at:
            self._record_merge(
                event,
                sample,
                MergeBasis.IGNORE_HEALTHY,
                f"健康样本采集时间 {sample.collected_at} 早于故障末端 "
                f"{event.last_violation_at}，迟到的健康确认，忽略",
            )
            return
        if event.state in (EventState.WAITING, EventState.TENTATIVE):
            self._record_merge(
                event,
                sample,
                MergeBasis.IGNORE_HEALTHY,
                f"事件已处于 {event.state.value}，重复健康确认，忽略",
            )
            return
        # FIRING + 健康样本采集时间在故障末端之后 → 恢复
        self._recover(event, sample)

    def _recover(self, event: Event, sample: Sample) -> None:
        event.recovered_at = sample.collected_at
        self._record_merge(event, sample, MergeBasis.RECOVERY_SAMPLE, "健康样本触发恢复判定")
        window = self.specs[event.metric].late_window

        if self.strategy == STRATEGY_WAIT:
            # 策略A：不发恢复通知，挂起等待迟到窗口
            event.state = EventState.WAITING
            event.close_timer_at = sample.received_at + window
            heapq.heappush(self._timers, (event.close_timer_at, event.event_id))
        else:
            # 策略B：立即暂结并发出恢复通知，窗口结束后定稿
            event.state = EventState.TENTATIVE
            event.close_timer_at = sample.received_at + window
            heapq.heappush(self._timers, (event.close_timer_at, event.event_id))
            if event.revision == 0:
                self._notify(
                    event,
                    NotifyType.RECOVERED,
                    sample.received_at,
                    reason=f"先暂结：恢复即通知，{window}s 迟到窗口内可修订",
                    failure_start=event.failure_start,
                    failure_end=event.last_violation_at,
                )
            else:
                self._notify(
                    event,
                    NotifyType.REVISED_RECOVERY,
                    sample.received_at,
                    reason=f"第 {event.revision} 次修订后的恢复通知",
                    failure_start=event.failure_start,
                    failure_end=event.last_violation_at,
                )

    # ------------------------------------------------------------------ #
    # 关闭与复发衔接
    # ------------------------------------------------------------------ #
    def _close_waiting_for_recurrence(self, event: Event, sample: Sample) -> None:
        """策略A：WAITING 期间出现恢复点之后的新故障，旧事件提前关闭并补发恢复。"""
        event.close_timer_at = None
        self._record_merge(
            event,
            sample,
            MergeBasis.START_NEW_AFTER_WAITING,
            f"采集时间 {sample.collected_at} 晚于恢复点 {event.recovered_at}，"
            "真正复发；旧事件提前关闭并补发恢复，另开新事件",
        )
        event.state = EventState.CLOSED
        event.closed_at = sample.received_at
        self._notify(
            event,
            NotifyType.RECOVERED,
            sample.received_at,
            reason="等待期内确认复发，旧事件补发恢复后关闭",
            failure_start=event.failure_start,
            failure_end=event.last_violation_at,
        )

    def _close_event(self, event: Event, at: int) -> None:
        event.state = EventState.CLOSED
        event.closed_at = at
        event.close_timer_at = None
        if self.strategy == STRATEGY_WAIT:
            # 策略A：此刻才发出唯一一次恢复通知
            self._notify(
                event,
                NotifyType.RECOVERED,
                at,
                reason="迟到窗口结束，事件定稿关闭，发出恢复通知",
                failure_start=event.failure_start,
                failure_end=event.last_violation_at,
            )
        else:
            # 策略B：恢复通知早已发出，关闭只做内部留痕
            self._notify(
                event,
                NotifyType.RECOVERED,
                at,
                reason="迟到窗口结束，暂结事件定稿（内部留痕，不重复通知）",
                failure_start=event.failure_start,
                failure_end=event.last_violation_at,
                delivered_override=False,
            )

    # ------------------------------------------------------------------ #
    # 审计与通知去重
    # ------------------------------------------------------------------ #
    def _next_seq(self) -> int:
        self._seq += 1
        return self._seq

    def _record_merge(
        self, event: Event | None, sample: Sample, basis: MergeBasis, detail: str
    ) -> MergeRecord:
        record = MergeRecord(
            seq=self._next_seq(),
            sample_collected_at=sample.collected_at,
            sample_received_at=sample.received_at,
            violating=sample.violating,
            basis=basis,
            event_id=event.event_id if event else None,
            detail=detail,
        )
        self.merge_log.append(record)
        if event is not None:
            event.merge_records.append(record)
        return record

    def _annotate(
        self, event: Event, sample: Sample, basis: MergeBasis, detail: str
    ) -> None:
        """事件定稿后到达的样本：只留痕，不产生通知、不改状态。"""
        record = self._record_merge(event, sample, basis, detail)
        event.late_annotations.append(record)

    def _notify(
        self,
        event: Event,
        ntype: NotifyType,
        at: int,
        reason: str,
        failure_start: int | None = None,
        failure_end: int | None = None,
        delivered_override: bool | None = None,
    ) -> Notification:
        dedup_key = f"{event.event_id}:{event.metric}:{ntype.value}"
        if delivered_override is None:
            delivered = dedup_key not in self._delivered_keys
        else:
            delivered = delivered_override
        if delivered:
            self._delivered_keys.add(dedup_key)
            suppressed_reason = ""
        else:
            suppressed_reason = f"去重键 {dedup_key} 已发送过，抑制"
        note = Notification(
            seq=self._next_seq(),
            at=at,
            event_id=event.event_id,
            metric=event.metric,
            ntype=ntype,
            dedup_key=dedup_key,
            delivered=delivered,
            reason=suppressed_reason or reason,
            failure_start=failure_start,
            failure_end=failure_end,
        )
        self.notifications.append(note)
        event.notifications.append(note)
        return note

    def _find_event(self, event_id: str) -> Event | None:
        for event in self.events:
            if event.event_id == event_id:
                return event
        return None

    # ------------------------------------------------------------------ #
    # 查询
    # ------------------------------------------------------------------ #
    def delivered_notifications(self) -> list[Notification]:
        return [n for n in self.notifications if n.delivered]
