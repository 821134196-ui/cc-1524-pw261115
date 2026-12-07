"""状态机与归因语义测试：直接断言每个回放片段的事件、通知与合并依据。"""

from __future__ import annotations

import unittest

from alert_service.engine import AlertEngine, STRATEGY_REVISE, STRATEGY_WAIT
from alert_service.model import EventState, MergeBasis, NotifyType
from alert_service.report import run_both, run_fragment
from alert_service.scenarios import (
    ALL_SPECS,
    LATENCY,
    QUEUE,
    fragment_mixed,
    fragment_recovery,
    fragment_recurrence,
)


class BaseReplay:
    strategy = ""

    def run(self, fragment):
        return run_fragment(fragment, self.strategy)

    def delivered(self, engine, ntype=None):
        notes = engine.delivered_notifications()
        if ntype is not None:
            notes = [n for n in notes if n.ntype == ntype]
        return notes


class TestRecoveryFragment(unittest.TestCase, BaseReplay):
    def setUp(self):
        self.fragment = fragment_recovery()

    # ---------------- 策略A：等完迟到窗口 ---------------- #
    def test_wait_late_sample_withdraws_closing(self):
        engine = run_fragment(self.fragment, STRATEGY_WAIT)
        self.assertEqual(len(engine.events), 1)
        event = engine.events[0]
        # 迟到故障把恢复点从 130 推到 160，故障末端保持 115（归因按采集时间）
        self.assertEqual(event.failure_start, 100)
        self.assertEqual(event.last_violation_at, 115)
        self.assertEqual(event.recovered_at, 160)
        self.assertEqual(event.state, EventState.CLOSED)
        # 恢复样本 135 到达 + 窗口 45 = 180 定时器被取消；165+45 = 210 才关闭
        self.assertEqual(event.closed_at, 210)
        # 关闭后 t=240 的迟到故障只留痕
        self.assertEqual(len(event.late_annotations), 1)
        self.assertEqual(event.late_annotations[0].basis, MergeBasis.LATE_AFTER_CLOSE)

    def test_wait_notification_timing_and_dedup(self):
        engine = run_fragment(self.fragment, STRATEGY_WAIT)
        delivered = engine.delivered_notifications()
        types = [(n.ntype, n.at) for n in delivered]
        # 只有一次 firing（合并样本全部抑制），恢复在窗口结束 t=210 才发
        self.assertEqual(types, [(NotifyType.FIRING, 105), (NotifyType.RECOVERED, 210)])
        # t=120 持续样本、t=150 迟到样本两次 firing 尝试均被同一去重键抑制；
        # t=240 的关闭后迟到样本走留痕路径，不产生通知
        firing_suppressed = [
            n for n in engine.notifications if not n.delivered and n.ntype == NotifyType.FIRING
        ]
        self.assertEqual([n.at for n in firing_suppressed], [120, 150])

    # ---------------- 策略B：先暂结再修订 ---------------- #
    def test_revise_reopens_on_late_sample(self):
        engine = run_fragment(self.fragment, STRATEGY_REVISE)
        event = engine.events[0]
        self.assertEqual(event.state, EventState.CLOSED)
        self.assertEqual(event.revision, 1)
        self.assertEqual(event.recovered_at, 160)
        self.assertEqual(event.closed_at, 210)
        # 修订重开依据存在
        bases = [r.basis for r in engine.merge_log]
        self.assertIn(MergeBasis.REOPEN_TENTATIVE, bases)
        self.assertEqual(len(event.late_annotations), 1)
        self.assertEqual(event.late_annotations[0].basis, MergeBasis.LATE_AFTER_CLOSE)

    def test_revise_notification_timing(self):
        engine = run_fragment(self.fragment, STRATEGY_REVISE)
        delivered = engine.delivered_notifications()
        seq = [(n.ntype, n.at) for n in delivered]
        self.assertEqual(
            seq,
            [
                (NotifyType.FIRING, 105),
                (NotifyType.RECOVERED, 135),       # 立即暂结恢复
                (NotifyType.REOPENED, 150),        # 迟到故障修订重开
                (NotifyType.REVISED_RECOVERY, 165),
            ],
        )
        # 关闭时刻的 recovered 是内部留痕，被抑制
        closing = [n for n in engine.notifications if n.at == 210]
        self.assertEqual(len(closing), 1)
        self.assertFalse(closing[0].delivered)

    def test_recovery_recovery_notification_gap(self):
        wait, revise = run_both(self.fragment)
        a = self.delivered_note(wait, NotifyType.RECOVERED)
        b = [
            n
            for n in revise.delivered_notifications()
            if n.ntype in (NotifyType.RECOVERED, NotifyType.REVISED_RECOVERY)
        ][-1]
        # B 的最终恢复通知 165，A 的恢复通知 210，差值 = 迟到窗口 45s
        self.assertEqual(a.at - b.at, 45)

    def delivered_note(self, engine, ntype):
        return self.delivered(engine, ntype)[0]


class TestRecurrenceFragment(unittest.TestCase):
    def setUp(self):
        self.fragment = fragment_recurrence()

    def test_wait_recurrence_closes_old_and_opens_new(self):
        engine = run_fragment(self.fragment, STRATEGY_WAIT)
        self.assertEqual(len(engine.events), 2)
        first, second = engine.events
        self.assertEqual(first.state, EventState.CLOSED)
        self.assertEqual(second.state, EventState.CLOSED)
        # 旧事件在复发样本到达 t=185 提前关闭并补发恢复
        self.assertEqual(first.closed_at, 185)
        self.assertEqual(second.failure_start, 180)
        self.assertEqual(second.closed_at, 250)  # 第二次恢复样本到达 205 + 窗口 45
        bases = [r.basis for r in engine.merge_log]
        self.assertIn(MergeBasis.START_NEW_AFTER_WAITING, bases)
        # 两个事件各发一次 firing，说明复发没有被旧事件吞掉
        firings = self.delivered(engine, NotifyType.FIRING)
        self.assertEqual([n.event_id for n in firings], ["E001", "E002"])
        self.assertEqual([n.at for n in firings], [105, 185])
        # 两个恢复通知
        recovered = self.delivered(engine, NotifyType.RECOVERED)
        self.assertEqual([n.at for n in recovered], [185, 250])

    def test_revise_recurrence_is_independent_event(self):
        engine = run_fragment(self.fragment, STRATEGY_REVISE)
        self.assertEqual(len(engine.events), 2)
        first, second = engine.events
        # 复发 t=185 早于原定稿定时器 195：暂结事件在复发样本到达时立即定稿
        self.assertEqual(first.closed_at, 185)
        self.assertEqual(first.revision, 0)  # 不是迟到，没有修订重开
        self.assertEqual(second.failure_start, 180)
        self.assertEqual(second.closed_at, 250)  # 205 + 45
        bases = [r.basis for r in engine.merge_log]
        self.assertIn(MergeBasis.START_NEW_AFTER_TENTATIVE, bases)
        seq = [(n.ntype, n.at, n.event_id) for n in engine.delivered_notifications()]
        self.assertEqual(
            seq,
            [
                (NotifyType.FIRING, 105, "E001"),
                (NotifyType.RECOVERED, 150, "E001"),
                (NotifyType.FIRING, 185, "E002"),
                (NotifyType.RECOVERED, 205, "E002"),
            ],
        )

    def delivered(self, engine, ntype):
        notes = engine.delivered_notifications()
        return [n for n in notes if n.ntype == ntype]


class TestMixedFragment(unittest.TestCase):
    def test_independent_watermarks_and_timers(self):
        for strategy in (STRATEGY_WAIT, STRATEGY_REVISE):
            engine = run_fragment(fragment_mixed(), strategy)
            by_metric = {e.metric: e for e in engine.events}
            self.assertEqual(set(by_metric), {"latency", "availability", "queue"})
            # 关闭时间 = 恢复样本到达时间 + 各自迟到窗口，三个指标互不影响
            self.assertEqual(by_metric["latency"].closed_at, 125 + LATENCY.late_window)   # 145
            self.assertEqual(by_metric["availability"].closed_at, 160 + 60)               # 220
            queue = by_metric["queue"]
            self.assertEqual(queue.closed_at, 165 + QUEUE.late_window)                    # 210
            # queue 的迟到故障撤回/重开过，最终恢复点推到采集 160
            self.assertEqual(queue.failure_start, 100)
            self.assertEqual(queue.last_violation_at, 115)
            self.assertEqual(queue.recovered_at, 160)

    def test_queue_reopen_basis_only_in_revise(self):
        wait = run_fragment(fragment_mixed(), STRATEGY_WAIT)
        revise = run_fragment(fragment_mixed(), STRATEGY_REVISE)
        wait_bases = {r.basis for r in wait.merge_log if r.event_id}
        rev_bases = {r.basis for r in revise.merge_log if r.event_id}
        self.assertIn(MergeBasis.MERGE_WAITING_LATE, wait_bases)
        self.assertNotIn(MergeBasis.REOPEN_TENTATIVE, wait_bases)
        self.assertIn(MergeBasis.REOPEN_TENTATIVE, rev_bases)
        self.assertNotIn(MergeBasis.MERGE_WAITING_LATE, rev_bases)


class TestDedupSemantics(unittest.TestCase):
    def test_dedup_key_per_event_and_type(self):
        engine = run_fragment(fragment_recovery(), STRATEGY_WAIT)
        keys = [n.dedup_key for n in engine.notifications]
        # 同一事件的 firing 键完全一致 → 后续全部抑制
        firing_keys = {k for k in keys if k.endswith(":firing")}
        self.assertEqual(firing_keys, {"E001:queue:firing"})
        # 复发片段中两个事件的 firing 键不同，均能发送
        engine2 = run_fragment(fragment_recurrence(), STRATEGY_WAIT)
        sent_firing = [
            n.dedup_key for n in engine2.delivered_notifications() if n.ntype == NotifyType.FIRING
        ]
        self.assertEqual(sent_firing, ["E001:queue:firing", "E002:queue:firing"])

    def test_out_of_order_ingest_rejected(self):
        engine = AlertEngine(ALL_SPECS, STRATEGY_WAIT)
        from alert_service.model import Sample

        s1 = Sample("queue", 100, 105, 250, True)
        s2 = Sample("queue", 110, 100, 250, True)
        engine.ingest(s1)
        with self.assertRaises(ValueError):
            engine.ingest(s2)


class TestAttributionByCollectionTime(unittest.TestCase):
    def test_late_violation_within_old_interval_merges_not_recurs(self):
        """采集时间 <= 故障末端：任何时候到达都算旧故障，不算复发。"""
        for strategy in (STRATEGY_WAIT, STRATEGY_REVISE):
            engine = run_fragment(fragment_recovery(), strategy)
            recurrence_bases = {
                MergeBasis.START_NEW_AFTER_WAITING,
                MergeBasis.START_NEW_AFTER_TENTATIVE,
            }
            self.assertFalse(
                recurrence_bases & {r.basis for r in engine.merge_log},
                strategy,
            )

    def test_failure_end_does_not_move_for_backdated_sample(self):
        """迟到样本采集时间早于故障末端时，last_violation_at 不后移。"""
        for strategy in (STRATEGY_WAIT, STRATEGY_REVISE):
            engine = run_fragment(fragment_recovery(), strategy)
            self.assertEqual(engine.events[0].last_violation_at, 115)


if __name__ == "__main__":
    unittest.main()
