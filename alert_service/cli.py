"""命令行入口：回放全部片段并输出两种策略的通知时间与合并依据对比。"""

from __future__ import annotations

import argparse

from .report import render_fragment
from .scenarios import all_fragments, fragment_mixed, fragment_recovery, fragment_recurrence

_FRAGMENTS = {
    "R": fragment_recovery,
    "F": fragment_recurrence,
    "M": fragment_mixed,
}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="小型告警服务：迟到/复发回放与策略对比")
    parser.add_argument(
        "--fragment",
        choices=["R", "F", "M", "all"],
        default="all",
        help="选择回放片段：R=恢复, F=复发, M=混合, all=全部（默认）",
    )
    args = parser.parse_args(argv)
    fragments = all_fragments() if args.fragment == "all" else [_FRAGMENTS[args.fragment]()]
    for i, fragment in enumerate(fragments):
        if i:
            print("\n")
        print(render_fragment(fragment))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
