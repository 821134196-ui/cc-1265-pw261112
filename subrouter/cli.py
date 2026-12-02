"""命令行入口：``python -m subrouter <command>``。"""

from __future__ import annotations

import argparse
import sys
import unittest


def cmd_demo(_args: argparse.Namespace) -> int:
    from .demo import run_demo

    return run_demo(verbose=True)


def cmd_tests(args: argparse.Namespace) -> int:
    loader = unittest.TestLoader()
    start_dir = args.dir or "tests"
    suite = loader.discover(start_dir=start_dir, pattern="test*.py")
    runner = unittest.TextTestRunner(verbosity=args.verbosity)
    result = runner.run(suite)
    return 0 if result.wasSuccessful() else 1


def cmd_trace(args: argparse.Namespace) -> int:
    """在规范化场景上查询某条消息从匹配证据到回执的完整链路。"""
    from .scenario import CONN_ID, build_canonical_scenario

    result = build_canonical_scenario()
    trace = result.router.trace(CONN_ID, args.seq)
    if args.json:
        print(trace.to_json())
    else:
        print(trace.pretty())
        print(f"提示：可用 `python -m subrouter trace --seq {args.seq} --json` 输出 JSON；"
              f"可选序号示例 1（丢确认重投）、5（旧条件历史证据）、7（新条件拒绝）、10（跨版本重叠）、13（删除后 B 投递）。")
    return 0


def cmd_serve(args: argparse.Namespace) -> int:
    from .server import RouterServer

    server = RouterServer(host=args.host, port=args.port).start()
    print(f"subrouter JSONL TCP 服务已启动: {args.host}:{server.port}")
    print("协议: 每行一个 JSON；命令 connect/subscribe/update/unsubscribe/"
          "pause/resume/ack/trace/status/publish/ping；Ctrl+C 退出。")
    try:
        server._thread.join()  # noqa: SLF001 - 守护线程，主线程等待
    except KeyboardInterrupt:
        print("\n正在停止服务...")
    finally:
        server.stop()
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m subrouter",
        description="本地订阅路由器：重叠条件去重、版本化回放、暂停恢复与交付链路查询",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_demo = sub.add_parser("demo", help="运行端到端演示并执行验收自检")
    p_demo.set_defaults(func=cmd_demo)

    p_verify = sub.add_parser("verify", help="等价于 demo（验收检查，失败退出码 1）")
    p_verify.set_defaults(func=cmd_demo)

    p_trace = sub.add_parser("trace", help="查询规范化场景中某 seq 的证据→回执链路")
    p_trace.add_argument("--seq", type=int, default=1, help="消息序号（1..16）")
    p_trace.add_argument("--json", action="store_true", help="输出 JSON")
    p_trace.set_defaults(func=cmd_trace)

    p_tests = sub.add_parser("tests", help="运行 tests/ 下的 unittest 套件")
    p_tests.add_argument("--dir", default="tests", help="测试目录（默认 tests）")
    p_tests.add_argument("-v", "--verbosity", type=int, default=2)
    p_tests.set_defaults(func=cmd_tests)

    p_serve = sub.add_parser("serve", help="启动本地 JSONL TCP 路由器")
    p_serve.add_argument("--host", default="127.0.0.1")
    p_serve.add_argument("--port", type=int, default=8765)
    p_serve.set_defaults(func=cmd_serve)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
