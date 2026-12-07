"""
盘后检查 tick_manager_demo 某日 parquet tick 是否连续性完整。

用法：改下面 DAY，然后
    PYTHONPATH=. python toolbox/check_tick_parquet.py

也可直接传日期（覆盖 DAY）：
    PYTHONPATH=. python toolbox/check_tick_parquet.py 20260904

扫描 _cache/tick_history/{day}/{code}.parquet。
parquet 的 time 为交易所 tick 时间（HH:MM:SS）。连续竞价时段同 kline：
上午 [09:30, 11:30)、下午 [13:00, 15:00)。
相邻 tick 间隔 > MAX_GAP_SECONDS 时，超出部分按秒累计为「缺口时长」，
缺口时长 / 该时段长度 > MAX_GAP_RATIO 视为异常（冷淡股少量长间隔可容忍）。
CHECK_DEMO_CODES 为 True 时，tick_manager_demo.CODE_LIST 里没有文件的 code 也算缺失。
"""
from __future__ import annotations

import ast
import sys
from dataclasses import dataclass, field
from pathlib import Path

import pandas as pd

from framework.real_time.tick_manager import DEFAULT_TICK_HISTORY_DIR

_PROJECT_ROOT = Path(__file__).resolve().parent.parent

DAY = 20261202
CHECK_DEMO_CODES = True
MAX_GAP_SECONDS = 60  # 相邻 tick 在此间隔内视为连续，超出部分计入缺口时长
MAX_GAP_RATIO = 0.1   # 单时段缺口时长占比超过此值则异常

# 连续竞价，秒；左闭右开
_SESSIONS: tuple[tuple[int, int], ...] = (
    (9 * 3600 + 30 * 60, 11 * 3600 + 30 * 60),
    (13 * 3600, 15 * 3600),
)

_SESSION_LABELS = ("上午", "下午")
_MAX_RANGES = 12


@dataclass
class SessionTickReport:
    label: str
    tick_count: int
    session_seconds: int
    gap_excess_seconds: int
    gap_ratio: float
    first: str = ""
    last: str = ""
    gaps: list[tuple[str, str, int]] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return self.tick_count > 0 and self.gap_ratio <= MAX_GAP_RATIO


@dataclass
class TickReport:
    rows: int
    bad_time: int
    extra_out: int
    sessions: list[SessionTickReport] = field(default_factory=list)

    @property
    def complete(self) -> bool:
        return (
            self.rows > 0
            and self.bad_time == 0
            and all(item.ok for item in self.sessions)
        )


def parse_day(text: str) -> int:
    digits = text.strip().replace("-", "").replace("/", "")
    if len(digits) != 8 or not digits.isdigit():
        raise ValueError(f"invalid day: {text}")
    return int(digits)


def _code_list_from_assign_value(node: ast.expr) -> list[str]:
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
        if node.func.id != "get_prefixes_stock_codes":
            raise ValueError(f"unsupported CODE_LIST call: {node.func.id}")
        if len(node.args) != 1:
            raise ValueError("CODE_LIST: get_prefixes_stock_codes(...) needs one literal set arg")
        prefixes = ast.literal_eval(node.args[0])
        if not isinstance(prefixes, set):
            raise TypeError("CODE_LIST prefixes must be a set literal")
        none_st = False
        for kw in node.keywords:
            if kw.arg != "none_st":
                raise ValueError(f"unsupported keyword in CODE_LIST call: {kw.arg}")
            none_st = bool(ast.literal_eval(kw.value))
        from tools.utils_cache import get_prefixes_stock_codes

        return [str(code) for code in get_prefixes_stock_codes(prefixes, none_st=none_st)]
    raw = ast.literal_eval(node)
    if not isinstance(raw, list):
        raise TypeError("CODE_LIST is not a list")
    return [str(code) for code in raw]


def load_demo_codes() -> list[str]:
    path = _PROJECT_ROOT / "tick_manager_demo.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    for node in tree.body:
        if not isinstance(node, ast.Assign):
            continue
        for target in node.targets:
            if isinstance(target, ast.Name) and target.id == "CODE_LIST":
                return _code_list_from_assign_value(node.value)
    raise ValueError(f"CODE_LIST not found in {path}")


def check_frame(frame: pd.DataFrame, max_gap: int = MAX_GAP_SECONDS) -> tuple[str | None, TickReport | None]:
    if frame.empty:
        return "空文件", None
    if "time" not in frame.columns:
        return "缺少列: time", None

    seconds_list: list[int] = []
    bad_time = 0
    extra_out = 0
    for value in frame["time"]:
        hms = _normalize_hms(value)
        if hms is None:
            bad_time += 1
            continue
        sec = _hms_to_seconds(hms)
        if sec is None:
            bad_time += 1
            continue
        if _in_session(sec):
            seconds_list.append(sec)
        else:
            extra_out += 1

    if bad_time:
        return f"坏行 time={bad_time}", None

    sessions: list[SessionTickReport] = []
    for label, (open_s, close_s) in zip(_SESSION_LABELS, _SESSIONS, strict=True):
        session_len = close_s - open_s
        segment = sorted(sec for sec in seconds_list if open_s <= sec < close_s)
        gaps, excess, ratio = _session_gap_stats(segment, session_len, max_gap)
        sessions.append(
            SessionTickReport(
                label=label,
                tick_count=len(segment),
                session_seconds=session_len,
                gap_excess_seconds=excess,
                gap_ratio=ratio,
                first=_fmt_hms(segment[0]) if segment else "",
                last=_fmt_hms(segment[-1]) if segment else "",
                gaps=gaps,
            )
        )

    report = TickReport(
        rows=len(frame),
        bad_time=0,
        extra_out=extra_out,
        sessions=sessions,
    )
    return None, report


def _session_gap_stats(
    ordered_sec: list[int],
    session_len: int,
    max_gap: int,
) -> tuple[list[tuple[str, str, int]], int, float]:
    if len(ordered_sec) < 2 or session_len <= 0:
        return [], 0, 0.0
    gaps: list[tuple[str, str, int]] = []
    excess = 0
    for prev, cur in zip(ordered_sec, ordered_sec[1:], strict=False):
        delta = cur - prev
        if delta > max_gap:
            gaps.append((_fmt_hms(prev), _fmt_hms(cur), delta))
            excess += delta - max_gap
    ratio = excess / session_len
    return gaps, excess, ratio


def main(day: int = DAY) -> int:
    root = _PROJECT_ROOT / DEFAULT_TICK_HISTORY_DIR
    day_dir = root / str(day)
    print(f"day={day}  dir={day_dir}")
    print(
        f"gap_rule=间隔>{MAX_GAP_SECONDS}s 计超额  "
        f"占比>{MAX_GAP_RATIO:.0%}/时段为异常"
    )

    if not day_dir.is_dir():
        print("日期目录不存在")
        return 1

    paths = sorted(path for path in day_dir.glob("*.parquet") if path.is_file())
    on_disk = {path.stem: path for path in paths}

    problems = 0
    ok_count = 0

    expected_codes: list[str] = []
    if CHECK_DEMO_CODES:
        try:
            expected_codes = load_demo_codes()
        except (OSError, SyntaxError, TypeError, ValueError) as exc:
            print(f"检查目标=?  异常  demo CODE_LIST  {exc}")
            problems += 1
        else:
            print(f"检查目标={len(expected_codes)}  demo CODE_LIST")
    else:
        print(f"检查目标={len(on_disk)}  目录内 code")

    print(f"parquet={len(paths)}")

    if expected_codes:
        for code in expected_codes:
            if code not in on_disk:
                print(f"无文件  {code}")
                problems += 1

    for code in sorted(on_disk):
        path = on_disk[code]
        try:
            frame = pd.read_parquet(path)
        except Exception as exc:
            print(f"异常  {code}  读取失败: {exc}")
            problems += 1
            continue

        error, report = check_frame(frame)
        if error is not None:
            print(f"异常  {code}  {error}")
            problems += 1
            continue
        assert report is not None

        if report.complete:
            ok_count += 1
            continue

        print(_summary_line(code, report))
        _print_details(report)
        problems += 1

    extra_codes = sorted(set(on_disk) - set(expected_codes)) if expected_codes else []
    print(
        f"---- 完整={ok_count}  问题={problems}"
        + (f"  目录多出={len(extra_codes)}" if extra_codes else "")
    )
    return 1 if problems else 0


def _summary_line(code: str, report: TickReport) -> str:
    status = "缺失"
    ratio_parts = [
        f"{item.label}{item.gap_ratio:.2%}" for item in report.sessions if item.tick_count > 0
    ]
    ratio_part = f"  缺口占比={' '.join(ratio_parts)}" if ratio_parts else ""
    empty = [item.label for item in report.sessions if item.tick_count == 0]
    empty_part = f"  无数据={','.join(empty)}" if empty else ""
    outside = f"  时段外行={report.extra_out}" if report.extra_out else ""
    span_parts = []
    for item in report.sessions:
        if item.first:
            span_parts.append(f"{item.label}{item.first}-{item.last}")
    span = f"  {' '.join(span_parts)}" if span_parts else ""
    return f"{status}  {code}  rows={report.rows}{ratio_part}{empty_part}{outside}{span}"


def _print_details(report: TickReport) -> None:
    for item in report.sessions:
        if item.tick_count == 0:
            print(f"       {item.label} 时段内无 tick")
            continue
        if not item.ok and item.gaps:
            print(
                f"       {item.label} 占比={item.gap_ratio:.2%}"
                f"  超额={item.gap_excess_seconds}s/{item.session_seconds}s"
                f"  大间隔{len(item.gaps)}: {_compress_gaps(item.gaps)}"
            )
        elif not item.ok:
            print(
                f"       {item.label} 占比={item.gap_ratio:.2%}"
                f"  超额={item.gap_excess_seconds}s/{item.session_seconds}s"
            )


def _compress_gaps(gaps: list[tuple[str, str, int]]) -> str:
    if not gaps:
        return ""
    parts = [f"{start}..{end} ({delta}s)" for start, end, delta in gaps[:_MAX_RANGES]]
    hidden = len(gaps) - len(parts)
    if hidden > 0:
        parts.append(f"... +{hidden}")
    return ", ".join(parts)


def _in_session(seconds: int) -> bool:
    return any(open_s <= seconds < close_s for open_s, close_s in _SESSIONS)


def _normalize_hms(value: object) -> str | None:
    if _is_missing(value):
        return None
    if hasattr(value, "strftime"):
        try:
            return value.strftime("%H:%M:%S")
        except (ValueError, OSError):
            return None
    text = str(value).strip()
    if not text or text.lower() in {"nat", "nan", "none"}:
        return None
    if " " in text:
        text = text.split()[-1]
    parts = text.split(":")
    if len(parts) == 2:
        parts.append("0")
    if len(parts) != 3:
        return None
    try:
        hour, minute, second = (int(float(part)) for part in parts)
    except ValueError:
        return None
    if not (0 <= hour <= 23 and 0 <= minute <= 59 and 0 <= second <= 59):
        return None
    return f"{hour:02d}:{minute:02d}:{second:02d}"


def _is_missing(value: object) -> bool:
    if value is None:
        return True
    try:
        return bool(pd.isna(value))
    except (TypeError, ValueError):
        return False


def _hms_to_seconds(hms: str) -> int | None:
    parts = hms.split(":")
    if len(parts) != 3:
        return None
    try:
        hour, minute, second = (int(part) for part in parts)
    except ValueError:
        return None
    return hour * 3600 + minute * 60 + second


def _fmt_hms(seconds: int) -> str:
    hour, rem = divmod(seconds, 3600)
    minute, second = divmod(rem, 60)
    return f"{hour:02d}:{minute:02d}:{second:02d}"


if __name__ == "__main__":
    chosen = DAY
    if len(sys.argv) > 1:
        try:
            chosen = parse_day(sys.argv[1])
        except ValueError as exc:
            print(exc)
            raise SystemExit(2) from exc
    raise SystemExit(main(chosen))