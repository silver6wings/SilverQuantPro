"""
盘后检查 kline_manager_demo 某日 parquet 是否缺 bar。

用法：改下面 DAY，然后
    PYTHONPATH=. python toolbox/check_kline_parquet.py

也可直接传日期（覆盖 DAY）：
    PYTHONPATH=. python toolbox/check_kline_parquet.py 20260904

扫描 _cache/kline_history/{day}/{code}.parquet。
parquet 的 time 是 bar 起点（HH:MM:SS）。连续竞价按 period 对齐：
上午 [09:30, 11:30)、下午 [13:00, 15:00)。午休不算缺失。
CHECK_DEMO_CODES 为 True 时，kline_manager_demo.CODE_LIST 里没有文件的 code 也算缺失。
"""
from __future__ import annotations

import ast
import sys
from dataclasses import dataclass, field
from pathlib import Path

import pandas as pd

from framework.real_time.kline_manager import DEFAULT_KLINE_HISTORY_DIR

_PROJECT_ROOT = Path(__file__).resolve().parent.parent

DAY = 20261201
# True：demo 订阅了但该日没有 parquet，记为缺失
CHECK_DEMO_CODES = True

# 连续竞价，秒；左闭右开，bar 起点落在区间内且 start+period <= 右端
_SESSIONS: tuple[tuple[int, int], ...] = (
    (9 * 3600 + 30 * 60, 11 * 3600 + 30 * 60),
    (13 * 3600, 15 * 3600),
)

_PERIOD_NAME: dict[int, str] = {
    60: "min1",
    180: "min3",
    300: "min5",
    600: "min10",
    900: "min15",
    1800: "min30",
    3600: "min60",
    7200: "min120",
}

_MAX_RANGES = 12


@dataclass
class PeriodReport:
    period: int
    rows: int
    unique: int
    expected: int
    duplicates: int
    first: str = ""
    last: str = ""
    missing: list[str] = field(default_factory=list)
    extra_in: list[str] = field(default_factory=list)
    extra_out: list[str] = field(default_factory=list)

    @property
    def covered(self) -> int:
        return self.expected - len(self.missing)

    @property
    def grid_ok(self) -> bool:
        """连续竞价网格齐、时段内没有对不齐的 bar、没有重复行。时段外 bar 另计。"""
        return self.expected > 0 and not self.missing and not self.extra_in and self.duplicates == 0


def parse_day(text: str) -> int:
    digits = text.strip().replace("-", "").replace("/", "")
    if len(digits) != 8 or not digits.isdigit():
        raise ValueError(f"invalid day: {text}")
    return int(digits)


def _code_list_from_assign_value(node: ast.expr) -> list[str]:
    """从 CODE_LIST = ... 右侧 AST 得到 code 列表（字面量或 demo 里的 get_prefixes_stock_codes）。"""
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
    path = _PROJECT_ROOT / "kline_manager_demo.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    for node in tree.body:
        if not isinstance(node, ast.Assign):
            continue
        for target in node.targets:
            if isinstance(target, ast.Name) and target.id == "CODE_LIST":
                return _code_list_from_assign_value(node.value)
    raise ValueError(f"CODE_LIST not found in {path}")


def expected_bar_starts(period: int) -> list[str]:
    """该 period 在连续竞价里应有的 bar 起点。只保留能完整落在时段内的 bar。"""
    if period <= 0:
        return []
    starts: list[str] = []
    for open_s, close_s in _SESSIONS:
        cursor = open_s
        while cursor + period <= close_s:
            starts.append(_fmt_hms(cursor))
            cursor += period
    return starts


def check_frame(frame: pd.DataFrame) -> tuple[str | None, list[PeriodReport]]:
    """返回 (错误说明, 各 period 报告)。错误说明非空时报告列表为空。"""
    if frame.empty:
        return "空文件", []
    missing_cols = [name for name in ("time", "period") if name not in frame.columns]
    if missing_cols:
        return f"缺少列: {', '.join(missing_cols)}", []

    work = frame.loc[:, ["time", "period"]].copy()
    work["time"] = [_normalize_hms(value) for value in work["time"]]
    periods = [_as_period(value) for value in work["period"]]
    work["period"] = periods

    bad_time = int(work["time"].isna().sum())
    bad_period = sum(item is None for item in periods)
    if bad_time or bad_period:
        return f"坏行 time={bad_time} period={bad_period}", []

    reports: list[PeriodReport] = []
    for period, group in work.groupby("period", sort=True):
        reports.append(_check_period(int(period), group["time"].astype(str).tolist()))
    return None, reports


def main(day: int = DAY) -> int:
    root = _PROJECT_ROOT / DEFAULT_KLINE_HISTORY_DIR
    day_dir = root / str(day)
    print(f"day={day}  dir={day_dir}")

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

        error, reports = check_frame(frame)
        if error is not None:
            print(f"异常  {code}  {error}")
            problems += 1
            continue

        for report in reports:
            line = _summary_line(code, report)
            if report.grid_ok:
                ok_count += 1
                if report.extra_out:
                    print(line)
                    _print_details(report)
                continue
            print(line)
            _print_details(report)
            problems += 1

    extra_codes = sorted(set(on_disk) - set(expected_codes)) if expected_codes else []
    print(
        f"---- 完整={ok_count}  问题={problems}"
        + (f"  目录多出={len(extra_codes)}" if extra_codes else "")
    )
    return 1 if problems else 0


def _check_period(period: int, times: list[str]) -> PeriodReport:
    expected = expected_bar_starts(period)
    expected_set = set(expected)
    dup = len(times) - len(set(times))
    unique = set(times)
    ordered = sorted(unique)
    missing = [item for item in expected if item not in unique]
    extra = [item for item in ordered if item not in expected_set]
    extra_in = [item for item in extra if _in_session(item)]
    extra_out = [item for item in extra if item not in set(extra_in)]
    return PeriodReport(
        period=period,
        rows=len(times),
        unique=len(unique),
        expected=len(expected),
        duplicates=dup,
        first=ordered[0] if ordered else "",
        last=ordered[-1] if ordered else "",
        missing=missing,
        extra_in=extra_in,
        extra_out=extra_out,
    )


def _in_session(hms: str) -> bool:
    seconds = _hms_to_seconds(hms)
    if seconds is None:
        return False
    return any(open_s <= seconds < close_s for open_s, close_s in _SESSIONS)


def _summary_line(code: str, report: PeriodReport) -> str:
    label = _PERIOD_NAME.get(report.period, str(report.period))
    if report.grid_ok:
        status = "完整"
    elif report.missing or report.extra_in or report.expected == 0:
        status = "缺失"
    else:
        status = "重复"
    span = f"  {report.first}-{report.last}" if report.first else ""
    dup = f"  重复行={report.duplicates}" if report.duplicates else ""
    outside = f"  时段外={len(report.extra_out)}" if report.extra_out else ""
    return (
        f"{status}  {code}  {label}/{report.period}s"
        f"  {report.covered}/{report.expected}{span}{dup}{outside}"
    )


def _print_details(report: PeriodReport) -> None:
    step = report.period if report.period > 0 else 60
    if report.missing:
        print(f"       缺 {len(report.missing)}: {_compress(report.missing, step)}")
    if report.extra_in:
        print(f"       未对齐 {len(report.extra_in)}: {_compress(report.extra_in, step)}")
    if report.extra_out:
        print(f"       时段外 {len(report.extra_out)}: {_compress(report.extra_out, step)}")
    if report.expected == 0:
        print("         period 无法对齐到连续竞价时段")


def _compress(times: list[str], step: int) -> str:
    if not times:
        return ""
    ordered = sorted(times)
    ranges: list[tuple[str, str, int]] = []
    start = prev = ordered[0]
    count = 1
    prev_s = _hms_to_seconds(prev)
    for item in ordered[1:]:
        cur_s = _hms_to_seconds(item)
        if prev_s is not None and cur_s is not None and cur_s - prev_s == step:
            prev = item
            prev_s = cur_s
            count += 1
            continue
        ranges.append((start, prev, count))
        start = prev = item
        prev_s = cur_s
        count = 1
    ranges.append((start, prev, count))

    shown = ranges[:_MAX_RANGES]
    parts = [_format_range(item) for item in shown]
    hidden = len(ranges) - len(shown)
    if hidden > 0:
        parts.append(f"... +{hidden} ranges")
    return ", ".join(parts)


def _format_range(item: tuple[str, str, int]) -> str:
    start, end, count = item
    if count == 1:
        return start
    return f"{start}..{end} ({count})"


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


def _as_period(value: object) -> int | None:
    if _is_missing(value):
        return None
    try:
        period = int(value)
    except (TypeError, ValueError):
        return None
    if period <= 0:
        return None
    return period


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
