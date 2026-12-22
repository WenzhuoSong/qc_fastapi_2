"""Citation check for analyst notes (user's decision 2026-12-22, after a hand-changed scenario input became a sell
line for DE: "不要假设，不确定就去搜索").

In a note's decision sections (DECISION per format) every material number stands in a clause (split at 。；; and
line ends) that carries one of four tags:
- `[数据:<file>]` — a data file under journal/data/ that contains the number;
- `[来源:S<n>]` — a source registered with `scout.jobs.analyst_source` whose status is verified and whose quote
  contains the number;
- `[推算:<how> ← 数据:<file>, 来源:S<n>]` — computed; every reference after ← must itself be valid;
- `[假设:<value>，默认:<value>]` — an input the analyst changed; its clause may not carry an action (买入 / 卖出 /
  触发 / 止盈 / 按方案 / 待执行) unless it says 需复核.
A material number has a decimal point, a %, a $, or three or more digits; dates, times, ids (F012, H-ULTA-1, S3,
Q3, FY27, 8-K) and the user's rule constants inside a rule clause (止损 / 回落 / 上限 / 卫星 / 核心 / 过滤) are not.
A 待确认 in a decision section says what was searched. Other sections get the same check as a warning.
"""
from __future__ import annotations

import json
import re
from functools import lru_cache
from pathlib import Path

DECISION = {
    "A": ["开盘待办", "要盯的价位"],
    "B": ["规则与订单状态"],
    "C": ["下个交易日待办", "对持仓的影响"],
    "D": ["判断", "对持仓 / 计划的影响"],
    "E": ["最值得先查的一项"],
    "F": ["判断与观察期限", "估值与市场预期"],
    "G": ["判定", "检查表", "仓位与止损", "机会本身"],
    "H": ["执行"],
}
TAG = re.compile(r"\[(数据|来源|推算|假设)[:：]([^\]]*)\]")
ACTION = re.compile(r"买入|卖出|触发|止盈|按方案|待执行")
RULE_CLAUSE = re.compile(r"止损|回落|上限|卫星|核心|过滤|10 ?个月")
RULE_CONSTANTS = {20.0, 80.0, 25.0, 75.0, 10.0}
SEARCHED = re.compile(r"已查|查了|已搜索|搜索了|已核对|核对了|查过")
NOISE = [
    r"[\w./-]+_\d{4}-\d{2}-\d{2}_[\w.-]+\.(?:json|csv|md)\b",
    r"\b\d{8}-\d{6}-[a-f0-9]{4}\b",
    r"\d{4}-\d{2}-\d{2}(?:[ T]\d{1,2}:\d{2}(?::\d{2})?)?",      # dates and timestamps
    r"\b\d{1,2}:\d{2}\b",                                       # times
    r"\b\d{1,2}-\d{1,2}\b",                                     # MM-DD
    r"\b(?:F|H|S|Q|FY|W)-?[A-Z]*-?\d+\b",                       # ids: F012, H-ULTA-1, S3, Q3, FY27
    r"\b8-K\s*(?:item\s*)?\d\.\d{2}\b", r"\bitem\s*\d\.\d{2}\b",  # 8-K items before form types
    r"\b\d{1,2}-[KQ]\b", r"\b(?:10|20)-F\b",                    # form types
    r"\b(?:19|20)\d{2}\b(?![.\d%])",                            # bare years
    r"\d+\s*/\s*\d+\s*通过",
    r"`[^`]*`",                                                 # code / commands
    r"https?://\S+",
]
NUM = re.compile(r"(\$\s*)?([-+−]?\d{1,3}(?:,\d{3})+(?:\.\d+)?|[-+−]?\d+(?:\.\d+)?)\s*(%|个百分点|bp)?")


def clauses(text: str) -> list[str]:
    return [c.strip() for c in re.split(r"[。；;\n]", text) if c.strip()]


def material(clause: str, *, signed=False) -> list[tuple[float, int, bool]]:
    """(value, decimals, is_percent) of each material number outside tags and noise."""
    s = TAG.sub(" ", clause)
    for pat in NOISE:
        s = re.sub(pat, " ", s, flags=re.I)
    rule = bool(RULE_CLAUSE.search(clause))
    out = []
    for m in NUM.finditer(s):
        dollar, raw, unit = m.group(1), m.group(2), m.group(3)
        digits = raw.replace(",", "").replace("−", "-").lstrip("+")
        try:
            v = float(digits)
        except ValueError:
            continue
        dec = len(digits.split(".")[1]) if "." in digits else 0
        pct = unit in ("%", "个百分点")
        if not (dec or pct or dollar or len(digits.lstrip("-").split(".")[0]) >= 3):
            continue
        if pct and rule and abs(v) in RULE_CONSTANTS and not dec:
            continue
        out.append((v if signed else abs(v), dec, pct))
    return out


def numbers_in(text: str) -> list[float]:
    vals = []
    for m in re.finditer(r"-?\d{1,3}(?:,\d{3})+(?:\.\d+)?|-?\d+(?:\.\d+)?(?:[eE][-+]?\d+)?", text):
        try:
            vals.append(abs(float(m.group(0).replace(",", ""))))
        except ValueError:
            pass
    return vals


@lru_cache(maxsize=64)
def file_numbers(path: str, mtime: float) -> tuple[float, ...]:
    return tuple(sorted(set(numbers_in(Path(path).read_text(encoding="utf-8", errors="ignore")))))


def found(v: float, dec: int, pct: bool, pool) -> bool:
    tol = 0.5 * 10 ** -dec + 1e-9
    for f in pool:
        if abs(f - v) <= tol or (pct and abs(f * 100 - v) <= tol):
            return True
    return False


def custom_scenario_numbers(p: Path) -> frozenset:
    """A valuation pack run with analyst-chosen scenarios (`--scenario`, source 自定义) backs none of its scenario
    numbers: they are the analyst's inputs and must be written as [假设:…，默认:…] (2026-12-21: DE's bull 532 came
    from a hand-set 13.6 % margin while the tool's default was 16.6 %)."""
    if not p.name.startswith("valuation_"):
        return frozenset()
    js = p.with_suffix(".json")
    try:
        sc = json.loads(js.read_text(encoding="utf-8")).get("scenarios") or {}
    except (OSError, ValueError):
        return frozenset()
    if not str(sc.get("source", "")).startswith("自定义"):
        return frozenset()
    vals = set()
    for k in ("bear", "base", "bull"):
        vals |= {abs(float(v)) for v in (sc.get(k) or {}).values() if isinstance(v, (int, float))}
        vals |= {abs(float(v)) for v in ((sc.get("inputs") or {}).get(k) or {}).values() if isinstance(v, (int, float))}
    grid = sc.get("grid") or {}
    for row in grid.get("values") or []:
        vals |= {abs(float(v)) for v in row if isinstance(v, (int, float))}
    rounded = set()
    for v in vals:                                   # the md shows them rounded
        rounded |= {v, round(v), round(v, 1), round(v, 2), round(v * 100, 1), round(v * 100)}
    return frozenset(rounded)


def resolve(name: str) -> Path | None:
    name = name.strip().strip("`")
    for p in (Path(name), Path("journal") / name, Path("journal/data") / name):
        if p.is_file() and p.resolve().is_relative_to(Path("journal/data").resolve()) and p.suffix in {".json", ".csv", ".md"}:
            return p
    return None


def check_ref(kind: str, ref: str, sources: dict) -> tuple[bool, str, tuple[float, ...]]:
    """(valid, why not, the numbers it can back)."""
    ref = ref.strip()
    if kind == "数据":
        p = resolve(ref)
        if not p:
            return False, f"数据文件不存在或不在 journal/data 内：{ref}", ()
        nums = file_numbers(str(p), p.stat().st_mtime)
        custom = custom_scenario_numbers(p)
        return True, "", tuple(n for n in nums if n not in custom) if custom else nums
    if kind == "来源":
        s = sources.get(ref)
        if not s:
            return False, f"来源 {ref} 未登记（analyst_source add）", ()
        if s.get("status") != "verified":
            return False, f"来源 {ref} 状态 {s.get('status')}，不能撑决策数字", ()
        return True, "", tuple(numbers_in(s.get("quote", "")))
    return False, f"未知标签 {kind}", ()


def calculate(expression: str, pool) -> float:
    """Bounded arithmetic only. Constants 1 and 100 support return and percentage conversions."""
    import ast
    import math
    import operator
    if len(expression) > 160:
        raise ValueError
    ops = {ast.Add: operator.add, ast.Sub: operator.sub, ast.Mult: operator.mul, ast.Div: operator.truediv}

    def rounded(n: float) -> bool:
        """An input as the note shows it (733.31 for 733.3077…): decimals and at least four significant digits, so a
        short number cannot match by chance."""
        whole, _, dec = repr(n).partition(".")
        return dec not in ("", "0") and len((whole + dec).lstrip("0")) >= 4 and \
            any(abs(n - v) <= .5 * 10 ** -len(dec) + 1e-9 for v in pool)

    def visit(node):
        if isinstance(node, ast.Constant) and type(node.value) in (float, int):
            n = float(node.value)
            if math.isfinite(n) and (n in (0, 1, 100) or any(math.isclose(n, v, abs_tol=1e-8) for v in pool)
                                     or rounded(n)):
                return n
        if isinstance(node, ast.UnaryOp) and isinstance(node.op, (ast.UAdd, ast.USub)):
            return visit(node.operand) * (-1 if isinstance(node.op, ast.USub) else 1)
        if isinstance(node, ast.BinOp) and type(node.op) in ops:
            return ops[type(node.op)](visit(node.left), visit(node.right))
        raise ValueError

    value = visit(ast.parse(expression.replace("−", "-").replace("×", "*").replace("÷", "/"), mode="eval").body)
    if not math.isfinite(value):
        raise ValueError
    return value


def check_clause(clause: str, sources: dict) -> str | None:
    """None when the clause is fine, else why."""
    nums = material(clause)
    tags = TAG.findall(clause)
    if tags and any(k == "假设" for k, _ in tags) and ACTION.search(TAG.sub("", clause)) and "需复核" not in clause:
        return "含假设的句子不能给出动作（只能写需复核）"
    if not nums:
        return None
    if not tags:
        return "数字没有出处标签"
    pool: list[float] = []
    computed = assumed = False
    for kind, body in tags:
        if kind in ("数据", "来源"):
            ok, why, vals = check_ref(kind, body, sources)
            if not ok:
                return why
            pool += vals
        elif kind == "推算":
            refs = re.findall(r"(数据|来源)[:：]\s*([^,，;；\]]+)", body.split("←", 1)[1]) if "←" in body else []
            if not refs:
                return "推算要写输入出处：[推算:公式 ← 数据:文件, 来源:S<n>]"
            for k, r in refs:
                ok, why, vals = check_ref(k, r, sources)
                if not ok:
                    return why
                pool += vals
            computed = True
        elif kind == "假设":
            assumed = True
    if assumed:
        if computed:
            return "推算和假设须分句说明"
        return None
    if computed:
        formulas = [v.split("←", 1)[0].strip() for k, v in tags if k == "推算"]
        try:
            for expression in formulas:
                value = calculate(expression, tuple(pool))
                signed = material(clause, signed=True)
                if not any(abs((value * 100 if pct else value) - v) <= .5 * 10 ** -d + 1e-9
                           for v, d, pct in signed):
                    return "推算结果与展示值或正负号不符"
                pool.append(abs(value))
        except (ValueError, SyntaxError, ArithmeticError, RecursionError):
            return "推算须用有出处的数值和加减乘除，复杂推算请引用工具结果"
    missing = [v for v, d, p in nums if not found(v, d, p, pool)]
    if missing:
        shown = "、".join(f"{v:g}" for v in missing[:3])
        return f"{shown} 在所引数据 / 来源里找不到（数字要和出处一致，换算的用 [推算:…]）"
    return None


def check_block(text: str, sources: dict) -> list[str]:
    bad = []
    for c in clauses(text):
        if "skill 核对" in c or c.startswith("|---"):
            continue
        why = check_clause(c, sources)
        if why:
            bad.append(f"「{c[:60]}」：{why}")
        if "待确认" in c and "不再是待确认" not in c and not SEARCHED.search(c):
            bad.append(f"「{c[:60]}」：待确认要写明查过什么（已查 / 已搜索 …）")
    return bad


def sources_index() -> dict:
    from scout.jobs import analyst_source

    return analyst_source.by_id()
