"""标的名称归一化（禁止别名与模糊匹配）。"""

DELIMITED_SUFFIXES = (
    "-USD.P",
    "_USD.P",
    "-PERP",
    "_PERP",
    "-USDC",
    "_USDC",
    "/USDC",
    "-USD",
    "_USD",
    "/USD",
)


def norm_base(sym: str) -> str:
    """
    安全归一化标的名称：
    - 取 ':' 右侧并 strip().upper()（兼容 io:TSLA -> TSLA）
    - 仅剥离带明确分隔符的计价/永续后缀，最长优先，只剥一次
    - 必要时剥离独立 '.P' 后缀
    - 严禁剥离裸 'USD'（保证 NZDUSD / HYUNDAIUSD 不被误剥）
    - 严禁别名合并（SPCX != SPACEX，SKHY != SKHYNIX）
    """
    s = sym.split(":")[-1].strip().upper()
    for suffix in DELIMITED_SUFFIXES:
        if s.endswith(suffix) and len(s) > len(suffix):
            return s[: -len(suffix)]
    if s.endswith(".P") and len(s) > 2:
        return s[:-2]
    return s