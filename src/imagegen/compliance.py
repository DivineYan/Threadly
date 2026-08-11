"""合规规则查询(F2.4). 查 SensitiveKeyword/SensitiveRegexRule, 命中即 blocked(决策⑥)."""

from __future__ import annotations

import re
from typing import Sequence

from src.database.models import SensitiveKeyword, SensitiveRegexRule


async def check_text(text: str) -> list[dict]:
    """对文本跑敏感词 + 正则. 返回命中列表 [{type, matched, category, level}].
    命中即 blocked(决策⑥不分级). 空列表 = 放行.
    匹配用小写归一(M2 简化: 全文子串包含)."""
    if not text:
        return []
    text_lower = text.lower()
    hits: list[dict] = []

    # 敏感词(子串匹配, 小写)
    kws: Sequence[SensitiveKeyword] = await (
        SensitiveKeyword.select().where(
            SensitiveKeyword.is_active == True  # noqa: E712
        ).aio_execute()
    )
    for kw in kws:
        needle = (kw.word_normalized or kw.word).lower()
        if needle and needle in text_lower:
            hits.append({"type": "keyword", "matched": kw.word, "category": kw.category, "level": kw.level})

    # 正则规则
    rules: Sequence[SensitiveRegexRule] = await (
        SensitiveRegexRule.select().where(
            SensitiveRegexRule.is_active == True  # noqa: E712
        ).aio_execute()
    )
    for r in rules:
        try:
            if re.search(r.pattern, text, re.IGNORECASE):
                hits.append({"type": "regex", "matched": r.rule_name, "category": r.category, "level": r.level})
        except re.error:
            continue  # 非法正则跳过
    return hits


__all__ = ["check_text"]
