"""域名反转、前缀区间、主表 MD5 分片路由(纯函数)。

关键事实(实测验证,见 README):
- 分片内物理排序键是 rev_domain = 反转域名(`www.google.com` -> `moc.elgoog.www`);
- 主表分片号 = md5(rev_domain 前两段) 的首字节,共 256 个分片;
- 过滤必须用 rev_domain(等值或前缀区间)才能触发行组裁剪。
"""

from __future__ import annotations

import hashlib

MAX_DOMAIN_LEN = 253


class DomainValidationError(ValueError):
    """域名不合法(端点应映射为 422)。"""


def normalize_domain(domain: str) -> str:
    """规范化:去首尾空白、转小写、剥尾部 `.`;并做基本校验。"""
    if not isinstance(domain, str):
        raise DomainValidationError("domain 必须是字符串")
    d = domain.strip().lower().rstrip(".")
    if not d:
        raise DomainValidationError("域名不能为空")
    if len(d) > MAX_DOMAIN_LEN:
        raise DomainValidationError(f"域名超长(>{MAX_DOMAIN_LEN})")
    if any(not label for label in d.split(".")):
        raise DomainValidationError("域名包含空标签")
    return d


def rev_domain(domain: str) -> str:
    """反转域名(整串字符反转,与数据集的 DuckDB reverse(domain) 完全一致)。

    - `www.google.com` -> `moc.elgoog.www`
    - IP 同理:`101.200.146.0` -> `0.641.002.101`
    - IPv6(数据集中为零填充规范化形式)同样整串反转
    """
    d = normalize_domain(domain)
    return d[::-1]


def rev_root_of_rev(rev: str) -> str:
    """反转域名的前两段:`moc.elgoog.www` -> `moc.elgoog`(单标签则原样)。"""
    parts = rev.split(".")
    return ".".join(parts[:2])


def rev_root(domain: str) -> str:
    """域名的反转两级根:`www.google.com` -> `moc.elgoog`。"""
    return rev_root_of_rev(rev_domain(domain))


def md5_shard(rev_root_str: str) -> int:
    """主表分片号 = md5(rev_root) 首字节(0-255)。

    已验证的固定对:
    - md5('moc.elgoog')[0] = 185  (www.google.com -> shard-185,313 行全部在该分片)
    - md5('0.641')[0]     = 0    (101.200.146.0 -> shard-000,4 行全部在该分片)
    """
    return hashlib.md5(rev_root_str.encode("utf-8")).digest()[0]


def prefix_range(rev_root_str: str) -> tuple[str, str]:
    """子域前缀区间(闭开):`moc.elgoog` -> (`moc.elgoog.`, `moc.elgoog/`)。

    SQL 用 `rev_domain >= lower AND rev_domain < upper` 做前缀裁剪。
    """
    lower = rev_root_str + "."
    upper = lower[:-1] + chr(ord(lower[-1]) + 1)
    return lower, upper
