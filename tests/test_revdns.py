"""revdns 纯函数单元测试:反转、rev_root、MD5 路由(实测已知对)、前缀区间、输入校验。"""

import pytest

from app import revdns


class TestNormalize:
    def test_lowercase_and_trailing_dot(self):
        assert revdns.normalize_domain("WWW.Google.COM.") == "www.google.com"

    def test_empty(self):
        with pytest.raises(revdns.DomainValidationError):
            revdns.normalize_domain("")

    def test_too_long(self):
        with pytest.raises(revdns.DomainValidationError):
            revdns.normalize_domain("a" * 300 + ".com")

    def test_empty_label(self):
        with pytest.raises(revdns.DomainValidationError):
            revdns.normalize_domain("www..com")

    def test_not_string(self):
        with pytest.raises(revdns.DomainValidationError):
            revdns.normalize_domain(None)  # type: ignore[arg-type]


class TestReverse:
    def test_domain(self):
        assert revdns.rev_domain("www.google.com") == "moc.elgoog.www"

    def test_apex(self):
        assert revdns.rev_domain("google.com") == "moc.elgoog"

    def test_linux_do(self):
        assert revdns.rev_domain("linux.do") == "od.xunil"

    def test_ipv4(self):
        assert revdns.rev_domain("101.200.146.0") == "0.641.002.101"

    def test_ipv6_whole_string_reverse(self):
        # IPv6 无 '.':整串字符反转(数据集中 IPv6 以零填充规范化形式存储,反转同规则)
        assert revdns.rev_domain("2001:db8::1") == "1::8bd:1002"

    def test_wildcard(self):
        assert revdns.rev_domain("*.example.com") == "moc.elpmaxe.*"


class TestRevRoot:
    def test_multi_label(self):
        assert revdns.rev_root("www.google.com") == "moc.elgoog"

    def test_apex(self):
        assert revdns.rev_root("google.com") == "moc.elgoog"

    def test_ipv4(self):
        assert revdns.rev_root("101.200.146.0") == "0.641"

    def test_single_label(self):
        assert revdns.rev_root("localhost") == "tsohlacol"


class TestMd5Shard:
    # 实测验证的固定对(全库行数全部落在该分片)
    def test_google(self):
        assert revdns.md5_shard("moc.elgoog") == 185  # www.google.com -> shard-185(313 行)

    def test_ip_domain(self):
        assert revdns.md5_shard("0.641") == 0  # 101.200.146.0 -> shard-000(4 行)

    def test_end_to_end(self):
        assert revdns.md5_shard(revdns.rev_root("www.google.com")) == 185

    def test_range(self):
        for root in ["moc.elgoog", "od.xunil", "0.641", "tsohlacol"]:
            assert 0 <= revdns.md5_shard(root) <= 255


class TestPrefixRange:
    def test_google(self):
        lower, upper = revdns.prefix_range("moc.elgoog")
        assert lower == "moc.elgoog."
        assert upper == "moc.elgoog/"

    def test_contains_subdomains(self):
        lower, upper = revdns.prefix_range("moc.elgoog")
        for rev in ["moc.elgoog.www", "moc.elgoog.mail", "moc.elgoog.a.b.c"]:
            assert lower <= rev < upper
        # 不包含兄弟根域
        assert not (lower <= "moc.elgoox" < upper)
        assert not (lower <= "moc.elgoogx" < upper)
