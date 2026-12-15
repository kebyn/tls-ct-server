"""SQL 护栏单元测试(纯函数,不触网络)。"""

import pytest

from app.engine import SqlRejected, validate_sql, wrap_limit


ALLOWLIST = {"tls_ct_all", "tls_ct_shard_185", "tls_ct_meta_all", "tls_ct_meta_shard_027"}


def ok(sql):
    cleaned, tables, slow = validate_sql(sql, ALLOWLIST)
    return cleaned, tables, slow


class TestAccept:
    def test_simple_select(self):
        cleaned, tables, slow = ok("SELECT domain FROM tls_ct_shard_185 WHERE rev_domain = 'moc.elgoog.www'")
        assert cleaned.startswith("SELECT")
        assert tables == ["tls_ct_shard_185"]
        assert slow is False

    def test_with_cte(self):
        cleaned, tables, _ = ok(
            "WITH recent AS (SELECT domain, not_after_unix FROM tls_ct_shard_185 "
            "WHERE rev_domain = 'moc.elgoog.www') SELECT domain FROM recent"
        )
        assert cleaned.startswith("WITH")
        assert "recent" in tables  # CTE 别名可引用

    def test_semicolon_inside_comment_accepted(self):
        # 注释里的分号在清洗后消失,单条语句合法
        cleaned, _, _ = ok("SELECT 1 -- 分号; 在注释里")
        assert cleaned == "SELECT 1"

    def test_url_literal_accepted(self):
        # 字面量中的 URL 只是普通字符串比较,无害(真正的威胁 read_parquet 已被关键字封禁)
        cleaned, _, _ = ok("SELECT domain FROM tls_ct_all WHERE aia_ca_issuers = 'https://x/y'")
        assert cleaned

    def test_all_view_with_rev_domain_is_not_flagged_slow(self):
        _, _, slow = ok("SELECT count(*) FROM tls_ct_all WHERE rev_domain = 'moc.elgoog.www'")
        assert slow is False

    def test_all_view_without_rev_domain_is_flagged_slow(self):
        _, _, slow = ok("SELECT count(*) FROM tls_ct_all WHERE issuer_cn = 'YE2'")
        assert slow is True

    def test_string_literals_not_mistaken_for_keywords(self):
        # 'set'/'copy' 出现在字面量中不应触发黑名单
        cleaned, _, _ = ok("SELECT 'set', 'copy', 'install' FROM tls_ct_all WHERE rev_domain LIKE 'moc.%'")
        assert cleaned

    def test_trailing_semicolon_stripped(self):
        cleaned, _, _ = ok("SELECT 42;")
        assert cleaned == "SELECT 42"

    def test_comments_stripped(self):
        cleaned, _, _ = ok("SELECT 42 -- comment\n/* block */ ")
        assert cleaned == "SELECT 42"


class TestReject:
    @pytest.mark.parametrize("sql", [
        "INSERT INTO tls_ct_all VALUES (1)",
        "DELETE FROM tls_ct_all",
        "UPDATE tls_ct_all SET domain='x'",
        "DROP VIEW tls_ct_all",
        "CREATE TABLE t(a int)",
        "COPY (SELECT 1) TO 'out.parquet'",
        "ATTACH 'file.db' AS f",
        "INSTALL httpfs",
        "PRAGMA version",
        "SET threads=1",
        "CALL pragma_version()",
        "SELECT * FROM read_parquet('hf://datasets/x/y.parquet')",
        "SELECT 1; SELECT 2",
        "EXPLAIN SELECT 1",  # 仅允许 SELECT/WITH 开头
        "SELECT 1; SELECT 2 -- trailing comment",
    ])
    def test_rejected(self, sql):
        with pytest.raises(SqlRejected):
            validate_sql(sql, ALLOWLIST)

    def test_unknown_table(self):
        with pytest.raises(SqlRejected, match="白名单"):
            validate_sql("SELECT 1 FROM information_schema.tables", ALLOWLIST)

    def test_cte_name_unknown_table_still_rejected(self):
        # CTE 别名可用,但 FROM 中出现白名单外表仍然拒绝
        with pytest.raises(SqlRejected):
            validate_sql("WITH t AS (SELECT 1) SELECT * FROM secret_table JOIN t", ALLOWLIST)

    def test_read_csv_in_comment_free_sql(self):
        with pytest.raises(SqlRejected):
            validate_sql("SELECT * FROM read_csv('x.csv')", ALLOWLIST)

    def test_semicolon_inside_literal_ok(self):
        cleaned, _, _ = ok("SELECT 'a;b' FROM tls_ct_all WHERE rev_domain = 'moc.elgoog.'")
        assert cleaned

    def test_empty(self):
        with pytest.raises(SqlRejected):
            validate_sql("   ", ALLOWLIST)


class TestWrapLimit:
    def test_wrap(self):
        wrapped = wrap_limit("SELECT domain FROM tls_ct_shard_185", 500)
        assert wrapped == "SELECT * FROM (SELECT domain FROM tls_ct_shard_185) LIMIT 500"

    def test_wrap_keeps_inner_order(self):
        wrapped = wrap_limit("SELECT domain FROM tls_ct_shard_185 ORDER BY domain DESC", 10)
        assert wrapped.endswith("LIMIT 10")
