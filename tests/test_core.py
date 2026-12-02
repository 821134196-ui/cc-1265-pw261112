"""条件 DSL 与版本时间线的单元测试。"""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from subrouter.model import Message, GroupState
from subrouter.predicate import compile_condition


def msg(seq=1, topic="tick", **fields):
    return Message(seq=seq, topic=topic, fields=fields)


class PredicateDSLTests(unittest.TestCase):
    def test_bare_equality_and_suffix_ops(self):
        p = compile_condition({"topic": "tick", "amount__gte": 100, "region": "cn"})
        self.assertTrue(p.matches(msg(amount=200, region="cn")))
        self.assertFalse(p.matches(msg(amount=99, region="cn")))
        self.assertFalse(p.matches(msg(amount=200, region="us")))

    def test_all_operators(self):
        cases = [
            ({"x__gt": 3}, {"x": 4}, True),
            ({"x__gt": 3}, {"x": 3}, False),
            ({"x__gte": 3}, {"x": 3}, True),
            ({"x__lt": 3}, {"x": 2}, True),
            ({"x__lte": 3}, {"x": 3}, True),
            ({"x__ne": 3}, {"x": 4}, True),
            ({"x__in": [1, 2]}, {"x": 2}, True),
            ({"x__nin": [1, 2]}, {"x": 3}, True),
            ({"name__contains": "ord"}, {"name": "order-1"}, True),
            ({"tag__exists": True}, {"tag": "x"}, True),
            ({"tag__exists": True}, {}, False),
            ({"code__regex": r"^o\d+$"}, {"code": "o123"}, True),
            ({"code__regex": r"^o\d+$"}, {"code": "ox"}, False),
            ({"x__between": [10, 20]}, {"x": 15}, True),
            ({"x__between": [10, 20]}, {"x": 21}, False),
        ]
        for spec, fields, expected in cases:
            with self.subTest(spec=spec, fields=fields):
                self.assertIs(compile_condition(spec).matches(msg(**fields)), expected)

    def test_composition(self):
        spec = {"$any": [{"a__gt": 1}, {"$all": [{"b": "x"}, {"c__lt": 9}]}]}
        p = compile_condition(spec)
        self.assertTrue(p.matches(msg(a=0, b="x", c=1)))
        self.assertTrue(p.matches(msg(a=5, b="y", c=99)))
        self.assertFalse(p.matches(msg(a=0, b="y", c=99)))

    def test_not_and_empty_matches_all(self):
        self.assertTrue(compile_condition(None).matches(msg()))
        self.assertTrue(compile_condition({}).matches(msg()))
        p = compile_condition({"$not": {"region": "cn"}})
        self.assertTrue(p.matches(msg(region="us")))
        self.assertFalse(p.matches(msg(region="cn")))

    def test_clause_evidence_records_actual_value(self):
        result = compile_condition({"amount__gte": 100}).evaluate(msg(amount=50))
        self.assertFalse(result.matched)
        clause = result.clauses[0]
        self.assertEqual(clause.field, "amount")
        self.assertEqual(clause.op, "gte")
        self.assertEqual(clause.expected, 100)
        self.assertEqual(clause.actual, 50)
        self.assertFalse(clause.matched)

    def test_dotted_field_path(self):
        m = Message(seq=1, topic="t", fields={"nested": {"level": 7}})
        self.assertTrue(compile_condition({"nested.level__eq": 7}).matches(m))

    def test_callable_predicate(self):
        p = compile_condition(lambda m: m.fields.get("ok") is True)
        self.assertTrue(p.matches(msg(ok=True)))
        self.assertFalse(p.matches(msg(ok=False)))

    def test_missing_field_is_evidence_not_exception(self):
        result = compile_condition({"amount__gt": 1}).evaluate(msg())
        self.assertFalse(result.matched)
        self.assertIn("missing", result.clauses[0].note)


class VersionTimelineTests(unittest.TestCase):
    def _group_with_versions(self):
        gs = GroupState(group_id="g")
        gs.add_version({"a__gte": 100}, installed_seq=0)   # rev1 since=1
        gs.add_version({"a__gte": 200}, installed_seq=6)   # rev2 since=7
        gs.add_version({"a__gte": 300}, installed_seq=10)  # rev3 since=11
        return gs

    def test_version_for_seq_picks_governing_revision(self):
        gs = self._group_with_versions()
        self.assertEqual(gs.version_for_seq(1).rev, 1)
        self.assertEqual(gs.version_for_seq(6).rev, 1)   # 边界截止点仍属旧版
        self.assertEqual(gs.version_for_seq(7).rev, 2)  # 边界之后属新版
        self.assertEqual(gs.version_for_seq(10).rev, 2)
        self.assertEqual(gs.version_for_seq(11).rev, 3)
        self.assertEqual(gs.version_for_seq(999).rev, 3)

    def test_old_and_new_predicates_actually_differ(self):
        gs = self._group_with_versions()
        m150 = msg(seq=5, a=150)
        self.assertTrue(gs.version_for_seq(5).predicate.matches(m150))   # 旧 100
        self.assertFalse(gs.version_for_seq(7).predicate.matches(m150))  # 新 200


if __name__ == "__main__":
    unittest.main()
