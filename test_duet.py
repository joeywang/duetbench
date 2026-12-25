import unittest
from duet import validate, stats


class TestReplay(unittest.TestCase):
    def test_bad_trace(self):
        event = dict(id=1, offset_ms=0, operation="lookup", args=[1])
        for events in ([event, event], [dict(event, operation="unknown")],
                       [dict(event, offset_ms=-1)], []):
            with self.assertRaises(ValueError):
                validate({"lookup": "SELECT %s"}, events)

    def test_bad_sql(self):
        for sql in ("DELETE FROM x", "SELECT 1; COMMIT", "SELECT 1 INTO x"):
            with self.assertRaises(ValueError):
                validate({"x": sql}, [dict(id=1, offset_ms=0, operation="x", args=[])])

    def test_percentiles(self):
        self.assertEqual(stats(list(range(1, 101))), {"p50": 50, "p95": 95, "p99": 99})
