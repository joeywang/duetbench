import time
import unittest
from unittest.mock import patch

import duet


class PairedTest(unittest.TestCase):
    def test_saturation_drops_whole_pairs_and_drains_slow_side(self):
        seen = [[], []]

        def sample(db, templates, event, due):
            if db == 1:
                time.sleep(0.05)
            seen[db].append(event['id'])
            return 1, 'same', 0

        events = [dict(operation='lookup', offset_ms=0, id=i) for i in range(100)]
        with patch.object(duet, 'sample', sample):
            result = duet.paired({}, events, [(0, 1)], 1)
        self.assertGreater(result['dropped_pairs'], 0)
        self.assertTrue(seen[0])
        self.assertEqual(seen[0], seen[1])
        self.assertEqual(len(seen[0]) + result['dropped_pairs'], len(events))
