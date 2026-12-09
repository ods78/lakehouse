import unittest
from prepare import build
from score import score
class Tests(unittest.TestCase):
    def test_determinism(self): self.assertEqual(build(),build())
    def test_counts(self): self.assertEqual(sum(c['expected_valid'] for c in build()),200)
    def test_perfect_fixture(self):
        o={c['case_id']:c for c in build()}; r={k:{'detected_invalid':not v['expected_valid'],'published_validated':v['expected_valid']} for k,v in o.items()}; self.assertEqual(score(o,r)['f1'],1); self.assertEqual(score(o,r)['invalid_exposure_rate'],0)
    def test_missing(self):
        with self.assertRaises(ValueError): score({'a':{}},{})
    def test_unknown(self):
        with self.assertRaises(ValueError): score({'a':{'expected_valid':True}},{'a':{'detected_invalid':False,'published_validated':None}})
if __name__=='__main__': unittest.main()
