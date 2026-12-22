import unittest

from run import round_cases


class TrialOrderTest(unittest.TestCase):
    def test_each_case_rotates_versions_independently_of_grid_order(self):
        for count in (1, 4, 12, 117):
            for versions in (["v2"], ["before", "after"], ["before", "after", "v1"]):
                with self.subTest(cases=count, versions=versions):
                    grid = list(range(count))
                    first = {case: [] for case in grid}
                    for r in range(2 * len(versions)):
                        cases = list(round_cases(grid, versions, r))
                        self.assertEqual(cases[0][0], (r * 41) % count)
                        self.assertCountEqual((case for case, _ in cases), grid)
                        for case, order in cases:
                            self.assertCountEqual(order, versions)
                            first[case].append(order[0])
                    for case, starts in first.items():
                        expected = versions[case % len(versions):] + versions[:case % len(versions)]
                        self.assertEqual(starts, 2 * expected)


if __name__ == "__main__":
    unittest.main()
