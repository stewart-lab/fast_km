import math
# test KM algorithm with AB, BC, AC, ABC
def test_batched_fisher_matches_per_table():
    """score_ab_results' vectorized Fisher's exact test gives the per-table p-values."""
    import random
    from src import kinderminer_algorithm as km
    rng = random.Random(4)
    tables = [[[0, 0], [0, 0]], [[0, 5], [0, 10]], [[3, 0], [0, 0]], [[0, 0], [7, 100]], [[2, -1], [3, 50]],
              [[4, 192921], [1929, 25549212]], [[3000, 189925], [1200, 25550000]], [[1, 0], [0, 1]]]
    for _ in range(500):
        total = rng.choice([50, 10_000, 36_000_000])
        a_count = rng.randrange(0, total // 2 + 1)
        b_count = rng.randrange(0, total // 2 + 1)
        ab = rng.randrange(0, min(a_count, b_count) + 1)
        tables.append(km._table_from_counts(ab, a_count, b_count, total))
    per_table = [km._fisher_exact(t) for t in tables]
    batched = km._fisher_exact_greater(tables)
    for t, p, q in zip(tables, per_table, batched):
        assert math.isclose(p, q, rel_tol=1e-9, abs_tol=1e-300), (t, p, q)

def test_score_ab_results_matches_kinderminer_search_scoring():
    from src import kinderminer_algorithm as km
    results = []
    for ab, a, b, n in [(4, 192925, 1933, 25744066), (0, 10, 10, 1000), (10, 10, 10, 1000), (5, 0, 0, 0)]:
        table = km._table_from_counts(ab, a, b, n)
        p = km._compute_pvalue(table, 'fet')
        r = km._compute_sort_ratio(table)
        results.append(({"ab_count": ab, "a_count": a, "b_count": b, "total_count": n},
                        {"ab_pvalue": p, "ab_sort_ratio": r, "ab_pred_score": km._compute_prediction_score(p, r)}))
    km.score_ab_results([r for r, _ in results], 'fet')
    for r, expected in results:
        for key, value in expected.items():
            assert math.isclose(r[key], value, rel_tol=1e-9, abs_tol=1e-12), (key, r, expected)
