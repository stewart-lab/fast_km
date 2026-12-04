# test KM algorithm with AB, BC, AC, ABC
import math
import random
import scipy.stats
from src import kinderminer_algorithm as km

def _random_tables(seed: int, n: int) -> list[list[list[int]]]:
    rng = random.Random(seed)
    tables = [[[0, 0], [0, 0]], [[0, 5], [0, 10]], [[3, 0], [0, 0]], [[0, 0], [7, 100]], [[2, -1], [3, 50]],
              [[4, 192921], [1929, 25549212]], [[3000, 189925], [1200, 25550000]], [[1, 0], [0, 1]],
              [[0, 5000], [5000, 10]], [[60000, 10], [10, 36000000]]]
    for _ in range(n):
        total = rng.choice([50, 10_000, 36_000_000])
        a_count = rng.randrange(0, total // 2 + 1)
        b_count = rng.randrange(0, total // 2 + 1)
        ab = rng.randrange(0, min(a_count, b_count) + 1)
        tables.append(km._table_from_counts(ab, a_count, b_count, total))
    return tables

def _assert_same_pvalue(p: float, q: float, context) -> None:
    # compare on the -log10 scale the prediction score uses, so tiny p-values must agree too
    log_p = -math.log10(p) if p > 0 else math.inf
    log_q = -math.log10(q) if q > 0 else math.inf
    assert math.isclose(log_p, log_q, rel_tol=1e-9, abs_tol=1e-12), (context, p, q)

def _scipy_fisher_exact_greater(table: list[list[int]]) -> float:
    try:
        return float(scipy.stats.fisher_exact(table, 'greater')[1])
    except ValueError:
        return 1.0

def _scipy_chi_square_greater(table: list[list[int]]) -> float:
    """scipy's two-sided chi-square p-value (with Yates' correction), halved toward the
    observed side."""
    try:
        two_sided = float(scipy.stats.chi2_contingency(table, correction=True)[1])
    except ValueError:
        return 1.0
    if math.isnan(two_sided):  # an all-zero table
        return 1.0
    excess = table[0][0] - sum(table[0]) * (table[0][0] + table[1][0]) / sum(map(sum, table))
    return two_sided / 2 if excess > 0 else 1 - two_sided / 2

def test_batched_fisher_matches_scipy():
    tables = _random_tables(4, 500)
    for table, p in zip(tables, km._fisher_exact_greater(tables)):
        _assert_same_pvalue(_scipy_fisher_exact_greater(table), p, table)

def test_batched_chi_square_matches_scipy():
    tables = _random_tables(5, 500)
    for table, p in zip(tables, km._chi_square_greater(tables)):
        expected = _scipy_chi_square_greater(table)
        if expected > 0.999:
            # 1 - p/2 rounds there; the side, not the digits, matters for a p-value this large
            assert p > 0.999, (table, expected, p)
        else:
            _assert_same_pvalue(expected, p, table)

def test_chi_square_is_one_sided():
    # A and B co-occur far less than expected: not a hit
    depleted = [[0, 5000], [5000, 10]]
    assert km._compute_pvalue(depleted, 'chi-square') > 0.5
    assert km._compute_pvalue(depleted, 'fet') > 0.5
    # far more than expected: a hit under both tests
    enriched = [[5000, 10], [10, 5000]]
    assert km._compute_pvalue(enriched, 'chi-square') < 1e-100
    assert km._compute_pvalue(enriched, 'fet') < 1e-100

def test_score_results_scores_every_pair():
    counts = [(4, 192925, 1933, 25744066), (0, 10, 10, 1000), (10, 10, 10, 1000), (5, 0, 0, 0)]
    for scoring in ['fet', 'chi-square']:
        for pair, x, y in [('ab', 'a', 'b'), ('bc', 'b', 'c'), ('ac', 'a', 'c')]:
            results = [{f'{pair}_count': xy, f'{x}_count': nx, f'{y}_count': ny, 'total_count': n} for xy, nx, ny, n in counts]
            km.score_results(results, scoring)
            for result, (xy, nx, ny, n) in zip(results, counts):
                table = [[xy, nx - xy], [ny - xy, n - nx - ny + xy]]
                p = km._compute_pvalue(table, scoring)
                r = km._compute_sort_ratio(table)
                expected = {'pvalue': p, 'sort_ratio': r, 'pred_score': km._compute_prediction_score(p, r)}
                for key, value in expected.items():
                    assert math.isclose(result[f'{pair}_{key}'], value, rel_tol=1e-9, abs_tol=1e-12), (scoring, pair, key, result)
