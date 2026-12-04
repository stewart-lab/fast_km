import math
import numpy as np
import scipy.stats
from src.global_vars import MAX_CENSOR_YEAR, MIN_CENSOR_YEAR
from src.indexing.index import Index

# the pairs a KinderMiner result can hold, as (pair, first term, second term)
_PAIRS = [('ab', 'a', 'b'), ('bc', 'b', 'c'), ('ac', 'a', 'c')]

def kinderminer_search(
        idx: Index, 
        a_term: str, 
        b_term: str, 
        c_term: str = None, 
        censor_year_lower: int = MIN_CENSOR_YEAR,
        censor_year_upper: int = MAX_CENSOR_YEAR, 
        return_pmids: bool = False, 
        top_n_articles_most_cited: int = 0,
        top_n_articles_most_recent: int = 10, 
        top_n_articles_highest_impact_factor: int = 0,
    ) -> dict:
    """Count the documents matching the given terms (at least two of A, B and C) and each pair
    of them, and optionally report some of each pair's shared PMIDs.

    The result has each pair's p-value, sort ratio and prediction score ('ab_pvalue', ...) as
    None. Pass the results to score_results, which scores them all in one vectorized call, before
    reading or sorting on those fields."""
    terms = {'a': a_term, 'b': b_term, 'c': c_term}
    pairs = [(pair, x, y) for pair, x, y in _PAIRS if terms[x] and terms[y]]
    if not pairs:
        raise ValueError("Must provide at least two of the three terms (A, B, C)")

    # search documents in the corpus for the ABC terms
    result = {'total_count': idx.count_documents(censor_year_lower, censor_year_upper)}
    pmids = {x: idx.search_documents(term, censor_year_lower, censor_year_upper) for x, term in terms.items() if term}
    pair_pmids = {pair: pmids[x] & pmids[y] for pair, x, y in pairs}

    for pair, _, _ in pairs:
        result[f'{pair}_sort_ratio'] = result[f'{pair}_pred_score'] = result[f'{pair}_pvalue'] = None  # set by score_results
    for x, term in terms.items():
        if term:
            result[f'{x}_term'] = term
            result[f'{x}_count'] = len(pmids[x])
    for pair, _, _ in pairs:
        result[f'{pair}_count'] = len(pair_pmids[pair])

    # report PMID intersections
    if return_pmids:
        for pair, _, _ in pairs:
            top_n_pmids = set()
            top_n_pmids.update(idx.top_n_pmids_by_year(pair_pmids[pair], top_n_articles_most_recent))
            top_n_pmids.update(idx.top_n_pmids_by_impact_factor(pair_pmids[pair], top_n_articles_highest_impact_factor))
            top_n_pmids.update(idx.top_n_pmids_by_citation_count(pair_pmids[pair], top_n_articles_most_cited))
            result[f'{pair}_pmid_intersection'] = list(top_n_pmids)

    return result

def score_results(results: list[dict], scoring: str = 'fet') -> None:
    """Fill in the p-value, sort ratio and prediction score of every pair in results from
    kinderminer_search, with the given test ('fet' or 'chi-square'). The p-values for each kind
    of pair are computed in one vectorized call: scipy.stats.fisher_exact costs ~130 us per
    table, mostly overhead, which was a third of a job with 17,544 B terms."""
    for pair, x, y in _PAIRS:
        to_score = [r for r in results if f'{pair}_count' in r]
        tables = [_table_from_counts(r[f'{pair}_count'], r[f'{x}_count'], r[f'{y}_count'], r['total_count']) for r in to_score]
        for result, table, pvalue in zip(to_score, tables, _compute_pvalues(tables, scoring)):
            result[f'{pair}_sort_ratio'] = _compute_sort_ratio(table)
            result[f'{pair}_pvalue'] = pvalue
            result[f'{pair}_pred_score'] = _compute_prediction_score(pvalue, result[f'{pair}_sort_ratio'])

def _table_from_counts(ab_count: int, a_count: int, b_count: int, total_n: int) -> list[list[int]]:
    """The 2x2 contingency table of two terms: [[both, first only], [second only, neither]]."""
    return [[ab_count, a_count - ab_count],
            [b_count - ab_count, total_n - a_count - b_count + ab_count]]

def _compute_pvalues(tables: list[list[list[int]]], test: str) -> list[float]:
    if test == 'fet':
        return _fisher_exact_greater(tables)
    elif test == 'chi-square':
        return _chi_square_greater(tables)
    else:
        raise ValueError(f"Unknown statistical test: {test}")

def _compute_pvalue(table: list[list[int]], test: str) -> float:
    return _compute_pvalues([table], test)[0]

def _fisher_exact_greater(tables: list[list[list[int]]]) -> list[float]:
    """One-sided Fisher's exact test p-values, as scipy.stats.fisher_exact(table, 'greater')
    computes them one table at a time: the hypergeometric probability of at least the observed
    A-B count, given the row and column totals. A table with a negative cell gets 1.0."""
    if not tables:
        return []
    t = np.array(tables, dtype=np.int64).reshape(-1, 4)
    a, b, c, d = t[:, 0], t[:, 1], t[:, 2], t[:, 3]
    pvalues = scipy.stats.hypergeom.sf(a - 1, a + b + c + d, a + b, a + c)
    invalid = (t < 0).any(axis=1) | np.isnan(pvalues)
    return np.where(invalid, 1.0, np.minimum(pvalues, 1.0)).tolist()

def _chi_square_greater(tables: list[list[list[int]]]) -> list[float]:
    """One-sided chi-square test p-values: the chance of A and B co-occurring at least this much
    more than expected. The statistic is scipy.stats.chi2_contingency's for a 2x2 table, with
    Yates' correction; its signed square root is normal under the null hypothesis. A table with
    a negative cell, or an empty row or column, gets 1.0."""
    if not tables:
        return []
    t = np.array(tables, dtype=np.float64).reshape(-1, 4)
    a, b, c, d = t[:, 0], t[:, 1], t[:, 2], t[:, 3]
    n = a + b + c + d
    rows = np.stack([a + b, a + b, c + d, c + d], axis=1)
    cols = np.stack([a + c, b + d, a + c, b + d], axis=1)
    with np.errstate(divide='ignore', invalid='ignore'):
        expected = rows * cols / n[:, None]
        excess = t[:, 0] - expected[:, 0]  # the same size, up to sign, in every cell of a 2x2 table
        corrected = np.maximum(np.abs(excess) - 0.5, 0.0)  # Yates' correction
        statistic = (corrected[:, None] ** 2 / expected).sum(axis=1)
        pvalues = scipy.stats.norm.sf(np.sign(excess) * np.sqrt(statistic))
    invalid = (t < 0).any(axis=1) | (expected <= 0).any(axis=1) | np.isnan(pvalues)
    return np.where(invalid, 1.0, pvalues).tolist()

def _compute_sort_ratio(table: list[list[int]]) -> float:
    denom = (table[0][0] + table[1][0])
    if denom == 0:
        return 0

    return table[0][0] / denom

def _compute_prediction_score(fet: float, ratio: float) -> float:
    max_score = 323.0
    # multiplier_for_ratio = 25000  # see comment below
    multiplier_for_ratio = 2500  # see comment below
    if fet == 0.0:
        log_fet_p_value = max_score
    else:
        log_fet_p_value = min(max_score, -math.log10(float(fet)))

    if ratio == 1:
        log_ratio = max_score  # Same max as log_fet_p_value.
    else:
        log_ratio = -math.log10(float(1 - ratio)) * multiplier_for_ratio
        if log_ratio > max_score:
            log_ratio = max_score

    prediction_score = log_fet_p_value + log_ratio
    # so, max possible prediction score will be 646, then normalized below to 2.
    if prediction_score == float(-0):  # change to make display look better.
        prediction_score = float(0)
    normalized_pred_score = prediction_score / max_score
    ##################################  START COMMENT ABOUT multiplier_for_ratio    #############################
    # Note that the fet can range from 1 to 1e-323, which means the -log_fet_p_value will range from zero to 323.
    # The ratio can range from 0 to 1, which means the -log(1-ratio) can  range from 0 to infinity.
    # Typically though, for the hits that have a significant FET, the FET will dominate, because the ratio
    # will be somewhat close to 1. So, for instance if the ratio is 0.3, then the -log(1-ratio) = 0.15.
    # In this case, since it is significant, the FET will be > 1e-5, so the -log10(fet) > 5!
    # Thus, without some multiplier for the ratio, the FET dominates the prediction score for significant hits,
    # which are the ones we care about.
    #
    # A multiplier based on the median value for FET and median value for ratio at first seemed to make
    # sense to me. When I look at some larger queries  involving 20080 B-C pairs
    # (see static/20080_BC_resultsForPredictionScoreNormalization.xlsx),
    # I find:
    # median of fet = 1
    # median of ratio = 0
    #  Thus a multiplier that would make FET and ratio have equal weight would be:
    #   -log10(median_of_log_fet)/(-log10(1- median_of_log_ratio) = UNDEFINED.
    #  UGH!  So basically, the vast majority of B-Cs have zero counts. These would all get
    #  a prediction score of zero, so let's not worry about them.
    #
    # Okay, so if we just look at the ones that have some  B-C counts together (922),
    # I find:
    # median of FET = 0.43019  (-log10(0.43019)  = 0.36634
    # median of ratio = 0.00022 (-log10(1- 0.00022) = 0.000096
    #     -log10(median_of_log_fet)/(-log10(median_of_log_ratio) = 0.36634/0.000096 = 3816.
    # Actually,  I don't think this makes sense either, as we are considering a lot of pairs that are NOT significant.
    #
    # Okay, we are only concerned about ones that are probably significant,
    #  so that is the ones with FET < 1e-5, of which there are 106 in this set.
    #  I find for these 106:
    #  median of fet = 2.67e-21 (-log10(2.67e-21)) = 20.57349
    #  median of ratio = 0.00251  (-log10(1- 0.00251)) =  0.00109
    # so,  the multiplier_for_ratio =
    #     -log10(median_of_log_fet)/(-log10(median_of_log_ratio) = 20.57349/0.00109 =  18874.76.
    #
    # Okay, maybe a better way to go would be to get the median of all the ratios of the log10(fet)/log10(1-ratio)
    #  since we are really interested in the ratio of log10(fet)/log10(1-ratio).
    # Here are some of those median of log10(fet)/log10(1-ratio) values from the spreadsheet:
    # For top 106 significant (FET < 1e-5) ones:  24760
    # For top 528  (FET < 1) ones:   11602
    # For top 922 (ones with B-C count > 0): 1573
    # I'm voting to use the one for the top 106, since for the most part, we are interested in the most significant ones.
    #  So, we will set multiplier_for_ratio = 25000
    #  ACTUALLY, a multiplier_for_ratio = 25000 has the undesirable behaviour that it maxes out at a ratio of ~0.03, which,
    #  is too low.  My (Ron's)  intuition is that the ratio should lead to discrimination in the prediction score up to about 0.25-0.3
    #  So,  let's use a multiplier_for_ratio = 2500.
    ################################# END COMMENT ABOUT multiplier_for_ratio  #####################################

    return normalized_pred_score