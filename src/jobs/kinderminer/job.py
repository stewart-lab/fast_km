import src.global_vars as gvars
import src.kinderminer_algorithm as km
from src.jobs.job_util import report_progress
from src.indexing.index import Index
from src.knowledge_graph.knowledge_graph import KnowledgeGraph
from src.jobs.kinderminer.params import KinderMinerJobParams, validate_params

def run_kinderminer_job(params: KinderMinerJobParams) -> list[dict]:
    validate_params(params)

    if params.paired:
        return _run_paired_km(params)
    
    idx = Index(gvars.data_dir)

    kg = None
    if params.query_knowledge_graph:
        kg = KnowledgeGraph(data_dir=gvars.data_dir)

    idx.prep_for_search(params.a_terms + params.b_terms)
    results = []
    for b_i, b_term in enumerate(params.b_terms):
        for a_i, a_term in enumerate(params.a_terms):
            result = km.kinderminer_search(
                idx, 
                a_term, 
                b_term,
                censor_year_lower=params.censor_year_lower,
                censor_year_upper=params.censor_year_upper,
                return_pmids=params.return_pmids,
                top_n_articles_most_cited=params.top_n_articles_most_cited,
                top_n_articles_most_recent=params.top_n_articles_most_recent,
                top_n_articles_highest_impact_factor=params.top_n_articles_highest_impact_factor,
                scoring=params.scoring,
                score_ab=False,
            )

            results.append(result)
            report_progress(_SEARCH_PROGRESS * _calculate_progress(b_i + 1, len(params.b_terms)))

        idx.delete_term_from_memory(b_term)

    _score_and_sort(results, params, idx, kg)

    if kg:
        kg.close()

    idx.close()

    report_progress(1.0)
    return results

def _run_paired_km(params: KinderMinerJobParams) -> list[dict]:
    idx = Index(gvars.data_dir)

    kg = None
    if params.query_knowledge_graph:
        kg = KnowledgeGraph(data_dir=gvars.data_dir)

    # track repeat terms to avoid deleting from cache too early
    repeat_terms = dict()
    for term in params.a_terms + params.b_terms:
        if term in repeat_terms:
            repeat_terms[term] += 1
        else:
            repeat_terms[term] = 1
    repeat_terms = {term: count for term, count in repeat_terms.items() if count > 1}
    
    idx.prep_for_search(params.a_terms + params.b_terms)
    results = []
    for i, a_term in enumerate(params.a_terms):
        b_term = params.b_terms[i]
        result = km.kinderminer_search(
            idx, 
            a_term, 
            b_term,
            censor_year_lower=params.censor_year_lower,
            censor_year_upper=params.censor_year_upper,
            return_pmids=params.return_pmids,
            top_n_articles_most_cited=params.top_n_articles_most_cited,
            top_n_articles_most_recent=params.top_n_articles_most_recent,
            top_n_articles_highest_impact_factor=params.top_n_articles_highest_impact_factor,
            scoring=params.scoring,
            score_ab=False,
        )

        results.append(result)
        report_progress(_SEARCH_PROGRESS * _calculate_progress(i + 1, len(params.b_terms)))

        if a_term not in repeat_terms:
            idx.delete_term_from_memory(a_term)
        if b_term not in repeat_terms:
            idx.delete_term_from_memory(b_term)

    _score_and_sort(results, params, idx, kg)

    if kg:
        kg.close()

    idx.close()
    report_progress(1.0)
    return results

def _score_and_sort(results: list[dict], params: KinderMinerJobParams, idx: Index, kg: KnowledgeGraph | None) -> None:
    """Score every A-B pair at once (far faster than per pair), look up knowledge-graph
    relationships for the hits, and sort by prediction score, best first."""
    km.score_ab_results(results, params.scoring)
    report_progress(_SEARCH_PROGRESS)
    if kg:
        hits = [result for result in results if result['ab_pvalue'] <= params.rel_pvalue_cutoff]
        for i, result in enumerate(hits):
            result['ab_relationship'] = kg.get_relationships(result['a_term'], result['b_term'], params.censor_year_lower, params.censor_year_upper, idx)
            report_progress(_SEARCH_PROGRESS + (1 - _SEARCH_PROGRESS) * _calculate_progress(i + 1, len(hits)))
    results.sort(key=lambda ab: ab['ab_pred_score'], reverse=True)

# share of the progress bar for searching, before scoring and knowledge-graph lookups
_SEARCH_PROGRESS = 0.95

def _calculate_progress(complete: int, total: int) -> float:
    progress = complete / total
    progress = min(max(progress, 0.0), 0.9999)
    return progress