import src.global_vars as gvars
import src.indexing.indexing_util as util
import src.indexing.synonyms as synonyms
from src.indexing.index import Index
from src.jobs.job_util import report_progress
from src.jobs.expand.params import ExpandJobParams, validate_params

def run_expand_job(params: ExpandJobParams) -> list[dict]:
    """Expand each term with its synonyms, plurals and other spellings. For each term:
    - query: the term with each subterm written as an OR-group of its variants. It is an
      ordinary query, so clients can show it, let users remove variants, and submit it as a
      KinderMiner term; the search doesn't need to know it was expanded.
    - subterms: each subterm as typed, with the variants it was expanded to.
    - synonym_tables: the MeSH year and HGNC download date of the synonym table used.
    Nothing is searched, so this is fast even for long term lists."""
    validate_params(params)
    idx = Index(gvars.data_dir)

    results = []
    for i, term in enumerate(params.terms):
        parts = synonyms.expansion(term, gvars.data_dir, idx.stored_ngram_sizes, idx.phrase_document_count)
        query = synonyms.join_expansion(parts)
        subterms = [{"subterm": part[0], "variants": part[1]} for part in parts if isinstance(part, tuple)]

        # expansion keeps queries under the search's subterm limit; if one ever isn't,
        # return the term as typed rather than a query that would match nothing
        if len(set(util.get_subterms(util.sanitize_term_for_search(query)))) > synonyms.MAX_SUBTERMS:
            query, subterms = term, []

        table = synonyms.load_synonyms(gvars.data_dir)
        results.append({"term": term, "query": query, "subterms": subterms,
                        "synonym_tables": {"mesh_year": table.mesh_year, "hgnc_date": table.hgnc_date}})
        report_progress(min((i + 1) / len(params.terms), 0.9999))

    idx.close()
    report_progress(1.0)
    return results
