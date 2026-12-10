import os
import pytest
from src.documents.document import Document
from src.indexing.index import Index
import src.global_vars as gvars
from src.global_vars import MIN_CENSOR_YEAR
from src.jobs.index_corpus.job import run_indexing_job
from src.jobs.index_corpus.params import IndexingJobParams
from src.jobs.kinderminer.job import run_kinderminer_job
from src.jobs.kinderminer.params import KinderMinerJobParams
from src.jobs.serial_kinderminer.job import run_serial_kinderminer_job
from src.knowledge_graph.knowledge_graph import KnowledgeGraph
from src.knowledge_graph.params import RelationshipModel
import src.kinderminer_algorithm as km

@pytest.fixture
def temp_dir():
    return os.path.join(os.getcwd(), "tests", "tmp")

def test_indexing_job(temp_dir: str):
    # clean up any existing temp data
    _delete_temp_dir(temp_dir)
    _data_dir = str(gvars.data_dir)
    temp_data_dir = os.path.join(temp_dir, "index_job_data")
    gvars.data_dir = temp_data_dir

    # create a small corpus
    idx = Index(gvars.data_dir)
    doc1 = Document(pmid=1, pub_year=2020, title="test abstract", abstract="Test Text Version...1", origin="test1.xml.gz")
    idx.add_or_update_documents([doc1])
    idx.close()

    # run the indexing job
    params = IndexingJobParams()
    run_indexing_job(params)

    # verify the indexed documents
    idx = Index(gvars.data_dir)
    assert idx.count_documents() == 1
    assert idx.get_document(1).abstract == doc1.abstract
    idx.close()

    # clean up temp data
    _delete_temp_dir(temp_dir)
    gvars.data_dir = _data_dir

# 'aspirin' co-occurs with 'headache' a lot, 'nausea' and 'ulcer' less, 'fever' a little, and with 'gout'
# only after the censor year; 'headache' with 'migraine', 'fever' and 'nausea' with 'ulcer'
_CENSOR_YEAR = 2015
_KM_ABSTRACTS = ([(2010, "aspirin relieved the headache")] * 20 + [(2010, "aspirin and nausea")] * 6
                 + [(2010, "aspirin and ulcer")] * 12 + [(2010, "aspirin and fever")] * 8 + [(2010, "fever only")] * 10
                 + [(2010, "a headache only")] * 5 + [(2010, "gout only")] * 15 + [(2010, "headache and migraine")] * 8
                 + [(2010, "fever and ulcer")] * 12 + [(2010, "nausea and ulcer")] * 2 + [(2010, "migraine only")] * 4
                 + [(2010, "ulcer only")] * 4 + [(2010, "unrelated text")] * 200 + [(2020, "aspirin and gout")] * 10)
_KM_TERMS = ["aspirin", "gout", "headache", "fever", "nausea", "migraine", "ulcer"]
_KM_RELATIONSHIPS = [("aspirin", "treats", "headache"), ("headache", "is a symptom of", "migraine"), ("aspirin", "causes", "ulcer")]

def _build_km_data(data_dir: str) -> dict:
    """Index _KM_ABSTRACTS and a small knowledge graph in data_dir, and return each pair's
    expected p-value, sort ratio and prediction score for both tests, each pair scored alone."""
    idx = Index(data_dir)
    idx.add_or_update_documents([Document(pmid=i + 1, pub_year=year, title="t", abstract=abstract, origin="test.xml.gz")
                                 for i, (year, abstract) in enumerate(_KM_ABSTRACTS)])
    for _progress in idx.index_documents():
        pass
    KnowledgeGraph(data_dir).add_relationships([RelationshipModel(head=head, head_type="t", relation=relation,
        tail=tail, tail_type="t", evidence=[1, 2], source="test") for head, relation, tail in _KM_RELATIONSHIPS])

    n = idx.count_documents(MIN_CENSOR_YEAR, _CENSOR_YEAR)
    pmids = {term: idx.search_documents(term, MIN_CENSOR_YEAR, _CENSOR_YEAR) for term in _KM_TERMS}
    expected = {}
    for x in _KM_TERMS:
        for y in _KM_TERMS:
            xy = len(pmids[x] & pmids[y])
            table = [[xy, len(pmids[x]) - xy], [len(pmids[y]) - xy, n - len(pmids[x] | pmids[y])]]
            for scoring in ["fet", "chi-square"]:
                p = km._compute_pvalue(table, scoring)
                ratio = km._compute_sort_ratio(table)
                expected[(x, y, scoring)] = {"pvalue": p, "sort_ratio": ratio, "pred_score": km._compute_prediction_score(p, ratio), "count": xy}
    idx.close()
    return expected

def _assert_scored(result: dict, pair: str, x: str, y: str, scoring: str, expected: dict) -> None:
    e = expected[(x, y, scoring)]
    assert result[f"{pair}_count"] == e["count"], (pair, result)
    for key in ["pvalue", "sort_ratio", "pred_score"]:
        assert result[f"{pair}_{key}"] == pytest.approx(e[key], rel=1e-9, abs=1e-12), (pair, key, result, e)

def _assert_relationships(result: dict, pair: str, x: str, y: str, looked_up: bool) -> None:
    if not looked_up:
        assert f"{pair}_relationship" not in result, (pair, result)
        return
    found = [rel["relationship"] for rel in result[f"{pair}_relationship"]]
    assert found == [relation for head, relation, tail in _KM_RELATIONSHIPS if {head, tail} == {x, y}], (pair, result)

@pytest.fixture
def km_data(temp_dir: str):
    _delete_temp_dir(temp_dir)
    _data_dir = str(gvars.data_dir)
    gvars.data_dir = os.path.join(temp_dir, "km_job_data")
    yield _build_km_data(gvars.data_dir)
    _delete_temp_dir(temp_dir)
    gvars.data_dir = _data_dir

def test_kinderminer_job(km_data: dict):
    a_terms, b_terms = ["aspirin", "gout"], ["fever", "headache", "nausea"]
    for scoring in ["fet", "chi-square"]:
        for paired in [False, True]:
            for query_knowledge_graph in [False, True]:
                pairs = [("aspirin", "headache"), ("gout", "fever")] if paired else [(a, b) for b in b_terms for a in a_terms]
                results = run_kinderminer_job(KinderMinerJobParams(
                    a_terms=[a for a, _ in pairs] if paired else a_terms, b_terms=[b for _, b in pairs] if paired else b_terms,
                    censor_year_upper=_CENSOR_YEAR, scoring=scoring, paired=paired,
                    query_knowledge_graph=query_knowledge_graph, rel_pvalue_cutoff=1e-3))

                # every pair, scored as if alone, best first
                assert sorted((r["a_term"], r["b_term"]) for r in results) == sorted(pairs)
                for r in results:
                    _assert_scored(r, "ab", r["a_term"], r["b_term"], scoring, km_data)
                    # relationships are looked up for the hits only, and only when asked for
                    _assert_relationships(r, "ab", r["a_term"], r["b_term"], query_knowledge_graph and r["ab_pvalue"] <= 1e-3)
                scores = [r["ab_pred_score"] for r in results]
                assert scores == sorted(scores, reverse=True)
                assert not query_knowledge_graph or any("ab_relationship" in r for r in results)

def test_skim_job(km_data: dict):
    # B terms out of A-B rank order, so the top-N cut depends on ranking
    a_terms, b_terms, c_terms = ["aspirin"], ["nausea", "gout", "fever", "headache"], ["migraine", "ulcer"]
    ab_threshold, bc_threshold, rel_cutoff, top_n_ab = 0.5, 0.5, 0.01, 2
    for scoring in ["fet", "chi-square"]:
        # A-B hits, best first
        ab_hits = sorted((b for b in b_terms if km_data[("aspirin", b, scoring)]["pvalue"] <= ab_threshold),
                         key=lambda b: km_data[("aspirin", b, scoring)]["pred_score"], reverse=True)
        def bc_hit(b, c, cutoff=bc_threshold):
            return km_data[(b, c, scoring)]["pvalue"] <= cutoff
        for valid_bc_hit_pval in [1.0, 1e-3]:
            if valid_bc_hit_pval < 1.0:
                # top A-B hits with a B-C hit at valid_bc_hit_pval; the padding reaches past the cut
                top_bs = [b for b in ab_hits if any(bc_hit(b, c, valid_bc_hit_pval) for c in c_terms)][:top_n_ab]
            else:
                top_bs = ab_hits[:top_n_ab]
            for query_knowledge_graph in [False, True]:
                results = run_serial_kinderminer_job(KinderMinerJobParams(
                    a_terms=a_terms, b_terms=b_terms, c_terms=c_terms, censor_year_upper=_CENSOR_YEAR, scoring=scoring,
                    top_n_ab=top_n_ab, ab_fet_threshold=ab_threshold, bc_fet_threshold=bc_threshold,
                    valid_bc_hit_pval=valid_bc_hit_pval, query_knowledge_graph=query_knowledge_graph, rel_pvalue_cutoff=rel_cutoff))

                context = (scoring, valid_bc_hit_pval, query_knowledge_graph)
                assert sorted((r["b_term"], r["c_term"]) for r in results) == sorted((b, c) for b in top_bs for c in c_terms if bc_hit(b, c)), context
                for r in results:
                    a, b, c = r["a_term"], r["b_term"], r["c_term"]
                    for pair, x, y in [("ab", a, b), ("bc", b, c), ("ac", a, c)]:
                        _assert_scored(r, pair, x, y, scoring, km_data)
                        _assert_relationships(r, pair, x, y, query_knowledge_graph and r[f"{pair}_pvalue"] <= rel_cutoff)
                scores = [r["bc_pred_score"] for r in results]
                assert scores == sorted(scores, reverse=True), context
            assert all(any(f"{pair}_relationship" in r for r in results) for pair in ["ab", "bc", "ac"]), context
            assert any(r["ac_count"] > 0 for r in results), context
        # the padding changes which B terms make the cut
        assert top_bs != ab_hits[:top_n_ab], (scoring, ab_hits, top_bs)

def test_paired_skim_job(km_data: dict):
    # SKiM takes one A term (validate_params), so a paired SKiM job is one row
    rows = [("aspirin", "headache", "migraine"), ("aspirin", "fever", "ulcer"), ("aspirin", "gout", "migraine"),
            ("aspirin", "nausea", "migraine"), ("aspirin", "headache", "ulcer")]
    ab_threshold, bc_threshold, rel_cutoff = 0.05, 0.5, 0.01
    for scoring in ["fet", "chi-square"]:
        n_valid = 0
        for a, b, c in rows:
            for query_knowledge_graph in [False, True]:
                results = run_serial_kinderminer_job(KinderMinerJobParams(
                    a_terms=[a], b_terms=[b], c_terms=[c], paired=True, censor_year_upper=_CENSOR_YEAR, scoring=scoring,
                    ab_fet_threshold=ab_threshold, bc_fet_threshold=bc_threshold,
                    query_knowledge_graph=query_knowledge_graph, rel_pvalue_cutoff=rel_cutoff))

                is_valid = km_data[(a, b, scoring)]["pvalue"] <= ab_threshold and km_data[(b, c, scoring)]["pvalue"] <= bc_threshold
                assert [(r["a_term"], r["b_term"], r["c_term"]) for r in results] == ([(a, b, c)] if is_valid else [])
                for r in results:
                    for pair, x, y in [("ab", a, b), ("bc", b, c), ("ac", a, c)]:
                        _assert_scored(r, pair, x, y, scoring, km_data)
                        _assert_relationships(r, pair, x, y, query_knowledge_graph and r[f"{pair}_pvalue"] <= rel_cutoff)
            n_valid += is_valid
        assert 0 < n_valid < len(rows)

def _delete_temp_dir(temp_dir: str):
    if os.path.exists(temp_dir):
        for root, dirs, files in os.walk(temp_dir, topdown=False):
            for name in files:
                os.remove(os.path.join(root, name))
            for name in dirs:
                os.rmdir(os.path.join(root, name))
        os.rmdir(temp_dir)