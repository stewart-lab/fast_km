import os
import pytest
from src.documents.document import Document
from src.indexing.index import Index
import src.global_vars as gvars
from src.jobs.index_corpus.job import run_indexing_job
from src.jobs.index_corpus.params import IndexingJobParams
from src.jobs.kinderminer.job import run_kinderminer_job
from src.jobs.kinderminer.params import KinderMinerJobParams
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

def test_kinderminer_job(temp_dir: str):
    _delete_temp_dir(temp_dir)
    _data_dir = str(gvars.data_dir)
    gvars.data_dir = os.path.join(temp_dir, "km_job_data")

    # 'aspirin' co-occurs with 'headache' a lot, with 'fever' a little, with 'gout' never
    abstracts = (["aspirin relieved the headache"] * 20 + ["aspirin and fever"] * 3 + ["fever only"] * 10
                 + ["a headache only"] * 5 + ["gout only"] * 15 + ["aspirin alone"] * 10 + ["unrelated text"] * 40)
    idx = Index(gvars.data_dir)
    idx.add_or_update_documents([Document(pmid=i + 1, pub_year=2000 + i % 20, title="t", abstract=abstract, origin="test.xml.gz")
                                 for i, abstract in enumerate(abstracts)])
    for _progress in idx.index_documents():
        pass
    KnowledgeGraph(gvars.data_dir).add_relationships([RelationshipModel(head="aspirin", head_type="drug", relation="treats",
        tail="headache", tail_type="disease", evidence=[1, 2], source="test")])

    a_terms, b_terms = ["aspirin", "gout"], ["fever", "headache"]
    expected = [km.kinderminer_search(idx, a, b, censor_year_upper=2015) for b in b_terms for a in a_terms]
    idx.close()

    for query_knowledge_graph in [False, True]:
        results = run_kinderminer_job(KinderMinerJobParams(a_terms=a_terms, b_terms=b_terms, censor_year_upper=2015,
                                                           query_knowledge_graph=query_knowledge_graph, rel_pvalue_cutoff=1e-3))
        # the same scores as scoring each pair on its own, best first
        assert len(results) == len(expected)
        by_pair = {(r['a_term'], r['b_term']): r for r in results}
        for e in expected:
            r = by_pair[(e['a_term'], e['b_term'])]
            for key in ['ab_count', 'a_count', 'b_count', 'total_count']:
                assert r[key] == e[key], (key, r, e)
            for key in ['ab_pvalue', 'ab_sort_ratio', 'ab_pred_score']:
                assert r[key] == pytest.approx(e[key], rel=1e-9, abs=1e-12), (key, r, e)
        scores = [r['ab_pred_score'] for r in results]
        assert scores == sorted(scores, reverse=True)
        assert (results[0]['a_term'], results[0]['b_term']) == ("aspirin", "headache")

        # relationships are looked up for the hits only, and only when asked for
        with_relationships = {(r['a_term'], r['b_term']): r['ab_relationship'] for r in results if 'ab_relationship' in r}
        if query_knowledge_graph:
            assert with_relationships.keys() == {(r['a_term'], r['b_term']) for r in results if r['ab_pvalue'] <= 1e-3}
            assert [rel['relationship'] for rel in with_relationships[("aspirin", "headache")]] == ["treats"]
        else:
            assert not with_relationships

    _delete_temp_dir(temp_dir)
    gvars.data_dir = _data_dir

def _delete_temp_dir(temp_dir: str):
    if os.path.exists(temp_dir):
        for root, dirs, files in os.walk(temp_dir, topdown=False):
            for name in files:
                os.remove(os.path.join(root, name))
            for name in dirs:
                os.rmdir(os.path.join(root, name))
        os.rmdir(temp_dir)