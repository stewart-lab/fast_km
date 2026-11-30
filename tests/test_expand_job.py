import os
import shutil
import pytest
import src.global_vars as gvars
import src.indexing.synonyms as synonyms
from src.documents.document import Document
from src.indexing.index import Index
from src.jobs.expand.job import run_expand_job
from src.jobs.expand.params import ExpandJobParams, MAX_TERMS
from src.fast_km_exception import FastKmException

@pytest.fixture
def data_dir():
    path = os.path.join(os.getcwd(), "tests", "tmp", "expand_job")
    shutil.rmtree(path, ignore_errors=True)
    os.makedirs(path)
    synonyms.save_synonym_table(path, 9999, [["Myocardial Infarction", "Heart Attack"]])
    synonyms._synonym_cache.clear()
    synonyms._last_checked.clear()
    synonyms.get_variants.cache_clear()

    idx = Index(path)
    idx.add_or_update_documents([
        Document(pmid=1, pub_year=2010, title="a study", abstract="a heart attack in a young man", origin="test.xml.gz"),
        Document(pmid=2, pub_year=2020, title="a study", abstract="myocardial infarction and aspirin", origin="test.xml.gz"),
        Document(pmid=3, pub_year=2020, title="a study", abstract="two heart attacks and aspirin", origin="test.xml.gz"),
    ])
    for _progress in idx.index_documents():
        pass
    idx.close()

    old_data_dir = gvars.data_dir
    gvars.data_dir = path
    yield path
    gvars.data_dir = old_data_dir
    shutil.rmtree(path, ignore_errors=True)

def _search(data_dir: str, query: str) -> set[int]:
    idx = Index(data_dir)
    pmids = idx.search_documents(query)
    idx.close()
    return pmids

def test_expand_job_returns_queries_that_search_runs_as_is(data_dir: str):
    results = run_expand_job(ExpandJobParams(terms=["heart attack", "heart attack & aspirin"]))
    assert [r["term"] for r in results] == ["heart attack", "heart attack & aspirin"]

    heart_attack = results[0]
    assert len(heart_attack["subterms"]) == 1
    assert heart_attack["subterms"][0]["subterm"] == "heart attack"
    variants = heart_attack["subterms"][0]["variants"]
    assert {"heart attack", "heart attacks", "myocardial infarction"} <= set(variants)

    # the queries are ordinary queries: search needs no expansion to run them
    assert _search(data_dir, "heart attack") == {1}
    assert _search(data_dir, heart_attack["query"]) == {1, 2, 3}
    assert [s["subterm"] for s in results[1]["subterms"]] == ["heart attack", "aspirin"]
    assert _search(data_dir, results[1]["query"]) == {2, 3}

def test_a_user_can_remove_variants_from_the_query(data_dir: str):
    query = run_expand_job(ExpandJobParams(terms=["heart attack"]))[0]["query"]
    variants = query.strip("()").split("|")
    assert "myocardial infarction" in variants
    edited = "(" + "|".join(v for v in variants if not v.startswith("myocardial")) + ")"
    assert _search(data_dir, edited) == {1, 3}

def test_expand_job_does_not_search_or_cache(data_dir: str):
    run_expand_job(ExpandJobParams(terms=["heart attack in a young man"]))
    idx = Index(data_dir)
    cached = list(idx._idx_cursor.execute("SELECT term FROM query_cache"))
    idx.close()
    assert cached == []

def test_query_over_the_subterm_limit_falls_back_to_the_term(data_dir: str, monkeypatch):
    # if expansion ever produced more subterms than search allows, the query would match
    # nothing; the term as typed is returned instead
    too_many = [f"name {i}" for i in range(synonyms.MAX_SUBTERMS + 1)]
    monkeypatch.setattr(synonyms, "expansion", lambda term, data_dir, ngram_sizes: [(term, too_many)])
    result = run_expand_job(ExpandJobParams(terms=["heart attack"]))[0]
    assert result["query"] == "heart attack" and result["subterms"] == []

def test_expand_job_validates_terms(data_dir: str):
    with pytest.raises(FastKmException):
        run_expand_job(ExpandJobParams(terms=[]))
    with pytest.raises(FastKmException):
        run_expand_job(ExpandJobParams(terms=["a"] * (MAX_TERMS + 1)))
