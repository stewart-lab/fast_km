import os
import msgpack
import pytest
import src.indexing.indexing_util as util
from src.documents.document import Document
from src.indexing.index import Index

@pytest.fixture
def temp_dir():
    return os.path.join(os.getcwd(), "tests", "tmp")

def test_tokenization():
    text = "The_quick brown fox jumped over the lazy dog."

    tokens = util._tokenize_text(text, keep_logical_operators=False)
    assert "the" in tokens
    assert "quick" in tokens
    assert "lazy" in tokens
    assert "brown fox" not in tokens
    assert "brown fox jumped" not in tokens

def test_sanitize_term():
    term = "my_search & term"
    sanitized = util.sanitize_term_for_search(term, keep_logical_operators=True)
    assert sanitized == "my search&term"

    sanitized_no_ops = util.sanitize_term_for_search(term, keep_logical_operators=False)
    assert sanitized_no_ops == "my search term"

def test_text_parentheses():
    # parentheses that group are kept
    assert util.sanitize_term_for_search("(a|b)&c") == "(a|b)&c"
    assert util.sanitize_term_for_search("x|(y & (z|w))") == "x|(y&(z|w))"
    # parentheses used as text in term lists are not, so the term is still a valid query
    assert util.sanitize_term_for_search("acute (transverse) myelitis") == "acute transverse myelitis"
    assert util.sanitize_term_for_search("(+)-aldosterone") == "aldosterone"
    assert util.sanitize_term_for_search("APOE4(+)") == "apoe4"
    assert util.sanitize_term_for_search("SUB-FAMILY A (ABC1), MEMBER 1|ABCA1") == "sub family a abc1 member 1|abca1"
    assert util.sanitize_term_for_search("(acute (transverse) myelitis)|foo") == "(acute transverse myelitis)|foo"
    # unmatched parentheses
    assert util.sanitize_term_for_search("PROTEASE)") == "protease"
    assert util.sanitize_term_for_search("(a") == "a"
    # a pair around an operator is left alone, or the operator would apply to the whole term
    assert util.sanitize_term_for_search("cancer (breast|lung)") == "cancer(breast|lung)"
    assert util.sanitize_term_for_search("x ((a|b)) y") == "x((a|b))y"
    # strings stored with the old cleanup (knowledge graph heads and tails) can keep it
    assert util.sanitize_term_for_search("Interleukin-6 (IL-6)", text_parentheses=False) == "interleukin 6(il 6)"

def test_search_terms_with_text_parentheses(temp_dir: str):
    _delete_temp_dir(temp_dir)
    idx = Index(os.path.join(temp_dir, "text_parentheses"))
    idx.add_or_update_documents([
        Document(pmid=1, pub_year=2020, title="a case", abstract="Acute (transverse) myelitis after vaccination", origin="test.xml.gz"),
        Document(pmid=2, pub_year=2020, title="a case", abstract="Elevated C-reactive protein (CRP) levels", origin="test.xml.gz"),
    ])
    for _progress in idx.index_documents():
        pass
    assert idx.search_documents("acute (transverse) myelitis") == {1}
    assert idx.search_documents("elevated c-reactive protein (crp)") == {2}
    assert idx.search_documents("(acute (transverse) myelitis)|(elevated c-reactive protein (crp))") == {1, 2}
    idx.close()
    _delete_temp_dir(temp_dir)

def test_get_subterms():
    composite_term = "term1 & term2 | term3"
    subterms = util.get_subterms(composite_term, keep_logical_operators=True)
    assert subterms == ["term1", "&", "term2", "|", "term3"]

    subterms_no_ops = util.get_subterms(composite_term, keep_logical_operators=False)
    assert subterms_no_ops == ["term1", "term2", "term3"]

def test_get_ngrams():
    term = "the quick brown fox"

    uni_grams = util.get_ngrams(term, n=[1])
    assert "the" in uni_grams
    assert "quick" in uni_grams
    assert "the quick" not in uni_grams
    assert "brown fox" not in uni_grams
    assert "the quick brown" not in uni_grams

    bi_grams = util.get_ngrams(term, n=[2])
    assert "the quick" in bi_grams
    assert "quick brown" in bi_grams
    assert "brown fox" in bi_grams
    assert "the" not in bi_grams
    assert "fox" not in bi_grams

    uni_bi_ngrams = util.get_ngrams(term, n=[1, 2])
    assert "the" in uni_bi_ngrams
    assert "the quick" in uni_bi_ngrams
    assert "fox" in uni_bi_ngrams
    assert "quick brown" in uni_bi_ngrams
    assert "the quick brown" not in uni_bi_ngrams

def test_index_abstract():
    index_update = dict()
    abstract = Document(pmid=12345, pub_year=2020, title="The quick brown fox", abstract="jumps over the lazy dog", origin="test.xml.gz")
    util.index_document(abstract, index_update)

    # Check some unigrams
    assert "the" in index_update
    assert "quick" in index_update

    # Check some bigrams
    assert "the quick" in index_update
    assert "brown fox" in index_update

    # Check PMIDs and positions
    assert 12345 in index_update["the"]
    assert 12345 in index_update["the quick"]
    assert len(index_update["brown fox"][12345]) == 1  # "brown fox" appears once
    assert index_update["brown fox"][12345][0] == 2  # position of "brown fox" in title

def test_indexing(temp_dir: str):
    # clean up any existing temp data
    _delete_temp_dir(temp_dir)

    temp_data_dir = os.path.join(temp_dir, "indexing")
    idx = Index(temp_data_dir)
    assert idx is not None
    assert idx.data_dir == temp_data_dir

    # add a document with multiple versions
    doc_v1 = Document(pmid=1, pub_year=2020, title="test abstract", abstract="Test Text Version...1", origin="test1.xml.gz")
    doc_v2 = Document(pmid=1, pub_year=2020, title="test abstract", abstract="Test Text Version...2", origin="test1.xml.gz")
    idx.add_or_update_documents([doc_v1, doc_v2])

    # update citation count
    citation_update_doc_1 = Document(pmid=1, pub_year=None, title=None, abstract=None, origin=None, citation_count=5)
    citation_update_doc_2 = Document(pmid=2, pub_year=None, title=None, abstract=None, origin=None, citation_count=10) # should be ignored, PMID 2 is not in corpus
    idx.add_or_update_documents([citation_update_doc_1, citation_update_doc_2])

    # index the documents
    for _progress in idx.index_documents():
        pass

    # check that only the latest version is indexed
    assert idx.count_documents() == 1
    assert idx.count_documents(2020, 2020) == 1
    assert idx.count_documents(2019, 2019) == 0
    assert idx.count_documents(2019, 2021) == 1
    assert idx.count_documents(2021, 2022) == 0
    assert idx.get_document(1).abstract == doc_v2.abstract
    assert idx.get_document(1).body is not None
    assert idx.get_document(1).citation_count == 5
    assert idx.get_document(2) is None
    assert idx.search_documents("version 1") == set()
    assert idx.search_documents("version 2") == {1}
    assert idx.search_documents("nonexistent") == set()
    assert idx.is_indexing_in_progress() == False

    # note that we have to clear the cache before each call here. this is sort of unique
    # to the testing environment where we want to test multiple year ranges.
    # in a "real life" querying scenario the user would only call search_documents
    # with one year range per job.
    idx.delete_term_from_memory("version 2")
    assert idx.search_documents("version 2", start_year=2020, end_year=2020) == {1}
    idx.delete_term_from_memory("version 2")
    assert idx.search_documents("version 2", start_year=2019, end_year=2019) == set()
    idx.delete_term_from_memory("version 2")
    assert idx.search_documents("version 2", start_year=2019, end_year=2021) == {1}
    idx.delete_term_from_memory("version 2")
    assert idx.search_documents("version 2", start_year=2021, end_year=2022) == set()
    idx.delete_term_from_memory("version 2")

    # close and reopen the index to make sure we can reload the index properly
    idx.close()
    idx = Index(temp_data_dir)
    assert idx.count_documents() == 1
    assert idx.get_document(1).abstract == doc_v2.abstract
    assert idx.get_document(1).citation_count == 5
    assert idx.search_documents("version 1") == set()
    assert idx.search_documents("version 2") == {1}

    # update the index with new versions of the same document
    doc_v3 = Document(pmid=1, pub_year=2020, title="test abstract", abstract="Test Text Version...3", origin="test2.xml.gz")
    doc_v4 = Document(pmid=1, pub_year=2020, title="test abstract", abstract="Test Text Version...4", origin="test2.xml.gz")
    idx.add_or_update_documents([doc_v3, doc_v4])
    for _progress in idx.index_documents():
        pass

    # check that only the latest version is indexed
    assert idx.count_documents() == 1
    assert idx.get_document(1).abstract == doc_v4.abstract
    assert idx.search_documents("version 1") == set()
    assert idx.search_documents("version 2") == set()
    assert idx.search_documents("version 3") == set()
    assert idx.search_documents("version 4") == {1}
    assert idx.search_documents("nonexistent") == set()

    idx.close()

    # clean up temp data
    _delete_temp_dir(temp_dir)


def test_disk_cache(temp_dir: str):
    _delete_temp_dir(temp_dir)

    temp_data_dir = os.path.join(temp_dir, "disk_cache")
    idx = Index(temp_data_dir)
    doc = Document(pmid=1, pub_year=2020, title="test abstract", abstract="the quick brown fox jumps", origin="test1.xml.gz")
    idx.add_or_update_documents([doc])
    for _progress in idx.index_documents():
        pass

    def cached_terms():
        idx._idx_cursor.execute("SELECT term FROM query_cache")
        return {row[0] for row in idx._idx_cursor.fetchall()}

    # only trigrams and up are cached on disk
    assert idx.search_documents("quick") == {1}
    assert idx.search_documents("quick brown") == {1}
    assert idx.search_documents("quick brown fox") == {1}
    assert cached_terms() == {"quick brown fox"}

    # add enough cached terms to need more than one batch of deletes
    for i in range(250):
        idx._idx_cursor.execute("INSERT INTO query_cache (term, data) VALUES (?, ?)", (f"fake term {i}", b""))
    idx._index.commit()

    assert idx.clear_disk_cache() == 251
    assert cached_terms() == set()
    assert idx.clear_disk_cache() == 0

    # searching still works after clearing the cache
    assert idx.search_documents("quick brown fox") == {1}

    idx.close()
    _delete_temp_dir(temp_dir)


class _Corpus:
    """Random documents over a tiny vocabulary, so phrases repeat and overlap a lot,
    with a brute-force phrase search to check the index against."""
    vocab = ["of", "the", "cancer", "cervix", "a", "b"]

    def __init__(self, seed: int):
        import random
        self.rng = random.Random(seed)
        self.docs = dict[int, tuple[str, str]]()

    def random_text(self, min_len: int, max_len: int) -> str:
        return " ".join(self.rng.choice(self.vocab) for _ in range(self.rng.randint(min_len, max_len)))

    def add(self, idx: Index, pmids) -> None:
        new_docs = []
        for pmid in pmids:
            self.docs[pmid] = (self.random_text(0, 6), self.random_text(1, 30))
            title, abstract = self.docs[pmid]
            new_docs.append(Document(pmid=pmid, pub_year=2020, title=title, abstract=abstract, origin="test.xml.gz"))
        idx.add_or_update_documents(new_docs)

    def set_text(self, idx: Index, pmid: int, title: str, abstract: str) -> None:
        self.docs[pmid] = (title, abstract)
        idx.add_or_update_documents([Document(pmid=pmid, pub_year=2020, title=title, abstract=abstract, origin="test.xml.gz")])

    def random_phrase(self) -> str:
        return self.random_text(3, 5)

    def brute_force(self, phrase: str) -> set[int]:
        tokens = phrase.split(" ")
        n = len(tokens)
        found = set()
        for pmid, (title, abstract) in self.docs.items():
            for text in (util.tokenize_text(title), util.tokenize_text(abstract)):
                if any(text[i:i + n] == tokens for i in range(len(text) - n + 1)):
                    found.add(pmid)
        return found

def _cached_entries(idx: Index) -> dict[str, set[int]]:
    from src.indexing.index import _msgpack_load
    idx._idx_cursor.execute("SELECT term, data FROM query_cache")
    return {term: _msgpack_load(data) for term, data in idx._idx_cursor.fetchall()}

def _count_index_searches(idx: Index) -> list[str]:
    searched = []
    original = idx._search_index
    def counting(subterm):
        searched.append(subterm)
        return original(subterm)
    idx._search_index = counting
    return searched

def test_query_cache_updated_from_changed_documents(temp_dir: str):
    _delete_temp_dir(temp_dir)
    idx = Index(os.path.join(temp_dir, "cache_update"))
    corpus = _Corpus(seed=1)
    corpus.add(idx, range(1, 301))
    for _progress in idx.index_documents():
        pass

    phrases = {corpus.random_phrase() for _ in range(60)}
    for phrase in phrases:
        idx.search_documents(phrase)
        idx.delete_term_from_memory(phrase)
    assert set(_cached_entries(idx)) == phrases

    # older versions also cached two-word terms, which search never reads. refreshing the
    # whole cache dropped them, and so must updating it
    idx._idx_cursor.execute("INSERT INTO query_cache (term, data) VALUES (?, ?)", ("unread pair", msgpack.packb([1, 2])))
    idx._index.commit()

    # new documents, and new versions of existing ones (which can gain or lose a phrase)
    corpus.add(idx, range(301, 401))
    corpus.add(idx, range(1, 301, 3))
    searched = _count_index_searches(idx)
    for _progress in idx.index_documents():
        pass

    # every cached phrase was updated without searching the index
    assert searched == []
    entries = _cached_entries(idx)
    assert set(entries) == phrases
    for phrase in phrases:
        assert entries[phrase] == corpus.brute_force(phrase), phrase
        assert idx.search_documents(phrase) == corpus.brute_force(phrase), phrase

    # the tracking tables are emptied once the cache is up to date
    for table in ("query_cache_delta_terms", "query_cache_delta_docs", "query_cache_delta_matches"):
        idx._idx_cursor.execute(f"SELECT COUNT(*) FROM {table}")
        assert idx._idx_cursor.fetchone()[0] == 0

    idx.close()
    _delete_temp_dir(temp_dir)

def test_query_cache_after_crashed_indexing_run(temp_dir: str):
    _delete_temp_dir(temp_dir)
    data_dir = os.path.join(temp_dir, "cache_crash")
    idx = Index(data_dir)
    corpus = _Corpus(seed=2)
    corpus.add(idx, range(1, 301))
    for _progress in idx.index_documents():
        pass

    tracked = {corpus.random_phrase() for _ in range(40)}
    for phrase in tracked:
        idx.search_documents(phrase)
        idx.delete_term_from_memory(phrase)

    # crash right after step 1: documents are indexed but the shards aren't defragmented
    corpus.add(idx, range(301, 401))
    corpus.add(idx, range(1, 301, 4))
    for progress in idx.index_documents():
        if progress >= 0.25:
            break
    idx.close()

    # a phrase cached before the run resumes, from an index missing the new documents
    idx = Index(data_dir)
    late = next(p for p in iter(corpus.random_phrase, None) if p not in tracked)
    idx.search_documents(late)
    idx.delete_term_from_memory(late)

    # more documents arrive, then the run is resumed
    corpus.add(idx, range(401, 451))
    searched = _count_index_searches(idx)
    for _progress in idx.index_documents():
        pass

    # only the phrase cached mid-run had to be searched again
    assert set(searched) <= set(util.get_subterms(late)) | {late}
    entries = _cached_entries(idx)
    assert set(entries) == tracked | {late}
    for phrase in entries:
        assert entries[phrase] == corpus.brute_force(phrase), phrase

    idx.close()
    _delete_temp_dir(temp_dir)

def test_query_cache_after_crashed_run_without_tracking(temp_dir: str):
    _delete_temp_dir(temp_dir)
    data_dir = os.path.join(temp_dir, "cache_crash_untracked")
    idx = Index(data_dir)
    corpus = _Corpus(seed=3)
    corpus.add(idx, range(1, 301))
    for _progress in idx.index_documents():
        pass

    # the cache is empty, so the run tracks nothing; it crashes after step 1
    corpus.add(idx, range(301, 401))
    for progress in idx.index_documents():
        if progress >= 0.25:
            break
    idx.close()

    # phrases cached before the rerun miss the documents that were never checked for them
    idx = Index(data_dir)
    phrases = {corpus.random_phrase() for _ in range(30)}
    for phrase in phrases:
        idx.search_documents(phrase)
        idx.delete_term_from_memory(phrase)
    for _progress in idx.index_documents():
        pass

    entries = _cached_entries(idx)
    assert set(entries) == phrases
    for phrase in phrases:
        assert entries[phrase] == corpus.brute_force(phrase), phrase

    idx.close()
    _delete_temp_dir(temp_dir)

def test_query_cache_document_revised_again_before_resumed_run(temp_dir: str):
    _delete_temp_dir(temp_dir)
    data_dir = os.path.join(temp_dir, "cache_revised_twice")
    idx = Index(data_dir)
    corpus = _Corpus(seed=4)
    corpus.add(idx, range(1, 101))
    corpus.set_text(idx, 2, "", "nothing to see")
    for _progress in idx.index_documents():
        pass

    phrase = "alpha beta gamma"
    idx.search_documents(phrase)
    idx.delete_term_from_memory(phrase)

    # doc 2 gains the phrase, and the run crashes after step 1
    corpus.set_text(idx, 2, "", "alpha beta gamma")
    corpus.add(idx, range(101, 151))
    for progress in idx.index_documents():
        if progress >= 0.25:
            break
    idx.close()

    # doc 2 is revised again to drop the phrase before the run is resumed
    idx = Index(data_dir)
    corpus.set_text(idx, 2, "", "nothing to see again")
    for _progress in idx.index_documents():
        pass

    # the match from the middle version must not stay in the cache
    assert _cached_entries(idx)[phrase] == corpus.brute_force(phrase) == set()

    idx.close()
    _delete_temp_dir(temp_dir)

def test_query_cache_unreadable_entry(temp_dir: str):
    _delete_temp_dir(temp_dir)
    idx = Index(os.path.join(temp_dir, "cache_unreadable"))
    corpus = _Corpus(seed=5)
    corpus.add(idx, range(1, 301))
    for _progress in idx.index_documents():
        pass

    phrases = sorted({corpus.random_phrase() for _ in range(30)})
    for phrase in phrases:
        idx.search_documents(phrase)
        idx.delete_term_from_memory(phrase)

    # one entry can't be decoded; it is searched again instead of updated
    broken = phrases[0]
    idx._idx_cursor.execute("UPDATE query_cache SET data = ? WHERE term = ?", (b"\xc1", broken))
    idx._index.commit()

    corpus.add(idx, range(301, 401))
    corpus.add(idx, range(1, 301, 3))
    searched = _count_index_searches(idx)
    for _progress in idx.index_documents():
        pass

    assert broken in searched
    assert set(searched) <= set(util.get_subterms(broken)) | {broken}
    entries = _cached_entries(idx)
    assert set(entries) == set(phrases)
    for phrase in phrases:
        assert entries[phrase] == corpus.brute_force(phrase), phrase

    idx.close()
    _delete_temp_dir(temp_dir)

@pytest.mark.parametrize("crash_at", [0.80, 0.95])
def test_query_cache_after_crash_during_step_4(temp_dir: str, crash_at: float):
    _delete_temp_dir(temp_dir)
    data_dir = os.path.join(temp_dir, "cache_crash_step_4")
    idx = Index(data_dir)
    corpus = _Corpus(seed=6)
    corpus.add(idx, range(1, 301))
    for _progress in idx.index_documents():
        pass

    phrases = {corpus.random_phrase() for _ in range(50)}
    for phrase in phrases:
        idx.search_documents(phrase)
        idx.delete_term_from_memory(phrase)

    # the run crashes partway through updating the cache. step 4 commits as it goes, so
    # some entries are already updated: commit what was written, as a periodic commit would
    corpus.add(idx, range(301, 341))
    corpus.add(idx, range(1, 301, 4))
    for progress in idx.index_documents():
        if progress >= crash_at:
            break
    idx._index.commit()
    idx.close()

    # the rerun updates every entry again. that's safe: updating twice gives the same result
    idx = Index(data_dir)
    searched = _count_index_searches(idx)
    for _progress in idx.index_documents():
        pass

    assert searched == []
    entries = _cached_entries(idx)
    assert set(entries) == phrases
    for phrase in phrases:
        assert entries[phrase] == corpus.brute_force(phrase), phrase
    for table in ("query_cache_delta_terms", "query_cache_delta_docs", "query_cache_delta_matches"):
        idx._idx_cursor.execute(f"SELECT COUNT(*) FROM {table}")
        assert idx._idx_cursor.fetchone()[0] == 0

    idx.close()
    _delete_temp_dir(temp_dir)

def _delete_temp_dir(temp_dir: str):
    if os.path.exists(temp_dir):
        for root, dirs, files in os.walk(temp_dir, topdown=False):
            for name in files:
                os.remove(os.path.join(root, name))
            for name in dirs:
                os.rmdir(os.path.join(root, name))
        os.rmdir(temp_dir)