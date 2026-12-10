import os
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


def test_row_may_contain():
    """The byte check never misses a PMID that is in the row."""
    import random
    import src.indexing.index as index_mod
    rng = random.Random(5)
    for _ in range(300):
        pmids = rng.sample(range(1, 45_000_000), rng.randint(1, 300))
        if rng.random() < 0.5:
            data = set(pmids)
        else:
            data = {p: sorted(rng.sample(range(0, 70_000), rng.randint(1, 5))) for p in pmids}
        row = index_mod._msgpack_dump(data)
        present = set(rng.sample(pmids, rng.randint(1, min(5, len(pmids)))))
        absent = {rng.randrange(1, 45_000_000) for _ in range(5)} - set(pmids)
        assert index_mod._row_may_contain(row, present)
        assert index_mod._row_may_contain(row, present | absent)
    # small PMIDs are encoded differently; the check doesn't rule them out
    assert index_mod._row_may_contain(index_mod._msgpack_dump({5, 70_000}), {12})

@pytest.mark.parametrize("max_row_bytes", [1_000_000, 64])  # 64: most n-grams span several rows
def test_revised_documents_match_fresh_index(temp_dir: str, monkeypatch, max_row_bytes: int):
    """Revised documents that drop the same n-grams (so one n-gram loses several PMIDs at once),
    indexed in batches smaller than the number of revisions, give the same index as indexing
    the final versions from scratch. PMIDs are real-sized, so the byte check on rows is used.
    With small rows, revisions leave duplicates for defragmentation's integrity check to fix."""
    import random
    import src.indexing.index as index_mod
    _delete_temp_dir(temp_dir)
    rng = random.Random(3)
    words = ["cancer", "of", "the", "cervix", "cell", "growth", "in", "patients"]
    def text(n):
        return " ".join(rng.choice(words) for _ in range(n))

    old = [Document(pmid=40_000_000 + p, pub_year=2020, title=text(5), abstract=text(40), origin="a.xml.gz") for p in range(1, 61)]
    new = [Document(pmid=40_000_000 + p, pub_year=2021, title=text(5), abstract=text(40), origin="b.xml.gz") for p in range(1, 41)]
    final = new + old[40:]

    monkeypatch.setattr(index_mod, "MAX_ROW_BYTES", max_row_bytes)
    incremental = Index(os.path.join(temp_dir, "incremental"))
    incremental.add_or_update_documents(old)
    for _ in incremental.index_documents():
        pass
    incremental.add_or_update_documents(new)
    monkeypatch.setattr(index_mod, "VERSION_CONFLICT_BATCH_SIZE", 7)  # 40 revisions -> 6 batches
    for _ in incremental.index_documents():
        pass

    fresh = Index(os.path.join(temp_dir, "fresh"))
    fresh.add_or_update_documents(final)
    for _ in fresh.index_documents():
        pass

    def all_ngram_data(idx):
        out = {}
        for shard in idx._get_tables("shard_%"):
            for ngram, data in idx._index.execute(f"SELECT ngram, data FROM {shard}"):
                decoded = index_mod._msgpack_load(data)
                merged = out.setdefault(ngram, set() if isinstance(decoded, set) else {})
                assert not set(decoded) & set(merged), f"a PMID is in two rows of {ngram!r}"
                merged.update(decoded)
        return {ngram: data for ngram, data in out.items() if data}

    assert all_ngram_data(incremental) == all_ngram_data(fresh)
    for phrase in ["cancer of the", "the cervix", "patients", "growth in patients"]:
        assert incremental.search_documents(phrase) == fresh.search_documents(phrase)
    incremental.close()
    fresh.close()
    _delete_temp_dir(temp_dir)

def _all_ngram_data(idx):
    """Every n-gram's merged PMID (and position) data across its shard rows."""
    import src.indexing.index as index_mod
    out = {}
    for shard in idx._get_tables("shard_%"):
        for ngram, data in idx._index.execute(f"SELECT ngram, data FROM {shard}"):
            decoded = index_mod._msgpack_load(data)
            merged = out.setdefault(ngram, set() if isinstance(decoded, set) else {})
            for pmid in decoded:
                assert pmid not in merged, f"PMID {pmid} is in more than one row of {ngram!r}"
            merged.update(decoded)
    return {ngram: data for ngram, data in out.items() if data}

def test_revised_again_before_rerun_example(temp_dir: str):
    """#113: a document revised, a run that stops after step 1, and a second revision before
    the rerun. The middle version's n-grams must not end up in the index."""
    _delete_temp_dir(temp_dir)
    data_dir = os.path.join(temp_dir, "revised_twice_example")
    def doc(pmid, abstract):
        return Document(pmid=pmid, pub_year=2000, title="t", abstract=abstract, origin="x")

    idx = Index(data_dir)
    idx.add_or_update_documents([doc(1, "filler words 1"), doc(2, "filler words 2")])
    for _ in idx.index_documents():
        pass

    idx.add_or_update_documents([doc(2, "now alpha beta gamma too")])
    for progress in idx.index_documents():
        if progress >= 0.25:
            break
    idx.close()

    idx = Index(data_dir)
    idx.add_or_update_documents([doc(2, "no phrase any more")])
    for _ in idx.index_documents():
        pass

    assert idx.search_documents("alpha beta gamma") == set()
    assert idx.search_documents("now alpha") == set()
    assert idx.search_documents("now") == set()
    assert idx.search_documents("no phrase any more") == {2}
    assert idx.search_documents("filler words") == {1}

    # every version that was marked indexed is resolved, so another run changes nothing
    idx._corpus_cursor.execute("SELECT COUNT(*) FROM document_versions WHERE pmid = 2 AND is_indexed = 1")
    assert idx._corpus_cursor.fetchone()[0] == 1
    idx.close()
    _delete_temp_dir(temp_dir)

@pytest.mark.parametrize("crash_at", [0.25, 0.40, 0.60])
def test_revised_again_after_crash_matches_fresh_index(temp_dir: str, monkeypatch, crash_at: float):
    """Documents are revised, the run stops partway (after step 1, or partway through step 2
    or 3), some of them and some others are revised again, and the run is resumed. The index
    must equal one built from scratch from the final text, positions included."""
    import random
    import src.indexing.index as index_mod
    _delete_temp_dir(temp_dir)
    rng = random.Random(113)
    words = ["cancer", "of", "the", "cervix", "cell", "growth", "in", "patients", "alpha", "beta"]
    def text(n):
        return " ".join(rng.choice(words) for _ in range(n))
    def version(pmid, year):
        return Document(pmid=40_000_000 + pmid, pub_year=year, title=text(5), abstract=text(30), origin=f"{year}.xml.gz")

    v1 = [version(p, 2020) for p in range(1, 61)]
    v2 = [version(p, 2021) for p in range(1, 41)]      # revised, then the run stops
    v3 = [version(p, 2022) for p in range(21, 51)]     # revised again before the rerun (21-40), or once (41-50)
    final = {d.pmid: d for d in v1 + v2 + v3}

    monkeypatch.setattr(index_mod, "VERSION_CONFLICT_BATCH_SIZE", 7)
    data_dir = os.path.join(temp_dir, "incremental")
    idx = Index(data_dir)
    idx.add_or_update_documents(v1)
    for _ in idx.index_documents():
        pass
    idx.add_or_update_documents(v2)
    for progress in idx.index_documents():
        if progress >= crash_at:
            break
    idx.close()

    idx = Index(data_dir)
    idx.add_or_update_documents(v3)
    for _ in idx.index_documents():
        pass

    fresh = Index(os.path.join(temp_dir, "fresh"))
    fresh.add_or_update_documents(list(final.values()))
    for _ in fresh.index_documents():
        pass

    assert _all_ngram_data(idx) == _all_ngram_data(fresh)
    for phrase in ["cancer of the", "alpha beta", "the cervix", "growth in patients"]:
        assert idx.search_documents(phrase) == fresh.search_documents(phrase), phrase
    idx.close()
    fresh.close()
    _delete_temp_dir(temp_dir)

def _delete_temp_dir(temp_dir: str):
    if os.path.exists(temp_dir):
        for root, dirs, files in os.walk(temp_dir, topdown=False):
            for name in files:
                os.remove(os.path.join(root, name))
            for name in dirs:
                os.rmdir(os.path.join(root, name))
        os.rmdir(temp_dir)