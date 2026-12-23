import os
import pytest
import src.indexing.indexing_util as util
from src.documents.document import Document
from src.indexing.index import Index

@pytest.fixture(autouse=True)
def _defragment_in_this_process(monkeypatch):
    """Defragment in the test's own process (starting worker processes for every small index would
    make the suite much slower). The tests that run it in parallel set INDEXING_WORKERS again."""
    import src.indexing.index as index_mod
    monkeypatch.setattr(index_mod, "INDEXING_WORKERS", 1)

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


def test_year_censoring_matches_brute_force():
    import random
    import numpy as np
    from src.global_vars import MAX_CENSOR_YEAR, MIN_CENSOR_YEAR
    rng = random.Random(9)
    idx = Index.__new__(Index)
    idx._term_cache = {}
    idx.pmid_to_pub_year = np.array([0] + [rng.choice([0, 1950, 1990, 2000, 2010, 2020]) for _ in range(5000)], dtype=np.uint16)
    idx.n_documents = int(np.count_nonzero(idx.pmid_to_pub_year))
    for start, end in [(1990, 2010), (2000, 2000), (MIN_CENSOR_YEAR, 2015), (2011, MAX_CENSOR_YEAR), (2030, 2040)]:
        in_range = {p for p in range(idx.pmid_to_pub_year.size) if start <= idx.pmid_to_pub_year[p] <= end}
        assert idx.count_documents(start, end) == len(in_range)
        assert idx.count_documents(start, end) == len(in_range)  # cached
        pmids = set(rng.sample(range(1, 5001), 800)) | {6000, 7000}  # PMIDs past the array have no year
        assert idx.date_censor_pmids(pmids, start, end) == pmids & in_range
        assert idx.date_censor_pmids(set(), start, end) == set()
    assert idx.count_documents() == idx.n_documents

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
        for check in (lambda p: p, index_mod._pmid_keys):  # a set, or the sorted keys of one
            assert index_mod._row_may_contain(row, check(present))
            assert index_mod._row_may_contain(row, check(present | absent))
    # small PMIDs are encoded differently; the check doesn't rule them out
    assert index_mod._row_may_contain(index_mod._msgpack_dump({5, 70_000}), {12})
    assert index_mod._row_may_contain(index_mod._msgpack_dump({5, 70_000}), index_mod._pmid_keys({12}))
    # PMIDs that aren't in the row are ruled out, below, between and above the ones that are
    row = index_mod._msgpack_dump({70_000, 80_000, 90_000})
    for absent in ({65_536}, {75_000}, {95_000}, {69_999, 89_999}, {4_000_000_000}):
        assert not index_mod._row_may_contain(row, absent)
        assert not index_mod._row_may_contain(row, index_mod._pmid_keys(absent))
    assert index_mod._row_may_contain(row, index_mod._pmid_keys({75_000, 90_000}))
    # nothing to look for
    assert not index_mod._row_may_contain(index_mod._msgpack_dump({70_000}), set())

def _n_encoded_entries(data: bytes) -> int:
    """Entries in an encoded row as written, counting a repeated PMID each time (decoding a map
    keeps only the last of a repeated key)."""
    import msgpack
    unpacker = msgpack.Unpacker()
    unpacker.feed(data)
    try:
        return unpacker.read_map_header()
    except msgpack.UnpackValueError:
        unpacker = msgpack.Unpacker()
        unpacker.feed(data)
        return unpacker.read_array_header()

def _all_ngram_data(idx):
    """Every n-gram's merged PMID (and position) data across its shard rows. Checks that no PMID
    is in an n-gram twice, in one row or in two."""
    import src.indexing.index as index_mod
    out = {}
    for shard in idx._get_tables("shard_%"):
        for ngram, data in idx._index.execute(f"SELECT ngram, data FROM {shard}"):
            decoded = index_mod._msgpack_load(data)
            assert _n_encoded_entries(data) == len(decoded), f"a PMID is in one row of {ngram!r} more than once"
            merged = out.setdefault(ngram, set() if isinstance(decoded, set) else {})
            for pmid in decoded:
                assert pmid not in merged, f"PMID {pmid} is in more than one row of {ngram!r}"
            merged.update(decoded)
    return {ngram: data for ngram, data in out.items() if data}

@pytest.mark.parametrize("max_row_bytes", [1_000_000, 200, 64])  # 64: most n-grams span several rows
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

    # spread over 4 documents_XXm tables: each gives an n-gram its own fragment, so a merge split
    # over several rows can put a revised document's old and new versions in different rows
    def pmid(p):
        return 30_000_000 + (p % 4) * 1_000_000 + p
    old = [Document(pmid=pmid(p), pub_year=2020, title=text(5), abstract=text(40), origin="a.xml.gz") for p in range(1, 61)]
    new = [Document(pmid=pmid(p), pub_year=2021, title=text(5), abstract=text(40), origin="b.xml.gz") for p in range(1, 41)]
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

    assert _all_ngram_data(incremental) == _all_ngram_data(fresh)
    for phrase in ["cancer of the", "the cervix", "patients", "growth in patients"]:
        assert incremental.search_documents(phrase) == fresh.search_documents(phrase)
    incremental.close()
    fresh.close()
    _delete_temp_dir(temp_dir)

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

class _SimulatedCrash(Exception):
    pass

class _CrashBetweenCommits:
    """Wraps an Index's two connections so that, once armed, the n-th index commit goes through
    and the corpus commit right after it raises: the run stops between the two commits."""
    def __init__(self, idx, nth_index_commit: int):
        self.armed = False
        self.index_commits = 0
        crash = self
        class _Index:
            def __getattr__(self, name):
                return getattr(idx_conn, name)
            def commit(self):
                idx_conn.commit()
                if crash.armed:
                    crash.index_commits += 1
        class _Corpus:
            def __getattr__(self, name):
                return getattr(corpus_conn, name)
            def commit(self):
                if crash.armed and crash.index_commits == nth_index_commit:
                    raise _SimulatedCrash()
                corpus_conn.commit()
        idx_conn, corpus_conn = idx._index, idx._corpus
        idx._index, idx._corpus = _Index(), _Corpus()

@pytest.mark.parametrize("workers", [1, 3])
def test_revised_after_crashes_with_multi_row_ngrams(temp_dir: str, monkeypatch, workers: int):
    """Ron's stress test (#107), made small enough for the suite: n-grams that span several shard
    rows ('the', 'of the'), PMIDs below 65,536 (never byte-checked, always decoded) as well as
    large ones spread over several documents_XXm tables, a run that stops after step 1 followed by
    second revisions, and a resumed run that stops between the index and corpus commits of a
    step 3 batch. After one more run, the index must equal a fresh build."""
    import random
    import src.indexing.index as index_mod
    _delete_temp_dir(temp_dir)
    monkeypatch.setattr(index_mod, "MAX_ROW_BYTES", 1_000)
    monkeypatch.setattr(index_mod, "VERSION_CONFLICT_BATCH_SIZE", 7)
    monkeypatch.setattr(index_mod, "INDEXING_WORKERS", workers)
    rng = random.Random(107)
    words = ["cell", "growth", "tumor", "patients", "alpha", "beta"]
    def version(pmid, year, common=True):
        body = " ".join(rng.choice(words) for _ in range(6))
        return Document(pmid=pmid, pub_year=year, title="t", abstract=f"effect of the {body}" if common else body, origin=f"{year}.xml.gz")

    pmids = list(range(1, 151))                                                          # small: decoded
    pmids += [m * 1_000_000 + k for m in range(30, 34) for k in range(1, 41)]            # large, 4 tables
    v1 = {p: version(p, 2020) for p in pmids}
    revised = rng.sample(pmids, 120)
    v2 = {p: version(p, 2021, common=rng.random() < 0.5) for p in revised}               # half drop "of the"
    revised_again = rng.sample(revised, 60) + rng.sample([p for p in pmids if p not in v2], 20)
    v3 = {p: version(p, 2022, common=rng.random() < 0.5) for p in revised_again}
    final = {**v1, **v2, **v3}

    data_dir = os.path.join(temp_dir, "incremental")
    idx = Index(data_dir)
    idx.add_or_update_documents(list(v1.values()))
    for _ in idx.index_documents():
        pass
    idx.add_or_update_documents(list(v2.values()))
    for progress in idx.index_documents():
        if progress >= 0.25:  # stop after step 1
            break
    idx.close()

    idx = Index(data_dir)
    idx.add_or_update_documents(list(v3.values()))
    crash = _CrashBetweenCommits(idx, nth_index_commit=2)
    with pytest.raises(_SimulatedCrash):
        for progress in idx.index_documents():
            if progress >= 0.5:  # defragmenting done; crash in the 2nd batch of step 3
                crash.armed = True
    idx.close()

    idx = Index(data_dir)
    for _ in idx.index_documents():
        pass

    fresh = Index(os.path.join(temp_dir, "fresh"))
    fresh.add_or_update_documents(list(final.values()))
    for _ in fresh.index_documents():
        pass

    # the test only means something if common n-grams really span several rows
    rows_per_ngram = {}
    for shard in idx._get_tables("shard_%"):
        for (ngram,) in idx._index.execute(f"SELECT ngram FROM {shard}"):
            rows_per_ngram[ngram] = rows_per_ngram.get(ngram, 0) + 1
    assert rows_per_ngram["the"] > 1 and rows_per_ngram["of the"] > 1

    assert _all_ngram_data(idx) == _all_ngram_data(fresh)
    for phrase in ["effect of the", "the cell", "tumor patients", "alpha"]:
        assert idx.search_documents(phrase) == fresh.search_documents(phrase), phrase
    idx._corpus_cursor.execute("SELECT COUNT(*) FROM (SELECT pmid FROM document_versions WHERE is_indexed = 1 GROUP BY pmid HAVING COUNT(*) > 1)")
    assert idx._corpus_cursor.fetchone()[0] == 0
    idx.close()
    fresh.close()
    _delete_temp_dir(temp_dir)

def test_parallel_indexing_matches_serial(temp_dir: str, monkeypatch):
    """Indexing with worker processes (defragmenting, and deleting revised documents' old n-grams)
    writes exactly the rows indexing in one process does (apart from the random UUIDs of new rows),
    including revised documents and multi-row n-grams."""
    import random
    import src.indexing.index as index_mod
    _delete_temp_dir(temp_dir)
    monkeypatch.setattr(index_mod, "MAX_ROW_BYTES", 300)
    rng = random.Random(42)
    words = ["cancer", "of", "the", "cervix", "cell", "growth", "in", "patients", "alpha", "beta"]
    def docs(pmids, year):
        return [Document(pmid=p, pub_year=year, title=" ".join(rng.choice(words) for _ in range(4)),
                         abstract=" ".join(rng.choice(words) for _ in range(30)), origin=f"{year}.xml") for p in pmids]
    pmids = [m * 1_000_000 + k for m in range(30, 34) for k in range(1, 61)] + list(range(1, 41))
    v1, v2 = docs(pmids, 2020), docs(rng.sample(pmids, 90), 2021)

    def build(workers):
        monkeypatch.setattr(index_mod, "INDEXING_WORKERS", workers)
        idx = Index(os.path.join(temp_dir, f"workers_{workers}"))
        for batch in (v1, v2):
            idx.add_or_update_documents(batch)
            for _ in idx.index_documents():
                pass
        rows = {}
        for shard in idx._get_tables("shard_%"):
            for ngram, data, size in idx._index.execute(f"SELECT ngram, data, size FROM {shard} ORDER BY ngram, size, data"):
                rows.setdefault(ngram, []).append((index_mod._msgpack_load(data), size))
        data = _all_ngram_data(idx)
        idx.close()
        return rows, data

    serial_rows, serial_data = build(1)
    parallel_rows, parallel_data = build(3)
    assert parallel_data == serial_data
    assert parallel_rows == serial_rows
    _delete_temp_dir(temp_dir)

def test_parallel_fragments_match_serial(temp_dir: str, monkeypatch):
    """Tokenizing batches in worker processes writes the same fragments, in the same order, as
    tokenizing them in one process, so a document's newest version is still merged last."""
    import random
    import src.indexing.index as index_mod
    _delete_temp_dir(temp_dir)
    monkeypatch.setattr(index_mod, "DOCUMENT_BATCH_SIZE", 23)
    rng = random.Random(7)
    words = ["cancer", "of", "the", "cervix", "cell", "growth", "in", "patients", "alpha", "beta"]
    docs = [Document(pmid=p, pub_year=2020, title=" ".join(rng.choice(words) for _ in range(4)),
                     abstract=" ".join(rng.choice(words) for _ in range(30)), origin="x.xml")
            for p in [m * 1_000_000 + k for m in range(30, 33) for k in range(1, 101)]]

    def fragments(workers):
        monkeypatch.setattr(index_mod, "INDEXING_WORKERS", workers)
        idx = Index(os.path.join(temp_dir, f"workers_{workers}"))
        idx.add_or_update_documents(docs)
        for progress in idx.index_documents():
            if progress >= 0.25:
                break
        tables = {t: idx._index.execute(f"SELECT ngram, data FROM {t} ORDER BY rowid").fetchall()
                  for t in idx._get_tables("fragmented_%")}
        indexed = idx._corpus.execute("SELECT COUNT(*) FROM documents_30m WHERE is_indexed = 1").fetchone()[0]
        idx.close()
        return tables, indexed

    serial, n_serial = fragments(1)
    parallel, n_parallel = fragments(3)
    assert n_serial == n_parallel == 100
    assert sum(len(rows) for rows in serial.values()) > 0
    assert parallel == serial
    _delete_temp_dir(temp_dir)

def _delete_temp_dir(temp_dir: str):
    if os.path.exists(temp_dir):
        for root, dirs, files in os.walk(temp_dir, topdown=False):
            for name in files:
                os.remove(os.path.join(root, name))
            for name in dirs:
                os.rmdir(os.path.join(root, name))
        os.rmdir(temp_dir)

def test_cheapest_bi_gram_cover():
    from src.indexing.index import _cheapest_bi_gram_cover
    # 'cancer of the cervix': skip the huge 'of the'
    assert _cheapest_bi_gram_cover([10, 1000, 10]) == [0, 2]
    # every token must stay covered, so no gap of more than one bi-gram
    assert _cheapest_bi_gram_cover([10, 1000, 999, 10]) == [0, 2, 3]
    assert _cheapest_bi_gram_cover([5]) == [0]
    assert _cheapest_bi_gram_cover([5, 5]) == [0, 1]

def test_phrase_search_matches_brute_force(temp_dir: str):
    import random
    _delete_temp_dir(temp_dir)
    temp_data_dir = os.path.join(temp_dir, "phrases")
    idx = Index(temp_data_dir)

    # a tiny vocabulary makes repeated and overlapping phrases common
    rng = random.Random(0)
    vocab = ["of", "the", "cancer", "cervix", "a", "b"]
    docs = {}
    for pmid in range(1, 301):
        title = " ".join(rng.choice(vocab) for _ in range(rng.randint(0, 6)))
        abstract = " ".join(rng.choice(vocab) for _ in range(rng.randint(1, 30)))
        docs[pmid] = (title.split(), abstract.split())
    idx.add_or_update_documents([Document(pmid=p, pub_year=2020, title=" ".join(t), abstract=" ".join(a), origin="test.xml.gz") for p, (t, a) in docs.items()])
    for _progress in idx.index_documents():
        pass

    def brute_force(phrase: list[str]) -> set[int]:
        n = len(phrase)
        # phrases never span the title and abstract
        return {p for p, (t, a) in docs.items()
                if any(text[i:i + n] == phrase for text in (t, a) for i in range(len(text) - n + 1))}

    for _ in range(200):
        phrase = [rng.choice(vocab) for _ in range(rng.randint(3, 6))]
        term = " ".join(phrase)
        assert idx.search_documents(term) == brute_force(phrase), term
        idx.delete_term_from_memory(term)

    assert idx.search_documents("cancer zzz cervix") == set()

    # a phrase that repeats a bi-gram loads it once
    loads = []
    get_ngram_data = idx._get_ngram_data
    idx._get_ngram_data = lambda ngram: loads.append(ngram) or get_ngram_data(ngram)
    phrase = "a b a b a b a"
    assert idx.search_documents(phrase) == brute_force(phrase.split())
    assert loads and len(loads) == len(set(loads)), loads
    idx.close()
    _delete_temp_dir(temp_dir)
