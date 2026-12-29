import io
import json
import os
import shutil
import time
import pytest
import src.indexing.synonyms as synonyms
from src.documents.document import Document
from src.indexing.index import Index
from src.kinderminer_algorithm import kinderminer_search

# a tiny stand-in for the MeSH synonym table, so tests don't download MeSH
MESH_GROUPS = [
    ["Breast Cancer", "Mammary Cancer", "Cancer of the Breast"],
    ["Acquired Immunodeficiency Syndrome", "AIDS"],
    ["Myocardial Infarction", "Heart Attack"],
]

@pytest.fixture
def data_dir():
    path = os.path.join(os.getcwd(), "tests", "tmp", "synonyms")
    shutil.rmtree(path, ignore_errors=True)
    os.makedirs(path)
    synonyms.save_synonym_table(path, 9999, MESH_GROUPS)
    synonyms._synonym_cache.clear()
    synonyms._last_checked.clear()
    synonyms._verb_cache.clear()
    synonyms._possessive_cache.clear()
    synonyms.get_variants.cache_clear()
    yield path
    shutil.rmtree(path, ignore_errors=True)

def test_plural_and_singular(data_dir: str):
    assert synonyms.get_variants("tumor", data_dir) == ["tumor", "tumors"]
    assert synonyms.get_variants("tumors", data_dir) == ["tumors", "tumor"]
    assert synonyms.get_variants("mice", data_dir) == ["mice", "mouse"]

    # only the last word is inflected
    assert synonyms.get_variants("lung tumor", data_dir) == ["lung tumor", "lung tumors"]

def test_mesh_synonyms(data_dir: str):
    variants = synonyms.get_variants("breast cancer", data_dir)
    assert variants[0] == "breast cancer"
    assert "mammary cancer" in variants
    assert "cancer of the breast" in variants
    assert "breast cancers" in variants
    assert "mammary cancers" in variants

    # a plural query still finds the singular MeSH term's synonyms
    assert "myocardial infarction" in synonyms.get_variants("heart attacks", data_dir)

def test_acronyms_are_not_inflected(data_dir: str):
    variants = synonyms.get_variants("AIDS", data_dir)
    assert "aid" not in variants
    assert "acquired immunodeficiency syndrome" in variants

    # acronym synonyms are only searched for when the user wrote the acronym,
    # since lowercase acronyms collide with ordinary words
    variants = synonyms.get_variants("acquired immunodeficiency syndrome", data_dir)
    assert "aids" not in variants
    assert "aid" not in variants

def test_expand_composite_term(data_dir: str):
    expanded = synonyms.expand_term("tumor & (rat | heart attack)", data_dir)
    assert expanded == "(tumor|tumors)&((rat)|(heart attack|heart attacks|myocardial infarction|myocardial infarctions))"

def test_expansion_stays_under_subterm_limit(data_dir: str):
    term = "|".join(f"tumor{i} x" for i in range(60)) + "|breast cancer"
    expanded = synonyms.expand_term(term, data_dir)
    n_subterms = expanded.count("|") + 1
    assert n_subterms <= synonyms.MAX_SUBTERMS

def test_term_over_the_subterm_limit_is_not_expanded(data_dir: str):
    # it's rejected by search_documents() as without expansion, not silently cut down
    term = "|".join(f"tumor{i}" for i in range(synonyms.MAX_SUBTERMS + 1))
    assert synonyms.expand_term(term, data_dir) == term

def test_search_with_expansion(data_dir: str):
    idx = Index(data_dir)
    idx.add_or_update_documents([
        Document(pmid=1, pub_year=2020, title="breast cancer", abstract="a study", origin="test.xml.gz"),
        Document(pmid=2, pub_year=2020, title="breast cancers", abstract="a study", origin="test.xml.gz"),
        Document(pmid=3, pub_year=2020, title="mammary cancer", abstract="a study", origin="test.xml.gz"),
        Document(pmid=4, pub_year=2020, title="lung cancer", abstract="a study", origin="test.xml.gz"),
    ])
    for _progress in idx.index_documents():
        pass
    # the expanded term is an ordinary query: search runs it as is
    def expanded(term):
        return synonyms.expand_term(term, data_dir, idx.stored_ngram_sizes)
    assert idx.search_documents("breast cancer") == {1}
    assert idx.search_documents(expanded("breast cancer")) == {1, 2, 3}
    assert idx.search_documents(expanded("breast cancer & study")) == {1, 2, 3}

    result = kinderminer_search(idx, expanded("breast cancer"), "study")
    assert result["a_count"] == 3 and result["ab_count"] == 3
    idx.close()

def _make_outdated(data_dir: str):
    synonyms.save_synonym_table(data_dir, 2000, MESH_GROUPS)
    synonyms._synonym_cache.clear()

def test_refresh_rebuilds_when_the_next_mesh_year_is_released(data_dir: str, monkeypatch):
    _make_outdated(data_dir)
    built = []
    def fake_build(data_dir: str, year: int | None = None):
        built.append(year)
        synonyms.save_synonym_table(data_dir, year, [["Heart Attack", "Cardiac Infarction"]])
    monkeypatch.setattr(synonyms, "build_synonym_table", fake_build)

    monkeypatch.setattr(synonyms, "_mesh_released", lambda year: False)
    assert synonyms.refresh_synonym_table(data_dir)["year"] == 2000 and built == []
    monkeypatch.setattr(synonyms, "_mesh_released", lambda year: year == 2001)
    assert synonyms.refresh_synonym_table(data_dir)["year"] == 2001 and built == [2001]
    synonyms._synonym_cache.clear()
    assert "cardiac infarction" in synonyms.get_variants("heart attack", data_dir)

def test_outdated_table_is_kept_if_refresh_fails(data_dir: str, monkeypatch):
    _make_outdated(data_dir)
    def failing_build(data_dir: str, year: int | None = None):
        raise synonyms.FastKmException("NLM unreachable")
    monkeypatch.setattr(synonyms, "build_synonym_table", failing_build)
    monkeypatch.setattr(synonyms, "_mesh_released", lambda year: True)
    assert synonyms.refresh_synonym_table(data_dir)["year"] == 2000
    assert "myocardial infarction" in synonyms.get_variants("heart attack", data_dir)

def test_missing_table_fails_refresh_if_build_fails(tmp_path, monkeypatch):
    def failing_build(data_dir: str, year: int | None = None):
        raise synonyms.FastKmException("NLM unreachable")
    monkeypatch.setattr(synonyms, "build_synonym_table", failing_build)
    with pytest.raises(synonyms.FastKmException):
        synonyms.refresh_synonym_table(str(tmp_path))

def test_expansion_never_downloads_or_builds(data_dir: str, monkeypatch):
    def fail(*args, **kwargs):
        raise AssertionError("expansion tried to build the synonym table")
    monkeypatch.setattr(synonyms, "build_synonym_table", fail)
    monkeypatch.setattr(synonyms, "_mesh_released", fail)

    # an older MeSH year's table is used as it is
    _make_outdated(data_dir)
    assert "myocardial infarction" in synonyms.get_variants("heart attack", data_dir)

    # no table, or one in an old format: a clear error saying how to build it
    for old in ({"year": 9999, "groups": [["heart attack", "myocardial infarction"]], "acronyms": []}, None):
        path = os.path.join(data_dir, synonyms.SYNONYMS_FILENAME)
        if old is None:
            os.remove(path)
        else:
            with open(path, "w") as f:
                json.dump(old, f)
        synonyms._synonym_cache.clear()
        synonyms.get_variants.cache_clear()
        with pytest.raises(synonyms.FastKmException, match="build_synonym_tables"):
            synonyms.get_variants("heart attack", data_dir)

def test_old_table_format_is_rebuilt_by_refresh(data_dir: str, monkeypatch):
    with open(os.path.join(data_dir, synonyms.SYNONYMS_FILENAME), "w") as f:
        json.dump({"year": 9999, "groups": [["heart attack", "myocardial infarction"]], "acronyms": []}, f)
    built = []
    def fake_build(data_dir: str, year: int | None = None):
        built.append(year)
        synonyms.save_synonym_table(data_dir, 9999, [["Heart Attack", "Cardiac Infarction"]])
    monkeypatch.setattr(synonyms, "build_synonym_table", fake_build)
    synonyms.refresh_synonym_table(data_dir)
    assert built == [None]  # no usable table: the newest MeSH year that's out
    synonyms._synonym_cache.clear()
    assert "cardiac infarction" in synonyms.get_variants("heart attack", data_dir)

class _FakeResponse(io.BytesIO):
    def __init__(self, url: str, content_type: str, body: bytes = b""):
        super().__init__(body)
        self._url, self.headers = url, {"Content-Type": content_type}
    def geturl(self):
        return self._url

def test_mesh_download_detects_nlm_error_pages(tmp_path, monkeypatch):
    # NLM answers a missing file with a redirect to an HTML page and a success status. in Dec 2026
    # the .gz links for 2027 did that while the .xml ones worked
    xml = b"<Records><DescriptorRecord><ConceptList><Concept><TermList><Term><String>Heart Attack</String></Term><Term><String>Cardiac Infarction</String></Term></TermList></Concept></ConceptList></DescriptorRecord></Records>"
    def fake_urlopen(url, timeout=None):
        if url.endswith(".gz") or "2028" in url:
            return _FakeResponse("https://www.nlm.nih.gov/admin/bad_url.html", "text/html")
        return _FakeResponse(url, "text/xml", xml)
    monkeypatch.setattr(synonyms.urllib.request, "urlopen", fake_urlopen)
    assert synonyms._mesh_released(2027)
    assert not synonyms._mesh_released(2028)
    assert synonyms._download_and_parse_mesh("desc", 2027, str(tmp_path)) == [["Heart Attack", "Cardiac Infarction"]]
    with pytest.raises(synonyms.FastKmException, match="bad_url"):
        synonyms._download_and_parse_mesh("desc", 2028, str(tmp_path))
    assert os.listdir(tmp_path) == []  # temporary downloads are removed

def test_parse_mesh_xml():
    xml = b"""<?xml version="1.0"?>
<Records>
<DescriptorRecord>
  <ConceptList>
   <Concept PreferredConceptYN="Y">
    <TermList>
     <Term><String>Breast Neoplasms</String></Term>
     <Term><String>Breast Tumors</String></Term>
     <Term><String>Neoplasms, Breast</String></Term>
    </TermList>
   </Concept>
   <Concept PreferredConceptYN="N">
    <TermList>
     <Term><String>Breast Cancer</String></Term>
     <Term><String>Mammary Cancer</String></Term>
     <Term><String>BC (Breast Cancer)</String></Term>
    </TermList>
   </Concept>
  </ConceptList>
</DescriptorRecord>
<SupplementalRecord>
  <ConceptList>
   <Concept PreferredConceptYN="Y">
    <TermList><Term><String>abemaciclib</String></Term></TermList>
   </Concept>
   <Concept PreferredConceptYN="N">
    <TermList>
     <Term><String>LY2835219</String></Term>
     <Term><String>LY-2835219</String></Term>
    </TermList>
   </Concept>
   <Concept PreferredConceptYN="N">
    <TermList><Term><String>Verzenio</String></Term></TermList>
   </Concept>
  </ConceptList>
</SupplementalRecord>
</Records>"""
    assert synonyms._parse_mesh_xml(io.BytesIO(xml)) == [
        # descriptor concepts stay separate, so 'breast cancer' doesn't broaden to 'breast tumors'
        # an inverted heading is kept to look the group up, not to be searched
        ["Breast Neoplasms", "Breast Tumors", synonyms.LOOKUP_ONLY + "Neoplasms, Breast"],
        ["Breast Cancer", "Mammary Cancer"],
        # a supplementary record's concepts are one substance
        ["abemaciclib", "LY2835219", "LY-2835219", "Verzenio"],
    ]

def test_codes_are_synonyms_but_word_acronyms_are_not(data_dir: str):
    synonyms.save_synonym_table(data_dir, 9999, [["abemaciclib", "LY2835219", "Verzenio"], ["Multiple Sclerosis", "MS"]])
    synonyms._synonym_cache.clear()
    variants = synonyms.get_variants("abemaciclib", data_dir)
    assert variants[0] == "abemaciclib"
    assert {"ly2835219", "ly 2835219", "verzenio"} <= set(variants)
    assert "ms" not in synonyms.get_variants("multiple sclerosis", data_dir)

def test_singulars_ending_in_s(data_dir: str):
    assert synonyms.get_variants("multiple sclerosis", data_dir) == ["multiple sclerosis", "multiple scleroses"]
    assert synonyms.get_variants("virus", data_dir) == ["virus", "viruses"]

def test_parse_hgnc_tsv():
    tsv = "\n".join([
        "hgnc_id\tsymbol\tname\tstatus\talias_symbol\tprev_symbol",
        'HGNC:1773\tCDK4\tcyclin dependent kinase 4\tApproved\tPSK-J3\t',
        'HGNC:1787\tCDKN2A\tcyclin dependent kinase inhibitor 2A\tApproved\t"p16|ARF|p1"\t"CDKN2|MLM"',
        'HGNC:9999\tFAKE1\tfake gene 1\tApproved\t"p1|CDKN2"\t',
        'HGNC:9998\tOLD1\told gene 1\tEntry Withdrawn\t\t',
    ])
    assert synonyms._parse_hgnc_tsv(tsv) == [
        ["CDK4", "cyclin dependent kinase 4", "PSK-J3"],
        # 'CDKN2' and 'p1' name two genes, so neither gene gets them,
        # and 'MLM' and 'ARF' read as ordinary words once lowercased
        ["CDKN2A", "cyclin dependent kinase inhibitor 2A", "p16"],
        ["FAKE1", "fake gene 1"],
    ]

def test_gene_synonyms(data_dir: str):
    synonyms.save_synonym_table(data_dir, 9999, [["CDKN2A", "cyclin dependent kinase inhibitor 2A", "MLM", "ARF", "p16"]])
    synonyms._synonym_cache.clear()

    variants = synonyms.get_variants("CDKN2A", data_dir)
    assert "cyclin dependent kinase inhibitor 2a" in variants
    assert "p16" in variants
    # all-letter aliases are ordinary words once lowercased ('arf' is also acute renal failure)
    assert "arf" not in variants
    assert "mlm" not in variants

    assert "cdkn2a" in synonyms.get_variants("p16", data_dir)

def test_gene_aliases_must_look_like_identifiers():
    tsv = "\n".join([
        "hgnc_id\tsymbol\tname\tstatus\talias_symbol\tprev_symbol",
        'HGNC:1\tWDHD1\tWD repeat and HMG-box DNA binding protein 1\tApproved\t"AND-1|CTF4"\t',
        'HGNC:2\tELL\telongation factor for RNA polymerase II\tApproved\t"Men|ELL1"\t',
        'HGNC:3\tPLXNA3\tplexin A3\tApproved\t"6-3|XAP-6"\t',
        'HGNC:4\tCXCL8\tC-X-C motif chemokine ligand 8\tApproved\t"IL-8|NAP-1"\t',
        # 'COX-2' is spelled differently from PTGS2's 'COX2', but names the same thing
        'HGNC:5\tPTGER2\tprostaglandin E receptor 2\tApproved\t"COX-2|EP2"\t',
        'HGNC:6\tPTGS2\tprostaglandin-endoperoxide synthase 2\tApproved\t"COX2|PHS-2"\t',
    ])
    assert synonyms._parse_hgnc_tsv(tsv) == [
        ["WDHD1", "WD repeat and HMG-box DNA binding protein 1", "CTF4"],
        ["ELL", "elongation factor for RNA polymerase II", "ELL1"],
        ["PLXNA3", "plexin A3", "XAP-6"],
        ["CXCL8", "C-X-C motif chemokine ligand 8", "IL-8", "NAP-1"],
        ["PTGER2", "prostaglandin E receptor 2", "EP2"],
        ["PTGS2", "prostaglandin-endoperoxide synthase 2", "PHS-2"],
    ]

def test_fields_of_study_are_not_singularized(data_dir: str):
    assert synonyms.get_variants("genetics", data_dir) == ["genetics"]
    assert "antibiotics" in synonyms.get_variants("antibiotic", data_dir)

def test_hyphenated_names(data_dir: str):
    # 'IL-6' is indexed as 'il 6'
    assert synonyms.get_variants("IL6", data_dir) == ["il6", "il 6"]
    assert synonyms.get_variants("IL-6", data_dir) == ["il 6", "il6"]
    # a single letter would match ordinary text, like 'p 53' in 'p = 0.53'
    assert synonyms.get_variants("p53", data_dir) == ["p53"]
    # not when the letters are a word often followed by a number: 'the ratio is 2', 'stage 4'
    assert synonyms.get_variants("IS2", data_dir) == ["is2"]
    assert synonyms.get_variants("stage4", data_dir) == ["stage4"]

def test_gene_aliases_are_not_split(data_dir: str):
    # HGNC writes TCF15's aliases as 'EC2' and 'PART5'. split, they match ordinary text ('EC 2',
    # 'part 5'); on real data such splits mostly did. official symbols are still split
    # ('TCF15' -> 'tcf 15'), so is what the user typed, and aliases are still joined
    # ('Ki-67' -> 'ki67'), since a single token can't match running text.
    synonyms.save_synonym_table(data_dir, 9999, [["TCF15", "transcription factor 15", "EC2", "PART5", "Ki-67"]],
                                gene_symbols=["TCF15"], gene_aliases=["EC2", "PART5", "Ki-67"])
    synonyms._synonym_cache.clear()

    variants = synonyms.get_variants("TCF15", data_dir)
    assert {"tcf15", "tcf 15", "ec2", "part5", "ki 67", "ki67"} <= set(variants)
    assert "ec 2" not in variants
    assert "part 5" not in variants
    assert "ec 2" in synonyms.get_variants("EC2", data_dir)

def test_hgnc_aliases():
    tsv = "\n".join([
        "hgnc_id\tsymbol\tname\tstatus\talias_symbol\tprev_symbol",
        'HGNC:1\tTCF15\ttranscription factor 15\tApproved\t"EC2|PART5"\t"BHLHA40"',
        # an alias that is also another gene's symbol is a symbol
        'HGNC:2\tEC2X\tfake gene\tApproved\t"TCF15"\t',
        'HGNC:3\tOLD1\told gene 1\tEntry Withdrawn\t"OLDALIAS1"\t',
    ])
    assert synonyms._hgnc_aliases(tsv) == ["EC2", "PART5"]

def test_typed_acronyms_only_match_acronyms(data_dir: str):
    synonyms.save_synonym_table(data_dir, 9999, [["Id", "Ids"], ["IDS", "iduronate 2-sulfatase", "ID2S"],
                                                 ["Acquired Immunodeficiency Syndrome", "AIDS"]])
    synonyms._synonym_cache.clear()
    assert "id" not in synonyms.get_variants("IDS", data_dir)
    assert "iduronate 2 sulfatase" in synonyms.get_variants("IDS", data_dir)
    assert "iduronate 2 sulfatase" not in synonyms.get_variants("ids", data_dir)
    # an acronym written in lowercase still finds its synonyms when it isn't also a word
    assert "acquired immunodeficiency syndrome" in synonyms.get_variants("aids", data_dir)

def test_phrases_with_function_words_are_not_inflected(data_dir: str):
    assert synonyms.get_variants("cancer of the cervix", data_dir) == ["cancer of the cervix"]
    assert synonyms.get_variants("lung tumor", data_dir) == ["lung tumor", "lung tumors"]

def test_words_typed_in_capitals(data_dir: str):
    synonyms.save_synonym_table(data_dir, 9999, [["Abacavir", "Ziagen"], ["IDS", "iduronate 2-sulfatase"], ["Id", "Ids"]])
    synonyms._synonym_cache.clear()
    # drug lists are often in capitals; a word only known as a word is still expanded and inflected
    assert synonyms.get_variants("ABACAVIR", data_dir) == synonyms.get_variants("abacavir", data_dir)
    assert "ziagen" in synonyms.get_variants("ABACAVIR", data_dir)
    # but a capitalized term that is also an acronym is still only an acronym
    assert "id" not in synonyms.get_variants("IDS", data_dir)

def test_stray_parentheses_are_ignored(data_dir: str):
    # e.g. 'PROTEASE)' in a pasted drug list; the expanded query must still be valid
    assert synonyms.expand_term("tumor)", data_dir) == synonyms.expand_term("tumor", data_dir)
    assert synonyms.expand_term("(tumor", data_dir) == synonyms.expand_term("tumor", data_dir)
    # parentheses used as text, e.g. '(+)-aldosterone'
    assert synonyms.expand_term("(+)-tumor", data_dir) == synonyms.expand_term("tumor", data_dir)
    assert synonyms.expand_term("heart attack (acute)", data_dir) == synonyms.expand_term("heart attack acute", data_dir)
    # but grouping parentheses are kept
    assert synonyms.expand_term("(tumor|rat)&heart attack", data_dir).startswith("((tumor|tumors)|(rat))&")

def test_build_script_refreshes_the_synonym_table(data_dir: str, monkeypatch):
    from src.indexing.build_synonym_tables import build_synonym_tables
    _make_outdated(data_dir)
    monkeypatch.setattr(synonyms, "_mesh_released", lambda year: True)
    def fake_build(data_dir: str, year: int | None = None):
        synonyms.save_synonym_table(data_dir, 9999, [["Heart Attack", "Cardiac Infarction"]])
    monkeypatch.setattr(synonyms, "build_synonym_table", fake_build)

    idx = Index(data_dir)
    idx.add_or_update_documents([Document(pmid=1, pub_year=2020, title="a study", abstract="heart attack", origin="test.xml.gz")])
    for _progress in idx.index_documents():
        pass
    idx.close()
    build_synonym_tables(data_dir)
    with open(os.path.join(data_dir, synonyms.SYNONYMS_FILENAME)) as f:
        assert json.load(f)["year"] == 9999

def test_indexing_does_not_touch_the_synonym_tables(data_dir: str, monkeypatch):
    _make_outdated(data_dir)
    def fail(*args, **kwargs):
        raise AssertionError("indexing rebuilt a synonym table")
    monkeypatch.setattr(synonyms, "build_synonym_table", fail)

    idx = Index(data_dir)
    idx.add_or_update_documents([Document(pmid=1, pub_year=2020, title="a study", abstract="human papillomavirus (HPV)", origin="test.xml.gz")])
    for _progress in idx.index_documents():
        pass
    idx.close()
    assert not os.path.exists(os.path.join(data_dir, synonyms.ABBREVIATIONS_FILENAME))

def test_composite_terms_with_non_ascii_letters(data_dir: str):
    # with expansion a single term becomes a composite one; 'µ' (micro sign) isn't a valid
    # Python name as is, so it must not end up in the evaluated expression
    idx = Index(data_dir)
    idx.add_or_update_documents([Document(pmid=1, pub_year=2020, title="a study", abstract="the µ-opioid receptor", origin="test.xml.gz")])
    for _progress in idx.index_documents():
        pass
    for term in ("µ-opioid receptor", "µ-opioid receptor|kappa receptor"):
        assert idx.search_documents(synonyms.expand_term(term, data_dir, idx.stored_ngram_sizes)) == {1}
    idx.close()

def test_plurals_used_mostly_as_verbs_are_left_out(data_dir: str):
    # 'leads' is nearly always the verb ('which leads to'), 'tumors' the plural noun ('of tumors')
    counts = {"it leads": 50, "which leads": 40, "the leads": 5, "of tumors": 80, "these tumors": 20, "which tumors": 1}
    def ngram_sizes(ngrams):
        return [counts.get(ngram, 0) for ngram in ngrams]

    assert synonyms.expand_term("lead", data_dir, ngram_sizes) == "(lead)"
    assert synonyms.expand_term("tumor", data_dir, ngram_sizes) == "(tumor|tumors)"
    # what the user typed is always searched
    assert synonyms.expand_term("leads", data_dir, ngram_sizes) == "(leads|lead)"

def test_possessive_forms(data_dir: str):
    # 'Alzheimer's disease' is indexed as 'alzheimer s disease'
    counts = {"alzheimer s": 100, "alzheimer disease": 10, "breast s": 1, "breast cancer": 1000}
    def ngram_sizes(ngrams):
        return [counts.get(ngram, 0) for ngram in ngrams]

    assert synonyms.expand_term("Alzheimer disease", data_dir, ngram_sizes) == "(alzheimer disease|alzheimer s disease|alzheimer diseases|alzheimer s diseases)"
    # an 's' typed without an apostrophe is part of a name
    assert "hemoglobin" not in synonyms.get_variants("Hemoglobin S", data_dir)
    assert "protein deficiency" not in synonyms.get_variants("protein S deficiency", data_dir)
    assert "breast s cancer" not in synonyms.expand_term("breast cancer", data_dir, ngram_sizes)
    # typed as a possessive, the plain form is searched too
    assert "alzheimer disease" in synonyms.get_variants("Alzheimer's disease", data_dir)
    assert synonyms.get_variants("Graves' disease", data_dir) == ["graves disease", "graves diseases"]
    # only words of the typed term get a possessive form, not words of its synonyms
    synonyms.save_synonym_table(data_dir, 9999, [["Alzheimer Disease", "Senile Dementia of the Alzheimer Type", "Primary Senile Degenerative Dementia"]])
    synonyms._synonym_cache.clear(); synonyms.get_variants.cache_clear()
    counts["primary s"] = 100
    assert "primary s senile degenerative dementia" not in synonyms.expand_term("Alzheimer disease", data_dir, ngram_sizes)

def test_unused_variant_slots_go_to_other_subterms():
    # an equal share of 100 over 9 subterms would be 11 each
    caps = synonyms._share_variant_budget([3, 2, 2, 4, 25, 3, 2, 30, 40])
    assert caps[:4] == [3, 2, 2, 4] and caps[4] == 25
    assert caps[7] == caps[8] == 29  # (100 - 41) // 2, under the per-subterm maximum of 30
    assert sum(caps) <= synonyms.MAX_SUBTERMS
    # everything fits: each keeps all its variants, up to the per-subterm maximum
    assert synonyms._share_variant_budget([5, 50]) == [5, 30]
    # too many subterms for the budget: equal shares, at least one each
    assert synonyms._share_variant_budget([30] * 5) == [20] * 5

def test_alternatives_do_not_repeat_variants(data_dir: str):
    synonyms.save_synonym_table(data_dir, 9999, [["CTLA4", "CD152", "cytotoxic T-lymphocyte associated protein 4"]])
    synonyms._synonym_cache.clear(); synonyms.get_variants.cache_clear()
    expanded = synonyms.expand_term("CTLA4|CD152", data_dir)
    variants = [v for v in expanded.replace("(", "").replace(")", "").split("|")]
    assert len(variants) == len(set(variants))
    assert set(variants) == {"ctla4", "ctla 4", "cd152", "cd 152", "cytotoxic t lymphocyte associated protein 4"}
    # with '&' the parts are separate conditions, so each keeps its variants
    assert synonyms.expand_term("CTLA4&CD152", data_dir).count("cd152") == 2

def test_synonym_rules_use_stored_sizes_of_ngrams_in_memory(tmp_path):
    idx = Index(str(tmp_path))
    idx._ngram_cache["it leads"] = {1}
    sizes = idx.stored_ngram_sizes(["it leads"])
    idx.close()
    # _get_ngram_sizes reports 1 for ngrams in memory, which would read as rare
    assert sizes == [0]

def test_repeats_are_only_dropped_if_searched_earlier():
    # 'cd326' is past the first alternative's share, so the second alternative still searches it
    first = [f"epcam name {i}" for i in range(40)] + ["cd326"]
    second = ["cd326", "cd 326"]
    kept = synonyms._without_repeats([first, second])
    assert "cd326" not in kept[0] and "cd326" in kept[1]
    assert sum(len(k) for k in kept) <= synonyms.MAX_SUBTERMS
    # each alternative's own name comes first, and nothing is searched twice
    kept = synonyms._without_repeats([["epcam", "cd326", "egp2"], ["cd326", "cd 326"], ["egp2"]])
    assert kept == [["epcam"], ["cd326", "cd 326"], ["egp2"]]
    # a long synonym list doesn't crowd out later alternatives
    kept = synonyms._without_repeats([[f"name {i}" for i in range(60)] + ["trop1"]] + [["trop1", "trop 1"]] * 1)
    assert kept[1] == ["trop1", "trop 1"] and len(kept[0]) == synonyms.MAX_VARIANTS_PER_SUBTERM

def test_subterm_of_only_punctuation_has_no_variants(data_dir: str):
    assert synonyms._add_possessives([], data_dir, lambda ngrams: [0] * len(ngrams)) == []
    assert "cancer" in synonyms.expand_term("-- & cancer", data_dir, lambda ngrams: [0] * len(ngrams))

def test_possessives_are_compared_with_the_same_next_word(data_dir: str):
    # 'brain s' is common ('brain(s)', 'brain's'), so it passes the cheap check against 'brain
    # abscess', but 'brain s abscess' is in 1 paper and 'brain abscess' in 4,958 (full index, Dec 2026)
    sizes = {"brain s": 90_000, "brain abscess": 40_000, "alzheimer s": 100, "alzheimer disease": 10}
    docs = {"brain s abscess": 1, "brain abscess": 4958, "alzheimer s disease": 191_421, "alzheimer disease": 20_966}
    ngram_sizes = lambda ngrams: [sizes.get(n, 0) for n in ngrams]
    phrase_count = lambda phrase: docs.get(phrase, 0)
    assert "brain s abscess" in synonyms.expand_term("brain abscess", data_dir, ngram_sizes)  # cheap check alone
    assert "brain s abscess" not in synonyms.join_expansion(synonyms.expansion("brain abscess", data_dir, ngram_sizes, phrase_count))
    assert "alzheimer s disease" in synonyms.join_expansion(synonyms.expansion("alzheimer disease", data_dir, ngram_sizes, phrase_count))

@pytest.mark.parametrize("possessive, plain, added", [
    (20, 100, True),    # exactly POSSESSIVE_SHARE
    (19, 100, False),   # just under it
    (0, 0, False),      # a possessive that never occurs
])
def test_possessive_share_cutoff(data_dir: str, possessive: int, plain: int, added: bool):
    assert synonyms.POSSESSIVE_SHARE == 0.2
    ngram_sizes = lambda ngrams: [1000 for _ in ngrams]  # passes the cheap check
    phrase_count = lambda phrase: possessive if " s " in phrase else plain
    query = synonyms.join_expansion(synonyms.expansion("down syndrome", data_dir, ngram_sizes, phrase_count))
    assert ("down s syndrome" in query) == added

def test_words_whose_s_form_is_a_name_are_not_made_possessive(data_dir: str):
    # 'Protein S' is a protein, and 'Protein S Deficiency' a disorder of its own
    synonyms.save_synonym_table(data_dir, 9999, MESH_GROUPS + [["Protein S", "Vitamin K-Dependent Protein S"]])
    synonyms._synonym_cache.clear(); synonyms.get_variants.cache_clear()
    every_size_is_common = lambda ngrams: [1000 for _ in ngrams]
    always_possessive = lambda phrase: 1000
    query = synonyms.join_expansion(synonyms.expansion("protein deficiency", data_dir, every_size_is_common, always_possessive))
    assert "protein s deficiency" not in query
    assert "alzheimer s disease" in synonyms.join_expansion(synonyms.expansion("alzheimer disease", data_dir, every_size_is_common, always_possessive))

def test_typed_possessives_with_accents_and_other_apostrophes(data_dir: str):
    assert "behçet disease" in synonyms.get_variants("Behçet's disease", data_dir)
    assert "ménière disease" in synonyms.get_variants("Ménière’s disease", data_dir)
    assert "crohn disease" in synonyms.get_variants("Crohn´s disease", data_dir)
    assert "protein deficiency" not in synonyms.get_variants("protein S deficiency", data_dir)  # no apostrophe: a name

def test_phrases_ending_in_capitals_are_not_acronyms(data_dir: str):
    # only a single word can collide with an ordinary word in the lowercase index ('MS' -> 'ms')
    synonyms.save_synonym_table(data_dir, 9999, [["Factor VIII", "Factor 8", "Antihemophilic Factor"], ["Multiple Sclerosis", "MS"],
                                                 ["Ribozyme", "Catalytic RNA"]])
    synonyms._synonym_cache.clear(); synonyms.get_variants.cache_clear()
    assert "factor viii" in synonyms.get_variants("factor 8", data_dir)
    assert "catalytic rna" in synonyms.get_variants("ribozyme", data_dir)
    assert "ms" not in synonyms.get_variants("multiple sclerosis", data_dir)
    assert "multiple sclerosis" in synonyms.get_variants("MS", data_dir)

def test_inverted_mesh_headings_find_their_group_but_are_not_searched(data_dir: str):
    xml = b"""<Records><DescriptorRecord><ConceptList><Concept><TermList>
      <Term><String>Diabetes Mellitus, Type 2</String></Term>
      <Term><String>Type 2 Diabetes Mellitus</String></Term>
      <Term><String>NIDDM</String></Term>
    </TermList></Concept></ConceptList></DescriptorRecord>
    <DescriptorRecord><ConceptList><Concept><TermList>
      <Term><String>Uveitis, Anterior</String></Term>
      <Term><String>Anterior Uveitis</String></Term>
    </TermList></Concept></ConceptList></DescriptorRecord>
    <DescriptorRecord><ConceptList><Concept><TermList>
      <Term><String>1,2-Dimethylhydrazine</String></Term>
      <Term><String>Dimethylhydrazine</String></Term>
    </TermList></Concept></ConceptList></DescriptorRecord></Records>"""
    groups = synonyms._parse_mesh_xml(io.BytesIO(xml))
    synonyms.save_synonym_table(data_dir, 9999, groups)
    synonyms._synonym_cache.clear(); synonyms.get_variants.cache_clear()
    # typed as MeSH writes it, the heading finds its group (a concept with one other term too)
    assert "type 2 diabetes mellitus" in synonyms.get_variants("Diabetes Mellitus, Type 2", data_dir)
    assert "anterior uveitis" in synonyms.get_variants("Uveitis, Anterior", data_dir)
    # but the inverted form isn't added to anyone else's search
    assert "diabetes mellitus type 2" not in synonyms.get_variants("type 2 diabetes mellitus", data_dir)
    assert "uveitis anterior" not in synonyms.get_variants("anterior uveitis", data_dir)
    # a comma that isn't an inversion isn't kept at all
    assert synonyms._is_inverted("Receptors, Cannabinoid")
    assert not synonyms._is_inverted("1,2-Dimethylhydrazine") and not synonyms._is_inverted("Vitamin K 2,3-Epoxide")
    assert synonyms.get_variants("dimethylhydrazine", data_dir) == ["dimethylhydrazine", "dimethylhydrazines"]

def test_expand_results_name_the_synonym_tables(data_dir: str):
    synonyms.save_synonym_table(data_dir, 2027, MESH_GROUPS, hgnc_date="2026-12-29")
    synonyms._synonym_cache.clear()
    table = synonyms.load_synonyms(data_dir)
    assert (table.mesh_year, table.hgnc_date) == (2027, "2026-12-29")
