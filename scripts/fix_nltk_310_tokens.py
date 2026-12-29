"""One-off fix for documents that were indexed with nltk 3.10.3+'s tokens.

Images built from late August 2026 until this script's PR had nltk 3.10.3 or later, whose
RegexpTokenizer drops characters such as the '²' in 'r²' ('m⁶a' became 'm', 'a'). The documents
those images indexed have n-grams that the tokenizer now in indexing_util (Python's re, as
before 3.10.3) doesn't produce, and positions shifted by the dropped tokens. Step 3 of indexing
can't remove them: it works out a revised document's old n-grams with the current tokenizer.

For every indexed version of a document (in the documents tables, and in document_versions) whose
text has a character the two tokenizers treat differently, this deletes the document's PMID from
the n-grams only nltk 3.10's tokens have, and marks the document to be indexed again, which writes
its n-grams and positions with the current tokens. Run it with indexing stopped, then run an
indexing job. Running it again is harmless: deleting a PMID that isn't there does nothing.

It needs nltk 3.10.3 or later to know what the old tokens were (it's no longer in
requirements.txt):  pip install 'nltk>=3.10.3'
    python scripts/fix_nltk_310_tokens.py <data dir> [--dry-run]
"""
import argparse
import os
import sys
import types
from collections.abc import Callable

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import src.indexing.indexing_util as util  # noqa: E402
from src.documents.document import Document  # noqa: E402
from src.indexing.index import Index, _ngram_to_shard_name, _pmid_to_table_name  # noqa: E402


def differing_characters(old_findall: Callable[[str], list[str]]) -> frozenset[str]:
    """Characters (after lowercasing, as indexing does) that old_findall and the current
    tokenizer don't both treat as part of a word."""
    current = util.word_tokenizer.findall
    differing = set()
    for code_point in range(0x110000):
        if 0xD800 <= code_point <= 0xDFFF:
            continue  # surrogates aren't characters
        text = f"a{chr(code_point)}b".lower()
        if old_findall(text) != current(text):
            differing.add(chr(code_point))
    return frozenset(differing)


def ngrams(doc: Document, findall: Callable[[str], list[str]] | None = None) -> dict:
    """A document's n-grams as indexing writes them, tokenized with findall (default: current)."""
    index = dict()
    if findall is None:
        util.index_document(doc, index)
        return index
    current = util.word_tokenizer
    util.word_tokenizer = types.SimpleNamespace(findall=findall)
    try:
        util.index_document(doc, index)
    finally:
        util.word_tokenizer = current
    return index


def find_documents_to_fix(idx: Index, old_findall: Callable[[str], list[str]], differing: frozenset[str]) -> tuple[set[int], dict[str, set[int]]]:
    """PMIDs to index again, and n-gram -> PMIDs to delete from it."""
    to_reindex = set[int]()
    deletions = dict[str, set[int]]()

    def check(pmid: int, title: str | None, abstract: str | None) -> None:
        text = f"{title or ''} {abstract or ''}".lower()
        # (a set, not a regex character class: there are ~26k such characters, and re
        # checks a class that big slowly)
        if differing.isdisjoint(text):
            return
        doc = Document(pmid=pmid, pub_year=0, title=title or "", abstract=abstract or "", origin="")
        old, current = ngrams(doc, old_findall), ngrams(doc)
        if old == current:
            return
        to_reindex.add(pmid)
        for ngram in old.keys() - current.keys():
            deletions.setdefault(ngram, set()).add(pmid)

    cursor = idx._corpus.cursor()
    for doc_table in idx._get_tables("documents_%"):
        cursor.execute(f'''SELECT pmid, title, abstract FROM {doc_table} WHERE is_indexed = 1''')
        for pmid, title, abstract in cursor:
            check(pmid, title, abstract)
    # earlier versions whose n-grams are in the index too (step 3 deletes them with the current
    # tokens, which would miss the ones only nltk 3.10's tokens have)
    cursor.execute('''SELECT pmid, title, abstract FROM document_versions WHERE is_indexed = 1''')
    for pmid, title, abstract in cursor:
        check(pmid, title, abstract)
    cursor.close()
    return to_reindex, deletions


def fix(idx: Index, old_findall: Callable[[str], list[str]], dry_run: bool = False) -> tuple[int, int]:
    """Delete the old tokens' n-grams and mark the documents to be indexed again. Returns
    (documents, n-grams)."""
    differing = differing_characters(old_findall)
    to_reindex, deletions = find_documents_to_fix(idx, old_findall, differing)
    if dry_run:
        return len(to_reindex), len(deletions)

    # deletions first: if this stops before the documents are marked, running it again finds
    # the same documents (and deleting again does nothing)
    for ngram in sorted(deletions, key=_ngram_to_shard_name):
        idx._delete_pmids_from_ngram(ngram, deletions[ngram])
    idx._index.commit()

    cursor = idx._corpus.cursor()
    for pmid in sorted(to_reindex):
        cursor.execute(f'''UPDATE {_pmid_to_table_name(pmid)} SET is_indexed = 0 WHERE pmid = ?''', (pmid,))
    idx._corpus.commit()
    cursor.close()
    return len(to_reindex), len(deletions)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("data_dir", help="the index's data directory (with _index.db and _corpus.db)")
    parser.add_argument("--dry-run", action="store_true", help="count what would be fixed; change nothing")
    args = parser.parse_args()

    import nltk
    old_findall = nltk.RegexpTokenizer(r"\w+").tokenize
    if old_findall("r²") != ["r"]:
        sys.exit(f"nltk {nltk.__version__} tokenizes like the current tokenizer, so it can't say what "
                 "nltk 3.10.3+ indexed. Install nltk>=3.10.3 to run this.")

    idx = Index(args.data_dir)
    if idx.is_indexing_in_progress():
        sys.exit("An indexing run is unfinished. Let it finish, then run this.")
    n_documents, n_ngrams = fix(idx, old_findall, dry_run=args.dry_run)
    idx.close()
    if args.dry_run:
        print(f"Would index {n_documents} documents again and delete them from {n_ngrams} n-grams.")
    else:
        print(f"Deleted {n_documents} documents from {n_ngrams} n-grams and marked them to be indexed again. "
              "Run an indexing job to finish.")


if __name__ == "__main__":
    main()
