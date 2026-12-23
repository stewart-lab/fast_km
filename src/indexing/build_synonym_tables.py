"""
Build the tables synonym expansion (/api/expand) uses, by hand. Once a year is plenty:
  - the MeSH/HGNC synonym table, downloaded if it is missing or from an older MeSH year
  - abbreviations mined from every document in the corpus (see abbreviations.py)

    python -m src.indexing.build_synonym_tables [data_dir]

Indexing doesn't touch these tables. A running server picks up new tables without a restart.
"""

import sqlite3
import sys
import src.global_vars as gvars
import src.indexing.abbreviations as abbreviations
import src.indexing.synonyms as synonyms

def build_synonym_tables(data_dir: str) -> None:
    table = synonyms.refresh_synonym_table(data_dir)
    print(f"Synonym table is from MeSH {table.get('year')}")

    # every document table is mined again: over a year, most will have changed
    corpus = sqlite3.connect(f"file:{data_dir}/_corpus.db?mode=ro", uri=True)
    doc_tables = [row[0] for row in corpus.execute("SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'documents_%'")]
    corpus.close()
    abbreviations.update_abbreviation_table(data_dir, changed_tables=doc_tables)

if __name__ == "__main__":
    build_synonym_tables(sys.argv[1] if len(sys.argv) > 1 else gvars.data_dir)
