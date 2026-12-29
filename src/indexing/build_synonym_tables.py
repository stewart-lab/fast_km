"""
Build the tables synonym expansion (/api/expand) uses:
  - the MeSH/HGNC synonym table: downloaded if it is missing, or if NLM has released the MeSH
    year after the table's (late each year)
  - abbreviations mined from the corpus (see abbreviations.py)

populate_db runs this after each scheduled update, mining only the document tables it added
to. Run it by hand to build the tables the first time, which mines every document table:

    python -m src.indexing.build_synonym_tables [data_dir]

Expansion never downloads or builds anything itself: until the synonym table is built, /api/expand
jobs fail with a message saying to run this. A running server picks up new tables without a restart.
"""

import sqlite3
import sys
import src.global_vars as gvars
import src.indexing.abbreviations as abbreviations
import src.indexing.synonyms as synonyms

def build_synonym_tables(data_dir: str, changed_tables: list[str] | None = None) -> str:
    """Refresh the synonym table and mine abbreviations from the changed document tables (every
    table if None). Returns a one-line summary of the tables' versions."""
    table = synonyms.refresh_synonym_table(data_dir)
    summary = f"Synonym table is from MeSH {table.get('year')}, HGNC {table.get('hgnc_date')}"
    print(summary)

    if changed_tables is None:
        corpus = sqlite3.connect(f"file:{data_dir}/_corpus.db?mode=ro", uri=True)
        changed_tables = [row[0] for row in corpus.execute("SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'documents_%'")]
        corpus.close()
    abbreviations.update_abbreviation_table(data_dir, changed_tables=changed_tables)
    return summary

if __name__ == "__main__":
    build_synonym_tables(sys.argv[1] if len(sys.argv) > 1 else gvars.data_dir)
