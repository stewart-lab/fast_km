import os
import gc
import functools
import time
import collections
import multiprocessing
from concurrent.futures import ProcessPoolExecutor
from itertools import groupby
import datetime
from typing import Generator
import uuid
import zlib
import sqlite3
import msgpack
import numpy as np
from src.fast_km_exception import FastKmException
from src.documents.document import Document
import src.indexing.indexing_util as util
import src.global_vars as gvars

# revised documents whose old n-grams are deleted together (see index_documents, step 3).
# a weekly update has ~20k; the cap only bounds memory for a much larger re-ingest.
VERSION_CONFLICT_BATCH_SIZE = 50_000

# documents indexed (step 1) and committed at a time; each batch writes one fragment per n-gram
DOCUMENT_BATCH_SIZE = 30_000

# a shard row that is full; new data for its n-gram goes into another row
MAX_ROW_BYTES = 1_000_000

# processes that work out shards' new rows at the same time while indexing (see index_documents).
# one process writes them all, since SQLite has one writer; the reading, decoding and merging that
# take most of the time are spread out. 1 does everything in this process.
INDEXING_WORKERS = min(8, os.cpu_count() or 1)

MIN_CENSOR_YEAR = gvars.MIN_CENSOR_YEAR
MAX_CENSOR_YEAR = gvars.MAX_CENSOR_YEAR

"""
PubMed Abstract Indexing System
================================================
This overview was written by Claude Opus 4.1 and revised by a human for accuracy.

This class implements an inverted index for searching ~40 million PubMed abstracts 
with the goal of achieving:
  - Query latency: <10ms per search (typically 1ms or less)
  - Memory usage: <8GB peak
  - Initial index build: ~24 hours
  - Daily updates: ~1 hour
  - Readable by people with relatively basic Python and SQL knowledge
  - Minimal dependencies (SQLite and msgpack; the latter is a safe/fast alternative to 'pickle')

OVERVIEW
================================================
Initial Build:
  - Download PubMed .xml files (~1600 files) one at a time.
  - A typical .xml file contains 30000 abstracts.
  - Read the abstracts and 'index' their n-grams (uni-grams and bi-grams).
    'Indexing' refers to saving which documents (PMIDs) contain each n-gram.
    This makes it easy to later look up which PMIDs an n-gram occurs in.
    An n-gram is effectively n words in a row. e.g., "pancreatic ductal carcinoma" 
    is a tri-gram (three words).
  - Each n-gram is mapped to a SQL table ('fragmented shard') using a hash function.
  - The PMID/position data is compressed into a binary format with msgpack.
  - This n-gram : PMID/position data is inserted into the fragmented shard table.
    The fragmented shard tables are optimized for fast inserts because there will
    be many millions of inserts total to index the entire PubMed corpus
    (roughly 220 million row inserts, since each abstract generates multiple n-grams).
  - This process is repeated for each .xml file.
  - After all .xml files are processed, there will be many duplicate n-grams in
    each table, and searches would be very slow because the fragmented shard tables
    do not have a SQL index. To enable fast searches, we 'defragment' these tables.
  - 'Defragmentation' is essentially when the multiple rows of n-gram : PMID/position 
    mappings are condensed into (usually) one row. For very common terms like 'the',
    the PMID/position data is broken up into multiple rows because their binary
    data is very large and is costly to load into memory.
  - The defragmented shards (or simply, 'shards') are separate tables that have
    a SQL index on the n-gram for fast lookups.
  - Defragmentation of all fragmented shards is performed after all .xmls are
    processed.

Updates:
  - Updating the index looks very similar to the original building of it.
  - New PubMed update files are downloaded (usually one .xml per day since last update).
  - The abstracts are read and indexed in the same way as the initial build.
    The data is inserted into the fragmented shards.
  - Defragmentation merges the new data with existing shard data.
  - Then the n-grams that revised documents no longer have are deleted from the shards.

Query Process:
  - Hash search term to determine its shard (1-950)
  - Query that shard table
  - Decompress the retrieved binary PMID/position data
  - Return the set of PMIDs
  - It's more complex for trigrams and up, see "search_documents" function below

OPTIMIZATION
================================================
  - PubMed .xml files are downloaded and indexed one at a time (RAM optimization).
  - Fragmented shards do not have SQL indexes on them for fast inserts (CPU/time optimization).
  - Very common n-grams like 'the' are stored in multiple rows in the defragmented
    shard (RAM optimization).
  - msgpack instead of pickle (mostly safety, but also RAM/time optimization).
  - When defragmenting, max 100k rows are retrieved from the fragmented shard
    at one time (RAM optimization).
  - Unigrams do not have position information stored with them (RAM/time optimization).
  - Probably goes without saying, but the defragmented shard tables
    have SQL indexes on the n-gram for fast lookups (time optimization).

IMPLEMENTATION NOTES
================================================
- The hash function for shard assignment is deterministic across different 
  machines and operating systems. This allows portability of a .db file.
- The shard count (950) was chosen because SQLite has a max of 2000 tables.
  950 tables are used for the fragmented shards, 950 for defragmented shards,
  and 100 left in case we want to add more tables for other things.
- The defragmentation process is probably not parallelizable because
  it's ~limited by disk I/O.
- There is a metadata table that tracks which .xml file have been indexed to 
  avoid reprocessing.
"""


class Index():
    def __init__(self, data_dir: str):
        self.data_dir = data_dir
        self.n_documents = 0
        self.doc_origins = set[str]()
        self.pmid_to_pub_year = np.zeros(0, dtype=np.uint16) # saves memory vs python dict
        self.pmid_to_citation_count = np.zeros(0, dtype=np.uint32) # saves memory vs python dict

        self._initialize()
        self._corpus = self._get_db_connection("_corpus")
        self._index = self._get_db_connection("_index")

        self._term_cache = dict[str, set[int]]()
        self._ngram_cache = dict[str, dict[int, list[int]]]()
        self._bi_grams_maybe_should_cache = dict[str, int]()
        self._idx_cursor = self._index.cursor()
        self._corpus_cursor = self._corpus.cursor()
        self._load_metadata()

    def add_or_update_documents(self, documents: list[Document]) -> None:
        """Add documents to the corpus"""
        cursor = self._corpus.cursor()

        # create document tables if they don't exist
        doc_tables = set(_pmid_to_table_name(doc.pmid) for doc in documents)
        for doc_table in doc_tables:
            cursor.execute(f'''
                            CREATE TABLE IF NOT EXISTS {doc_table} (
                                uuid TEXT NOT NULL, 
                                is_indexed INTEGER NOT NULL,
                                pmid INTEGER PRIMARY KEY, 
                                pub_year INTEGER NOT NULL, 
                                title TEXT NOT NULL,
                                abstract TEXT NOT NULL,
                                body TEXT NOT NULL,
                                origin TEXT NOT NULL, 
                                citation_count INTEGER NOT NULL 
                            )''')

        # add or update documents
        for new_doc in documents:
            version_uuid = str(uuid.uuid4())
            is_indexed = 0
            doc_table = _pmid_to_table_name(new_doc.pmid)

            # special case. if we're just updating a non-indexed field, just update that field. no need to create a new doc.
            if new_doc.title is None and new_doc.abstract is None and new_doc.body is None:
                if new_doc.citation_count is not None:
                    cursor.execute(f'''UPDATE {doc_table} SET citation_count = ? WHERE pmid = ?''', (new_doc.citation_count, new_doc.pmid))
                if new_doc.pub_year is not None:
                    cursor.execute(f'''UPDATE {doc_table} SET pub_year = ? WHERE pmid = ?''', (new_doc.pub_year, new_doc.pmid))
                if new_doc.origin is not None:
                    cursor.execute(f'''UPDATE {doc_table} SET origin = ? WHERE pmid = ?''', (new_doc.origin, new_doc.pmid))
                continue

            new_doc_row = (
                version_uuid, 
                is_indexed, 
                new_doc.pmid, 
                new_doc.pub_year, 
                new_doc.title if new_doc.title is not None else "", 
                new_doc.abstract if new_doc.abstract is not None else "", 
                new_doc.body if new_doc.body is not None else "", 
                new_doc.origin if new_doc.origin is not None else "", 
                new_doc.citation_count if new_doc.citation_count is not None else 0
            )
            try:
                # add doc to the corpus
                cursor.execute(f'''
                                INSERT INTO {doc_table} (
                                    uuid, 
                                    is_indexed, 
                                    pmid, 
                                    pub_year, 
                                    title, 
                                    abstract,
                                    body,
                                    origin,
                                    citation_count
                                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)''', new_doc_row)
                
            except sqlite3.IntegrityError as e:
                if 'PRIMARY KEY constraint failed' not in str(e) and 'UNIQUE constraint failed' not in str(e):
                    raise e
                
                # get current canonical version
                cursor.execute(f'''SELECT * FROM {doc_table} WHERE pmid = ?''', (new_doc.pmid,))
                current_doc_row = cursor.fetchone()
                
                updated_doc_row = (
                    version_uuid, 
                    is_indexed, 
                    new_doc.pmid, 
                    new_doc.pub_year, 
                    new_doc.title if new_doc.title is not None else current_doc_row[4], 
                    new_doc.abstract if new_doc.abstract is not None else current_doc_row[5], 
                    new_doc.body if new_doc.body is not None else current_doc_row[6], 
                    new_doc.origin if new_doc.origin is not None else current_doc_row[7], 
                    new_doc.citation_count if new_doc.citation_count is not None else current_doc_row[8]
                )

                # if the updated text/year/citations are identical to the current doc, skip.
                # this helps when the baseline year changes. no need to re-index a doc if nothing changed.
                if (updated_doc_row[3] == current_doc_row[3] and # same pub_year
                    updated_doc_row[4] == current_doc_row[4] and # same title
                    updated_doc_row[5] == current_doc_row[5] and # same abstract
                    updated_doc_row[6] == current_doc_row[6] and # same body
                    updated_doc_row[8] == current_doc_row[8]     # same citation_count
                ):
                    continue
                
                # replace the current version but save both current+new versions to the document_versions table.
                doc_versions = [updated_doc_row, current_doc_row]
                cursor.executemany('''
                                    INSERT OR REPLACE INTO document_versions (
                                        uuid, 
                                        is_indexed, 
                                        pmid, 
                                        pub_year, 
                                        title, 
                                        abstract,
                                        body,
                                        origin,
                                        citation_count
                                   ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)''', doc_versions)
                
                # put the new version in the document table
                cursor.execute(f'''
                                INSERT OR REPLACE INTO {doc_table} (
                                    uuid, 
                                    is_indexed, 
                                    pmid, 
                                    pub_year, 
                                    title, 
                                    abstract,
                                    body,
                                    origin,
                                    citation_count
                                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)''', updated_doc_row)

        # update the doc_origins table with new origin name(s) - likely just one .xml file
        origins = {abstract.origin for abstract in documents if abstract.origin}
        if origins:
            cursor.executemany(f'''INSERT INTO doc_origins (origin) VALUES (?)''', [(origin,) for origin in origins])

        # commit changes
        self._corpus.commit()

        # update metadata (commits)
        self._refresh_metadata(documents)
        cursor.close()

    def index_documents(self) -> Generator[float, None, None]:
        print("Starting indexing...")
        yield 0.0

        # cached phrases to look for in the documents indexed below, so the query cache
        # can be updated from just those documents in step 4
        cached_phrase_matcher = self._start_query_cache_tracking()

        ## --- index the documents (builds the fragmented shards) ---

        # count number of documents to be indexed so we can calculate progress
        doc_tables = self._get_tables("documents_%")
        doc_tables.sort()

        n_docs_need_indexing = 0
        doc_tables_need_indexing = []
        for doc_table in doc_tables:
            self._corpus_cursor.execute(f'''SELECT COUNT(pmid) FROM {doc_table} WHERE is_indexed = 0''')
            n_docs_need_indexing_table = self._corpus_cursor.fetchone()[0]
            n_docs_need_indexing += n_docs_need_indexing_table

            if n_docs_need_indexing_table > 0:
                doc_tables_need_indexing.append(doc_table)

        if n_docs_need_indexing > 0:
            print("Building fragmented shards...")
        else:
            print("No documents to index, skipping building fragmented shards.")

        docs_indexed = 0
        doc_batch_size = DOCUMENT_BATCH_SIZE

        def batches_to_index():
            # each table's documents to index, a batch at a time (a batch doesn't span tables)
            for doc_table in doc_tables_need_indexing:
                select_cursor = self._corpus.cursor()
                select_cursor.execute(f'''SELECT pmid, pub_year, title, abstract, origin FROM {doc_table} WHERE is_indexed = 0''')
                while batch := select_cursor.fetchmany(doc_batch_size):
                    yield batch, doc_table, cached_phrase_matcher
                select_cursor.close()

        # batches are tokenized in worker processes (see INDEXING_WORKERS), a few ahead of the one
        # being written, with one pool for all the tables (a weekly update's documents are spread
        # over many tables, most with only a few). they're written in order, so the fragments are
        # the same as tokenizing them here
        for (batch, doc_table, _), (fragments, phrase_matches) in _map_in_order(_encoded_fragments, batches_to_index(), max_in_flight=INDEXING_WORKERS + 1, yield_args=True):
            # record these documents and the cached phrases they contain (found by the worker,
            # which has the text). committed with the batch below, so a crashed run can be resumed
            # without losing them. a document revised again before a resumed run is indexed twice
            # in the same tracking window, so its earlier version's matches are cleared first
            for pmid, phrases in phrase_matches:
                self._idx_cursor.execute('''INSERT OR IGNORE INTO query_cache_delta_docs (pmid) VALUES (?)''', (pmid,))
                if self._idx_cursor.rowcount == 0: # already recorded in this window
                    self._idx_cursor.execute('''DELETE FROM query_cache_delta_matches WHERE pmid = ?''', (pmid,))
                for phrase in phrases:
                    self._idx_cursor.execute('''INSERT OR IGNORE INTO query_cache_delta_matches (term, pmid) VALUES (?, ?)''', (phrase, pmid))

            for fragmented_shard, shard_fragments in fragments:
                self._idx_cursor.execute(f'''CREATE TABLE IF NOT EXISTS {fragmented_shard} (ngram TEXT, data BLOB)''')
                self._idx_cursor.executemany(f'''INSERT INTO {fragmented_shard} (ngram, data) VALUES (?, ?)''', shard_fragments)

            # mark the documents as indexed
            update_cursor = self._corpus.cursor()
            for doc_row in batch:
                pmid = doc_row[0]
                update_cursor.execute(f'''UPDATE {doc_table} SET is_indexed = 1 WHERE pmid = ?''', (pmid,))

            # commit the batch
            self._index.commit()
            self._corpus.commit()
            update_cursor.close()

            # calculate/report progress.
            # this is step 1 of 4, so max progress is 25% for this step.
            docs_indexed += len(batch)
            progress = (docs_indexed / n_docs_need_indexing) * 0.25
            yield progress

        # step 1 of 4 complete
        progress = 0.25
        yield progress

        ## --- defragment the shards ---
        # this runs before version conflicts are resolved, so that every version of a document
        # that was ever indexed, including one a crashed run left in the fragmented shards, is
        # in the defragmented shards when its old n-grams are deleted (#113)
        fragmented_shards = self._get_tables("fragmented_%")
        fragmented_shards.sort()

        if fragmented_shards:
            print("Defragmenting shards...")
        else:
            print("No shards to defragment.")

        n_defragmented = 0
        for fragmented_shard, rows in self._defragmented_shards(fragmented_shards):
            self._write_defragmented_shard(fragmented_shard, rows)

            # calculate progress for step 2
            n_defragmented += 1
            progress = (n_defragmented / len(fragmented_shards)) * 0.25 + 0.25
            yield progress


        # step 2 of 4 complete
        progress = 0.5
        yield progress
        ## --- manage document version conflicts ---
        print("Checking for version conflicts...")
        # get the indexed version UUIDs of all docs that have >1 version
        version_cursor = self._corpus.cursor()
        version_cursor.execute('''SELECT pmid, uuid FROM document_versions WHERE is_indexed = 1''')
        
        # a document can have more than one version marked indexed: a run that stops after step 1
        # marks the new version indexed in the documents table, and if the document is revised
        # again before the rerun, that version is copied into document_versions as indexed while
        # the version before it is still marked indexed too (#113). all of them are resolved.
        pmids_to_reindex = dict[int, list[str]]() # pmid -> list of n-grams that need to be re-indexed for this doc
        indexed_versions = dict[int, list[str]]() # pmid -> uuids of the versions whose n-grams are in the index
        canonical_versions = dict[int, str]() # pmid -> uuid, for the version that is in the document corpus (the 'canonical' version)

        while True:
            # get the indexed version UUID
            indexed_version_row = version_cursor.fetchone()
            if not indexed_version_row:
                break
            pmid = indexed_version_row[0]
            indexed_version_uuid = indexed_version_row[1]

            # get the canonical version UUID
            doc_table = _pmid_to_table_name(pmid)
            self._corpus_cursor.execute(f'''SELECT pmid, uuid FROM {doc_table} WHERE pmid = ?''', (pmid,))
            canonical_version_row = self._corpus_cursor.fetchone()
            canonical_version_uuid = canonical_version_row[1]

            # determine if there's a version conflict
            if indexed_version_uuid != canonical_version_uuid:
                pmids_to_reindex[pmid] = []
                indexed_versions.setdefault(pmid, []).append(indexed_version_uuid)
                canonical_versions[pmid] = canonical_version_uuid
        
        version_cursor.close()
                
        if pmids_to_reindex:
            print(f"Found {len(pmids_to_reindex)} documents with version conflicts to resolve.")
        else:
            print("No version conflicts found.")

        # if an abstract has been updated, we need to delete the old version's data from the index.
        # in these cases, there will be a mismatch between the 'is_indexed' columns in the 'documents' and 'document_versions' tables.
        # the 'is_indexed' column in document_versions will be 1 for the old version but the UUID will not match the document in the 'documents' table.
        # this is not the clearest situation, I'd like to make it more explicit at some point.


        # the old versions' n-grams are deleted in batches of documents. within a batch, each
        # n-gram is loaded once, however many documents dropped it, and only rows that hold one
        # of its PMIDs are decoded and rewritten: a common n-gram ('of the') is hundreds of MB,
        # and decoding it once per document was most of the time indexing took.
        conflict_pmids = list(pmids_to_reindex.keys())
        batch_size = VERSION_CONFLICT_BATCH_SIZE
        cursor = self._corpus.cursor()
        for batch_start in range(0, len(conflict_pmids), batch_size):
            batch = conflict_pmids[batch_start:batch_start + batch_size]

            # n-gram -> PMIDs whose old version has it and whose new version doesn't
            deleted_ngram_pmids = dict[str, set[int]]()
            for pmid in batch:
                for ngram in self._ngrams_deleted_in_new_version(pmid, indexed_versions[pmid]):
                    deleted_ngram_pmids.setdefault(ngram, set()).add(pmid)

            # delete the PMIDs from each n-gram's data, a shard at a time (each shard's new rows
            # are worked out in worker processes; see INDEXING_WORKERS). a weekly update is one
            # batch that takes a while, so report progress within it too
            by_shard = dict[str, dict[str, set[int]]]()
            for ngram, pmids in deleted_ngram_pmids.items():
                by_shard.setdefault(_ngram_to_shard_name(ngram), {})[ngram] = pmids
            n_done = 0
            for shard, rows in self._rows_without_pmids(by_shard):
                self._idx_cursor.executemany(f'''UPDATE {shard} SET data = ? WHERE uuid = ?''', rows)
                n_done += len(by_shard[shard])
                if n_done < len(deleted_ngram_pmids):
                    # the batch is done when it's committed, below
                    done = batch_start + len(batch) * n_done / len(deleted_ngram_pmids)
                    yield done / len(conflict_pmids) * 0.25 + 0.5

            # update document_versions table so there's no 'is_indexed' mismatch anymore
            for pmid in batch:
                for indexed_uuid in indexed_versions[pmid]:
                    cursor.execute(f'''UPDATE document_versions SET is_indexed = 0 WHERE uuid = ?''', (indexed_uuid,))
                cursor.execute(f'''UPDATE document_versions SET is_indexed = 1 WHERE uuid = ?''', (canonical_versions[pmid],))

            # deleting a PMID that's already gone does nothing, so if indexing stops before this
            # commit, the next run redoes the batch and gets the same result
            self._index.commit()
            self._corpus.commit()

            # calculate progress for step 3
            progress = (batch_start + len(batch)) / len(conflict_pmids) * 0.25 + 0.5
            yield progress

        cursor.close()

        # step 3 of 4 complete
        progress = 0.75
        yield progress



        ## --- update disk cache ---

        # search only reads cached terms of 3+ words (search_documents). older versions also
        # cached shorter ones; refreshing the whole cache dropped them, so drop them here too
        self._idx_cursor.execute("SELECT term FROM query_cache")
        unread_terms = [(term,) for (term,) in self._idx_cursor.fetchall() if util.get_ngram_n(term) < 3]
        self._idx_cursor.executemany("DELETE FROM query_cache WHERE term = ?", unread_terms)
        self._index.commit()

        # count terms in the disk cache, this is used to estimate how long the cache refresh will take
        self._idx_cursor.execute('''SELECT COUNT(term) FROM query_cache''')
        rows = self._idx_cursor.fetchone()
        cached_term_count = rows[0] if rows else 0

        if cached_term_count > 0:
            print("Refreshing query cache...")
        else:
            print("No terms in query cache, skipping cache refresh.")

        self._idx_cursor.execute("SELECT term FROM query_cache")
        rows = self._idx_cursor.fetchall()
        cached_terms = [row[0] for row in rows]

        # a phrase that was looked for in every document indexed since its result was cached
        # only needs updating for those documents: (old result - changed docs) | matches.
        # this costs about the same however big the index is. any other cached phrase
        # (cached while a crashed run was unfinished) is searched again in the whole index.
        self._idx_cursor.execute('''SELECT term FROM query_cache_delta_terms''')
        tracked_terms = {row[0] for row in self._idx_cursor.fetchall()}
        updatable_terms = [term for term in cached_terms if term in tracked_terms]
        terms_to_research = [term for term in cached_terms if term not in tracked_terms]

        terms_refreshed = 0
        if updatable_terms:
            self._idx_cursor.execute('''SELECT pmid FROM query_cache_delta_docs ORDER BY pmid''')
            changed_pmids = np.fromiter((row[0] for row in self._idx_cursor), dtype=np.int64)

            for term in updatable_terms:
                if not self._update_cached_phrase(term, changed_pmids):
                    terms_to_research.append(term) # unreadable entry; search it again instead
                    continue

                terms_refreshed += 1
                if terms_refreshed % 1000 == 0:
                    self._index.commit()
                progress = (terms_refreshed / cached_term_count) * 0.25 + 0.75
                yield progress
            self._index.commit()

        if terms_to_research:
            self._idx_cursor.executemany('''DELETE FROM query_cache WHERE term = ?''', [(term,) for term in terms_to_research])
            self._index.commit()

        self.prep_for_search(terms_to_research)
        for cached_term in terms_to_research:
            self.search_documents(cached_term)

            # we don't need to cache the term in memory, just on disk
            self.delete_term_from_memory(cached_term)

            terms_refreshed += 1
            progress = (terms_refreshed / cached_term_count) * 0.25 + 0.75
            yield progress

        # every cached phrase is now up to date
        self._clear_query_cache_tracking()

        # step 4 of 4 complete
        print("Indexing complete.")
        progress = 1.0
        yield progress

    def clear_disk_cache(self) -> int:
        """Delete all terms from the disk cache (the 'query_cache' table), 
        100 terms at a time, committing after each batch. Returns the number of 
        terms deleted."""
        batch_size = 100
        n_deleted = 0

        while True:
            self._idx_cursor.execute(
                "DELETE FROM query_cache WHERE term IN (SELECT term FROM query_cache LIMIT ?)",
                (batch_size,)
            )
            n_deleted_this_batch = self._idx_cursor.rowcount
            self._index.commit()

            if n_deleted_this_batch <= 0:
                break
            n_deleted += n_deleted_this_batch

        print(f"Cleared {n_deleted} terms from the disk cache.")
        return n_deleted

    def get_document(self, pmid: int) -> Document | None:
        """Get a document from the corpus by PMID"""
        table_name = _pmid_to_table_name(pmid)
        self._corpus_cursor.execute(f'''SELECT pmid, pub_year, title, abstract, body, origin, citation_count FROM {table_name} WHERE pmid = ?''', (pmid,))
        row = self._corpus_cursor.fetchone()
        if row:
            return Document(
                pmid=row[0],
                pub_year=row[1],
                title=row[2],
                abstract=row[3],
                body=row[4],
                origin=row[5],
                citation_count=row[6]
            )
        return None

    def search_documents(self, term: str, start_year: int = MIN_CENSOR_YEAR, end_year: int = MAX_CENSOR_YEAR) -> set[int]:
        """Search the documents for a term, return all matching PMIDs"""
        # lowercase and remove punctuation but keep these chars: & | ( )
        term = util.sanitize_term_for_search(term)
        if not term:
            return set()

        # check term cache first
        if term in self._term_cache:
            return self._term_cache[term]
        
        # get subterms
        subterms = util.get_subterms(term)

        # handle errors
        if len(set(subterms)) > 100:
            print(f"Too many subterms in composite term, maximum of 100 allowed: {term}")
            return set()
        if not subterms:
            print(f"No valid subterms found for: {term}")
            return set()

        # construct PMID sets for each subterm
        subterm_pmids = dict[str, set[int]]()
        for subterm in dict.fromkeys(subterms):  # each distinct subterm is searched once
            gram_n = util.get_ngram_n(subterm)

            # handle errors
            if gram_n > 20:
                print(f"Term is too long, maximum of 20-gram allowed: {subterm}")
                subterm_pmids[subterm] = set()
                continue

            # check disk cache for trigrams+
            if gram_n > 2:
                self._idx_cursor.execute(f'''SELECT data FROM query_cache WHERE term = ?''', (subterm,))
                row = self._idx_cursor.fetchone()
                if row:
                    data = row[0]
                    this_subterm_pmids = _msgpack_load(data)
                    subterm_pmids[subterm] = this_subterm_pmids
                    continue

            # query the index to construct PMID set for the subterm
            this_subterm_pmids = self._search_index(subterm)
            subterm_pmids[subterm] = this_subterm_pmids

            # cache trigrams+ on disk
            if gram_n > 2:
                data = _msgpack_dump(this_subterm_pmids)
                cache_retries = 10
                for _ in range(cache_retries):
                    try:
                        self._idx_cursor.execute(f'''INSERT OR REPLACE INTO query_cache (term, data) VALUES (?, ?)''', (subterm, data))
                        self._index.commit()
                        break
                    except Exception as e:
                        print(f"Error caching query '{subterm}' to disk, retrying. Error message: {e}")
                        time.sleep(0.1)

        # construct PMID set for the term
        if len(subterms) == 1:
            term_pmids = subterm_pmids[subterms[0]]
        elif len(subterms) > 1:
            term_pmids = _evaluate_composite_term(term, subterm_pmids)

        # date-censor the PMID set
        term_pmids = self.date_censor_pmids(term_pmids, start_year, end_year)

        # save in memcache
        self._term_cache[term] = term_pmids
        return term_pmids
    
    def date_censor_pmids(self, pmids: set[int], start_year: int = MIN_CENSOR_YEAR, end_year: int = MAX_CENSOR_YEAR) -> set[int]:
        """Given a set of PMIDs, return the subset that fall within the specified year range"""
        if start_year <= MIN_CENSOR_YEAR and end_year >= MAX_CENSOR_YEAR:
            return pmids
        if not pmids:
            return set()

        # look up the years of just these PMIDs, rather than building the set of every PMID in
        # the range (tens of millions) to intersect with
        candidates = np.fromiter(pmids, dtype=np.int64, count=len(pmids))
        candidates = candidates[candidates < self.pmid_to_pub_year.size]  # PMIDs past the array have no year
        years = self.pmid_to_pub_year[candidates]
        return set(candidates[(years >= start_year) & (years <= end_year)].tolist())

    def count_documents(self, start_year: int = MIN_CENSOR_YEAR, end_year: int = MAX_CENSOR_YEAR) -> int:
        """Count total documents in the index with optional year filtering"""
        if start_year <= MIN_CENSOR_YEAR and end_year >= MAX_CENSOR_YEAR:
            return self.n_documents

        # check cache first if the year range data is already computed (the count is cached, under
        # the year range, rather than the set of PMIDs: only the count is needed)
        year_tuple = (start_year, end_year)
        if year_tuple in self._term_cache:
            return self._term_cache[year_tuple]

        year_mask = (self.pmid_to_pub_year >= start_year) & (self.pmid_to_pub_year <= end_year)
        n_documents = int(np.count_nonzero(year_mask))
        self._term_cache[year_tuple] = n_documents
        return n_documents

    def delete_all_documents(self) -> None:
        """Delete all documents in the index"""
        raise NotImplementedError("Delete not yet implemented.")
        # self._refresh_metadata()

    def is_indexing_in_progress(self) -> bool:
        fragmented_shards = self._get_tables("fragmented_%")
        if fragmented_shards:
            return True
        return False

    def prep_for_search(self, terms: list[str]) -> None:
        """Figure out which bi-grams are heavily used across unique subterms 
        and so might be worth caching in memory to avoid slow disk I/O"""
        self._bi_grams_maybe_should_cache.clear()
        self._ngram_cache.clear()
        self._term_cache.clear()

        unique_subterms = set[str]()
        for term in terms:
            sanitized = util.sanitize_term_for_search(term)
            subterms = util.get_subterms(sanitized)
            for subterm in subterms:
                gram_n = util.get_ngram_n(subterm)
                if gram_n < 2:
                    continue
                unique_subterms.add(subterm)
        
        for subterm in unique_subterms:
            bi_grams = util.get_ngrams(subterm, n=[2])
            for bi_gram in bi_grams:
                current_count = self._bi_grams_maybe_should_cache.get(bi_gram, 0)
                self._bi_grams_maybe_should_cache[bi_gram] = current_count + 1
        
        bi_grams = list(self._bi_grams_maybe_should_cache.keys())
        for bi_gram in bi_grams:
            if self._bi_grams_maybe_should_cache[bi_gram] < 20:
                del self._bi_grams_maybe_should_cache[bi_gram]

    def delete_term_from_memory(self, term: str) -> None:
        sanitized = util.sanitize_term_for_search(term)
        if sanitized in self._term_cache:
            del self._term_cache[sanitized]

    def top_n_pmids_by_year(self, pmids: set[int], top_n: int = 10) -> list[int]:
        """Given a set of PMIDs, return the top N PMIDs by publication year (most recent first). PMID is used as a tiebreaker."""
        if top_n < 1:
            return list()

        _sorted = sorted(pmids, key=lambda pmid: (self.pmid_to_pub_year[pmid], pmid), reverse=True)
        return _sorted[:top_n]
    
    def top_n_pmids_by_citation_count(self, pmids: set[int], top_n: int = 10) -> list[int]:
        """Given a set of PMIDs, return the top N PMIDs by citation count (highest first). PMID is used as a tiebreaker."""
        if top_n < 1:
            return list()

        if not self.pmid_to_citation_count.size:
            raise FastKmException("Citation counts not loaded, cannot sort by citation count")

        _sorted = sorted(pmids, key=lambda pmid: (self.pmid_to_citation_count[pmid], pmid), reverse=True)
        return _sorted[:top_n]

    def top_n_pmids_by_impact_factor(self, pmids: set[int], top_n: int = 10) -> list[int]:
        """Given a set of PMIDs, return the top N PMIDs by impact factor (highest first). 
        Impact factor is defined as citation count / (current year - publication year + 0.5). 
        The 0.5 is added to avoid division by zero in all cases.
        PMID is used as a tiebreaker."""
        if top_n < 1:
            return list()

        if not self.pmid_to_citation_count.size:
            raise FastKmException("Citation counts not loaded, cannot sort by impact factor")

        current_year = datetime.datetime.now().year
        _sorted = sorted(pmids, key=lambda pmid: (self.pmid_to_citation_count[pmid] / (current_year - self.pmid_to_pub_year[pmid] + 0.5), pmid), reverse=True)
        return _sorted[:top_n]

    def close(self) -> None:
        """Close the index"""
        self._idx_cursor.close()
        self._corpus_cursor.close()
        self._index.close()
        self._corpus.close()

    def _get_db_connection(self, db_name: str):
        os.makedirs(self.data_dir, exist_ok=True)
        conn = sqlite3.connect(os.path.join(self.data_dir, f"{db_name}.db"))

        # use WAL and full synchronous for better corruption resistance
        conn.execute('PRAGMA journal_mode=WAL;')
        conn.execute('PRAGMA synchronous=FULL;')

        return conn

    def _initialize(self) -> None:
        _corpus_exists = os.path.exists(os.path.join(self.data_dir, "_corpus.db"))
        _index_exists = os.path.exists(os.path.join(self.data_dir, "_index.db"))

        # check that the shards have an index on ngram
        if _index_exists:
            index = self._get_db_connection("_index")
            cur = index.cursor()
            cur.execute('''SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'shard_%' ''')
            shard_tables = [row[0] for row in cur.fetchall()]
            for shard in shard_tables:
                cur.execute(f'''PRAGMA index_list({shard})''')
                indexes = [row[1] for row in cur.fetchall()]
                if f'idx_ngram_{shard}' not in indexes:
                    print(f"Ngram column index is missing from shard {shard}, creating it now.")

                    # index the ngram column
                    cur.execute(f'''CREATE INDEX IF NOT EXISTS idx_ngram_{shard} ON {shard} (ngram)''')
                    index.commit()

            cur.close()
            index.close()

        if _corpus_exists and _index_exists:
            return

        corpus = self._get_db_connection("_corpus")
        cur = corpus.cursor()
        cur.execute(f'''CREATE TABLE IF NOT EXISTS metadata (key TEXT PRIMARY KEY, value BLOB)''')
        cur.execute('''CREATE TABLE IF NOT EXISTS doc_origins (origin TEXT)''')
        cur.execute(f'''
                    CREATE TABLE IF NOT EXISTS document_versions (
                    uuid TEXT PRIMARY KEY, 
                    is_indexed INTEGER NOT NULL,
                    pmid INTEGER NOT NULL, 
                    pub_year INTEGER NOT NULL, 
                    title TEXT DEFAULT '',
                    abstract TEXT DEFAULT '',
                    body TEXT DEFAULT '',
                    origin TEXT DEFAULT '',
                    citation_count INTEGER DEFAULT 0
                )''')
        corpus.commit()
        cur.close()
        corpus.close()

        # create index db
        index = self._get_db_connection("_index")
        cur = index.cursor()
        cur.execute(f'''CREATE TABLE IF NOT EXISTS query_cache (term TEXT PRIMARY KEY, data BLOB)''')
        for i in range(1, 951):
            shard = f'shard_{i:04d}'
            cur.execute(f'''CREATE TABLE IF NOT EXISTS {shard} (uuid TEXT PRIMARY KEY, ngram TEXT, data BLOB, size INTEGER)''')
            cur.execute(f'''CREATE INDEX IF NOT EXISTS idx_ngram_{shard} ON {shard} (ngram)''')
        index.commit()
        cur.close()
        index.close()

    def _load_metadata(self) -> None:
        """Load metadata about the corpus."""
        # load list of .xml files
        self._corpus_cursor.execute('''SELECT DISTINCT origin FROM doc_origins''')
        rows = self._corpus_cursor.fetchall()
        doc_origins = {row[0] for row in rows if row[0]}
        self.doc_origins = doc_origins
        
        # read pub years
        pmid_to_year_file = "pmid_to_year.npy"
        if os.path.exists(os.path.join(self.data_dir, pmid_to_year_file)):
            with open(os.path.join(self.data_dir, pmid_to_year_file), 'rb') as f:
                data_bytes = f.read()
                self.pmid_to_pub_year = np.frombuffer(data_bytes, dtype=np.uint16)

        # read citation counts
        pmid_to_citation_count_file = "pmid_to_citation_count.npy"
        if os.path.exists(os.path.join(self.data_dir, pmid_to_citation_count_file)):
            with open(os.path.join(self.data_dir, pmid_to_citation_count_file), 'rb') as f:
                data_bytes = f.read()
                self.pmid_to_citation_count = np.frombuffer(data_bytes, dtype=np.uint32)

        if self.pmid_to_pub_year.size:
            self.n_documents = np.count_nonzero(self.pmid_to_pub_year).item()

    def _refresh_metadata(self, new_docs: list[Document]) -> None:
        """Update the corpus database's metadata table."""
        # get max PMID so we can size the arrays.
        # we could use max(max(new_docs.pmid), len(self.pmid_to_pub_year) - 1),
        # but the new_docs don't necessarily have complete data. i.e., we might
        # have data for citation counts for documents that aren't in the corpus.
        # it's sort of an edge case but still.
        document_tables = self._get_tables("documents_%")
        document_tables.sort()

        max_pmid = 0
        for table in document_tables:
            self._corpus_cursor.execute(f'''SELECT MAX(pmid) FROM {table}''')
            row = self._corpus_cursor.fetchone()
            if row:
                max_table_pmid = row[0]
                max_pmid = max(max_pmid, max_table_pmid)

        # create the arrays
        _pmid_to_pub_year = np.zeros(max_pmid + 1, dtype=np.uint16)
        _pmid_to_citation_count = np.zeros(max_pmid + 1, dtype=np.uint32)

        # populate the arrays with existing data if available
        if self.pmid_to_pub_year.size:
            _pmid_to_pub_year[:self.pmid_to_pub_year.size] = self.pmid_to_pub_year
        if self.pmid_to_citation_count.size:
            _pmid_to_citation_count[:self.pmid_to_citation_count.size] = self.pmid_to_citation_count

        # add new data from the documents
        for doc in new_docs:
            pmid = doc.pmid

            if pmid < 1 or pmid >= _pmid_to_pub_year.size:
                continue

            existing_pub_year = _pmid_to_pub_year[pmid]
            existing_citation_count = _pmid_to_citation_count[pmid]

            pub_year = doc.pub_year if doc.pub_year is not None else existing_pub_year
            citation_count = doc.citation_count if doc.citation_count is not None else existing_citation_count

            if pub_year > MAX_CENSOR_YEAR or pub_year < MIN_CENSOR_YEAR:
                print(f"Warning: invalid publication year {pub_year} for PMID {pmid}, setting to {MAX_CENSOR_YEAR}")
                pub_year = MAX_CENSOR_YEAR
            if citation_count > 1_000_000_000 or citation_count < 0:
                print(f"Warning: invalid citation count {citation_count} for PMID {pmid}, setting to 0")
                citation_count = 0

            _pmid_to_pub_year[pmid] = np.uint16(pub_year)
            _pmid_to_citation_count[pmid] = np.uint32(citation_count)

        # save to disk
        pmid_to_year_file = "pmid_to_year.npy"
        packed_pub_years = np.ndarray.tobytes(_pmid_to_pub_year)
        with open(os.path.join(self.data_dir, pmid_to_year_file), 'wb') as f:
            f.write(packed_pub_years)

        pmid_to_citation_count_file = "pmid_to_citation_count.npy"
        packed_citation_counts = np.ndarray.tobytes(_pmid_to_citation_count)
        with open(os.path.join(self.data_dir, pmid_to_citation_count_file), 'wb') as f:
            f.write(packed_citation_counts)

        # load the new metadata
        self._load_metadata()

    def _get_tables(self, like: str) -> list[str]:
        # a little hacky but figure out what database we're querying
        if "doc" in like:
            cursor = self._corpus_cursor
        elif "shard" in like or "fragmented" in like:
            cursor = self._idx_cursor
        else:
            raise FastKmException(f"Unknown table type for like pattern: {like}")

        # fetch table names
        cursor.execute(f"SELECT name FROM sqlite_master WHERE type='table' AND name LIKE '{like}'")

        rows = cursor.fetchall()
        tables = [row[0] for row in rows]
        tables.sort()
        return tables

    def _start_query_cache_tracking(self) -> dict[tuple[str, str], list[tuple[str, tuple[str, ...]]]]:
        """Decide which cached phrases to look for in the documents this run indexes, and
        return them keyed by their first two tokens (see _find_cached_phrases).

        Three tables hold this between steps 1 and 4 (and across a crash):
        - query_cache_delta_terms: the cached phrases being looked for
        - query_cache_delta_docs: PMIDs indexed since tracking started
        - query_cache_delta_matches: (phrase, PMID) for each tracked phrase found in one of them
        A fresh run tracks every phrase in the cache. A run resuming a crashed one keeps the
        phrases it was tracking: a phrase cached since then was not looked for in the
        documents already recorded, so it is searched again in the whole index instead.
        If a crashed run indexed documents without tracking (fragmented shards are left
        but no documents were recorded), nothing is tracked and every phrase is searched again."""
        self._idx_cursor.execute('''CREATE TABLE IF NOT EXISTS query_cache_delta_terms (term TEXT PRIMARY KEY)''')
        self._idx_cursor.execute('''CREATE TABLE IF NOT EXISTS query_cache_delta_docs (pmid INTEGER PRIMARY KEY)''')
        self._idx_cursor.execute('''CREATE TABLE IF NOT EXISTS query_cache_delta_matches (term TEXT, pmid INTEGER, PRIMARY KEY (term, pmid))''')

        self._idx_cursor.execute('''SELECT 1 FROM query_cache_delta_docs LIMIT 1''')
        is_resuming = self._idx_cursor.fetchone() is not None
        if not is_resuming:
            self._idx_cursor.execute('''DELETE FROM query_cache_delta_terms''')
            self._idx_cursor.execute('''DELETE FROM query_cache_delta_matches''')
            if not self.is_indexing_in_progress():
                self._idx_cursor.execute('''INSERT INTO query_cache_delta_terms (term) SELECT term FROM query_cache''')
        self._index.commit()

        self._idx_cursor.execute('''SELECT term FROM query_cache_delta_terms''')
        matcher = dict[tuple[str, str], list[tuple[str, tuple[str, ...]]]]()
        for (term,) in self._idx_cursor.fetchall():
            tokens = tuple(term.split(" "))
            if len(tokens) < 3:
                continue # only phrases of 3+ tokens are cached
            matcher.setdefault(tokens[:2], []).append((term, tokens))
        return matcher

    def _update_cached_phrase(self, term: str, changed_pmids: np.ndarray) -> bool:
        """Update one cached phrase's PMIDs for the documents indexed this run (sorted
        changed_pmids). Returns False if the cached entry can't be read."""
        self._idx_cursor.execute('''SELECT data FROM query_cache WHERE term = ?''', (term,))
        row = self._idx_cursor.fetchone()
        try:
            cached_pmids = _msgpack_load(row[0])
        except Exception:
            return False

        # drop the changed documents: each one's current text is matched below
        old = np.fromiter(cached_pmids, dtype=np.int64, count=len(cached_pmids))
        if len(old) and len(changed_pmids):
            positions = np.minimum(np.searchsorted(changed_pmids, old), len(changed_pmids) - 1)
            old = old[changed_pmids[positions] != old]
        pmids = set(old.tolist())

        self._idx_cursor.execute('''SELECT pmid FROM query_cache_delta_matches WHERE term = ?''', (term,))
        pmids.update(row[0] for row in self._idx_cursor.fetchall())

        self._idx_cursor.execute('''UPDATE query_cache SET data = ? WHERE term = ?''', (_msgpack_dump(pmids), term))
        return True

    def _clear_query_cache_tracking(self) -> None:
        self._idx_cursor.execute('''DELETE FROM query_cache_delta_terms''')
        self._idx_cursor.execute('''DELETE FROM query_cache_delta_docs''')
        self._idx_cursor.execute('''DELETE FROM query_cache_delta_matches''')
        self._index.commit()

    def _search_index(self, subterm: str) -> set[int]:
        gram_n = util.get_ngram_n(subterm)

        if gram_n <= 2:
            data = self._get_ngram_data(subterm)
            return data if isinstance(data, set) else set(data)

        # a phrase of n tokens matches where a set of its bi-grams occurs at the right
        # offsets, as long as that set covers every token. we use the cheapest such set,
        # which skips huge bi-grams like 'of the' when it can.
        tokens = subterm.split(" ")
        bi_grams = [f"{tokens[i]} {tokens[i+1]}" for i in range(len(tokens) - 1)]
        sizes = self._get_ngram_sizes(bi_grams)
        if any(size == 0 for size in sizes):
            return set() # a bi-gram of the phrase occurs nowhere, so the phrase can't either
        offsets = _cheapest_bi_gram_cover(sizes)

        # load the smallest bi-grams first, narrowing down candidate PMIDs as we go.
        # a bi-gram the phrase repeats ('the the the') is loaded once
        offset_to_data = dict[int, dict[int, list[int]]]()
        bi_gram_to_data = dict[str, dict[int, list[int]]]()
        maybe_pmids = None
        for offset in sorted(offsets, key=lambda o: sizes[o]):
            bi_gram = bi_grams[offset]
            if bi_gram in bi_gram_to_data:
                offset_to_data[offset] = bi_gram_to_data[bi_gram]
                continue
            offset_to_data[offset] = bi_gram_to_data[bi_gram] = self._get_ngram_data(bi_gram)
            if maybe_pmids is None:
                maybe_pmids = set(offset_to_data[offset])
            else:
                maybe_pmids.intersection_update(offset_to_data[offset])
            if not maybe_pmids:
                return set()

        pmids = set()
        first_bi_gram_pmid_to_positions = offset_to_data[0]
        for pmid in maybe_pmids:
            for pos0 in first_bi_gram_pmid_to_positions[pmid]:
                if all(pos0 + offset in offset_to_data[offset][pmid] for offset in offsets[1:]):
                    pmids.add(pmid)
                    break

        return pmids

    def _get_ngram_sizes(self, ngrams: list[str]) -> list[int]:
        """Stored size of each ngram's data in bytes (0 if it occurs nowhere), without loading the data.

        Only an estimate, for choosing which bi-grams to load: the size column is set when a shard
        is defragmented (to the sum of its fragments), and rewriting a row's data after documents
        are removed or revised leaves it alone. 0 is exact, since rows are only inserted with a size."""
        # an ngram already in memory is nearly free to use
        return [1 if ngram in self._ngram_cache else self._stored_ngram_size(ngram) for ngram in ngrams]

    def _stored_ngram_size(self, ngram: str) -> int:
        self._idx_cursor.execute(f'''SELECT SUM(size) FROM {_ngram_to_shard_name(ngram)} WHERE ngram = ?''', (ngram,))
        return self._idx_cursor.fetchone()[0] or 0

    def _get_ngram_data(self, ngram: str) -> set[int] | dict[int, list[int]]:
        """PMIDs of a unigram, or PMIDs and positions of a bi-gram."""
        if ngram in self._ngram_cache:
            return self._ngram_cache[ngram]

        shard_name = _ngram_to_shard_name(ngram)
        self._idx_cursor.execute(f'''SELECT data FROM {shard_name} WHERE ngram = ?''', (ngram,))
        rows = self._idx_cursor.fetchall()

        if not rows:
            # ngram does not occur in any document
            return set() if ' ' not in ngram else dict()

        data = None
        for row in rows:
            pmids_maybe_with_positions = _msgpack_load(row[0])
            if data is None:
                data = pmids_maybe_with_positions
            else:
                data.update(pmids_maybe_with_positions)

        # cache expensive ngram data in memory if it's going to be used a lot
        if len(data) > 1_000_000 and ngram in self._bi_grams_maybe_should_cache:
            self._ngram_cache[ngram] = data

        return data

    def _ngrams_deleted_in_new_version(self, pmid: int, indexed_uuids: list[str]) -> set[str]:
        """N-grams of the indexed (old) versions of a document that its canonical (new) version doesn't have."""
        ngrams_indexed = dict[str, dict[int, list[int]]]()
        for indexed_uuid in indexed_uuids:
            self._corpus_cursor.execute(f'''SELECT title, abstract FROM document_versions WHERE uuid = ?''', (indexed_uuid,))
            title, abstract = self._corpus_cursor.fetchone()
            util.index_document(Document(pmid=pmid, pub_year=0, title=title, abstract=abstract, origin=''), ngrams_indexed)

        self._corpus_cursor.execute(f'''SELECT title, abstract FROM {_pmid_to_table_name(pmid)} WHERE pmid = ?''', (pmid,))
        title, abstract = self._corpus_cursor.fetchone()
        ngrams_canonical = dict[str, dict[int, list[int]]]()
        util.index_document(Document(pmid=pmid, pub_year=0, title=title, abstract=abstract, origin=''), ngrams_canonical)

        return set(ngrams_indexed) - set(ngrams_canonical)

    def _rows_without_pmids(self, by_shard: dict[str, dict[str, set[int]]]) -> Generator[tuple[str, list], None, None]:
        """Each shard in by_shard (shard -> n-gram -> PMIDs), with its rows that hold any of the
        PMIDs rewritten without them: (data, uuid). Worked out in INDEXING_WORKERS processes, from
        what's committed; the shards aren't written until all of them have been read."""
        index_db = os.path.join(self.data_dir, "_index.db")
        yield from self._map_shards(_rows_without_pmids, [(index_db, shard, by_shard[shard]) for shard in sorted(by_shard)])

    def _defragment_shard(self, fragmented_shard: str) -> None:
        """Merge a fragmented shard into its shard and drop it."""
        rows = _defragmented_shard_rows(os.path.join(self.data_dir, "_index.db"), fragmented_shard, MAX_ROW_BYTES)
        self._write_defragmented_shard(fragmented_shard, rows)

    def _defragmented_shards(self, fragmented_shards: list[str]) -> Generator[tuple[str, list], None, None]:
        """Each fragmented shard, in order, with the rows to write for it."""
        index_db = os.path.join(self.data_dir, "_index.db")
        yield from self._map_shards(_defragmented_shard_rows, [(index_db, fragmented_shard, MAX_ROW_BYTES) for fragmented_shard in fragmented_shards])

    def _map_shards(self, function, args_per_shard: list[tuple]) -> Generator[tuple[str, list], None, None]:
        """(shard argument, function(*args)) for each args in order; args[1] names the shard."""
        for args, result in _map_in_order(function, args_per_shard, max_in_flight=2 * INDEXING_WORKERS, yield_args=True):
            yield args[1], result

    def _write_defragmented_shard(self, fragmented_shard: str, rows: list) -> None:
        """Write a shard's defragmented rows and drop its fragmented shard, in one transaction."""
        shard = fragmented_shard.replace('fragmented_', '')
        self._idx_cursor.executemany(f'''INSERT INTO {shard} (uuid, ngram, data, size) VALUES (?, ?, ?, ?) ON CONFLICT (uuid) DO UPDATE SET ngram = EXCLUDED.ngram, data = EXCLUDED.data, size = EXCLUDED.size''', rows)
        self._idx_cursor.execute(f'''DROP TABLE IF EXISTS {fragmented_shard}''')
        self._index.commit()

def _gc_paused(function):
    """Run the function with Python's cyclic garbage collector paused. The worker functions below
    build or decode millions of dicts, lists and sets, and the allocations keep setting off
    collections that walk all of them. None of them can be in a reference cycle, so reference
    counting frees them anyway and the collections find nothing."""
    @functools.wraps(function)
    def without_gc(*args, **kwargs):
        was_enabled = gc.isenabled()
        gc.disable()
        try:
            return function(*args, **kwargs)
        finally:
            if was_enabled:
                gc.enable()
    return without_gc

def _map_in_order(function, args_iterable, max_in_flight: int, yield_args: bool = False):
    """function(*args) for each args in order, as (args, result) if yield_args. With INDEXING_WORKERS
    > 1 the calls run in that many other processes, at most max_in_flight at a time (a few ahead of
    the one the caller is handling, and few enough that finished ones can't pile up in memory).
    args are only taken from args_iterable as there's room for them."""
    args_iterator = iter(args_iterable)
    if INDEXING_WORKERS <= 1:
        for args in args_iterator:
            result = function(*args)
            yield (args, result) if yield_args else result
        return

    # spawn, not fork: this process has open SQLite connections, which a forked child must not use
    with ProcessPoolExecutor(INDEXING_WORKERS, mp_context=multiprocessing.get_context("spawn")) as pool:
        pending = collections.deque()
        for args in args_iterator:
            pending.append((args, pool.submit(function, *args)))
            if len(pending) >= max_in_flight:
                args, future = pending.popleft()
                yield (args, future.result()) if yield_args else future.result()
        while pending:
            args, future = pending.popleft()
            yield (args, future.result()) if yield_args else future.result()

@_gc_paused
def _encoded_fragments(batch: list[tuple], doc_table: str, cached_phrase_matcher: dict[tuple[str, str], list[tuple[str, tuple[str, ...]]]] | None = None
                       ) -> tuple[list[tuple[str, list[tuple[str, bytes]]]], list[tuple[int, list[str]]]]:
    """Index a batch of document rows (pmid, pub_year, title, abstract, origin): for each fragmented
    shard, in order, its (ngram, encoded data) fragments. With a cached_phrase_matcher (see
    _start_query_cache_tracking), also each document's (pmid, cached phrases it contains), in
    batch order. Can run in another process. (doc_table, the batch's table, isn't needed here;
    it's passed so the caller gets it back with the result.)"""
    index_update = dict()
    phrase_matches = list[tuple[int, list[str]]]()
    for doc_row in batch:
        doc = Document(pmid=doc_row[0], pub_year=doc_row[1], title=doc_row[2], abstract=doc_row[3], origin=doc_row[4])
        util.index_document(doc, index_update)
        if cached_phrase_matcher:
            phrase_matches.append((doc.pmid, sorted(_find_cached_phrases(doc, cached_phrase_matcher))))

    shard_to_fragments = dict[str, list[tuple[str, bytes]]]()
    for ngram, data_fragment in index_update.items():
        fragmented_shard = _ngram_to_shard_name(ngram, get_fragmented_name=True)
        shard_to_fragments.setdefault(fragmented_shard, []).append((ngram, _msgpack_dump(data_fragment)))
    return sorted(shard_to_fragments.items()), phrase_matches

@_gc_paused
def _rows_without_pmids(index_db: str, shard: str, ngram_pmids: dict[str, set[int]]) -> list[tuple[bytes, str]]:
    """(data, uuid) for each of the shard's rows of these n-grams that holds any of the n-gram's
    PMIDs, with those PMIDs deleted. Only reads the index, so it can run in another process."""
    conn = sqlite3.connect(f"file:{index_db}?mode=ro", uri=True)
    rows_to_write = []
    for ngram in sorted(ngram_pmids):
        pmids = ngram_pmids[ngram]
        keys = _pmid_keys(pmids)
        for row_uuid, data in conn.execute(f'''SELECT uuid, data FROM {shard} WHERE ngram = ?''', (ngram,)):
            # most rows of a common n-gram hold none of the PMIDs; checking the bytes is far
            # cheaper than decoding the row
            if not _row_may_contain(data, keys):
                continue
            decoded = _msgpack_load(data)
            in_row = pmids.intersection(decoded)
            if not in_row:
                continue
            for pmid in in_row:
                if isinstance(decoded, set):
                    decoded.remove(pmid)
                else:
                    del decoded[pmid]
            rows_to_write.append((_msgpack_dump(decoded), row_uuid))
    conn.close()
    return rows_to_write

@_gc_paused
def _defragmented_shard_rows(index_db: str, fragmented_shard: str, max_row_bytes: int) -> list[tuple[str, str, bytes, int]]:
    """The rows (uuid, ngram, data, size) to write to a shard to merge its fragmented shard into it:
    rows that are new or replace a row with the same uuid. Only reads the index, so it can run in
    another process while shards are being written."""
    shard = fragmented_shard.replace('fragmented_', '')
    conn = sqlite3.connect(f"file:{index_db}?mode=ro", uri=True)
    fragment_cursor = conn.cursor()
    shard_cursor = conn.cursor()
    rows_to_write = []

    # get fragmented shard data and group by ngram
    # in insertion order within an n-gram, so a document's newest version is merged last
    fragment_cursor.execute(f'''SELECT ngram, data FROM {fragmented_shard} ORDER BY ngram, rowid''')
    for ngram, rows in groupby(fragment_cursor, key=lambda row: row[0]):
        fragment_rows = [("", ngram, data, len(data)) for _, data in rows]

        # get existing shard rows for this ngram
        # shard table structure: uuid TEXT PRIMARY KEY, ngram TEXT, data BLOB, size INTEGER
        shard_cursor.execute(f'''SELECT uuid, ngram, data, size FROM {shard} WHERE ngram = ?''', (ngram,))
        shard_rows = shard_cursor.fetchall()

        # get the shard row to add to, if any
        active_shard_row = [shard_row for shard_row in shard_rows if shard_row[3] < max_row_bytes]
        active_shard_row = active_shard_row[0] if active_shard_row else None

        # insert the active shard row so it gets combined with the fragments
        if active_shard_row:
            fragment_rows.insert(0, active_shard_row)

        # combine fragments
        gram_n = util.get_ngram_n(ngram)
        existing_uuid = fragment_rows[0][0] # empty string if there is no existing shard data for this term

        defragmented_rows = []
        defragmented_row_data = set() if gram_n == 1 else dict()
        defragmented_row_size = 0
        defragmented_row_uuid = str(uuid.uuid4()) if not existing_uuid else existing_uuid
        incoming_pmids = set[int]()  # PMIDs in the fragments (not the active row)
        for i, fragment_row in enumerate(fragment_rows):
            encoded_fragment = fragment_row[2]
            decoded_fragment = _msgpack_load(encoded_fragment)
            if not (active_shard_row and i == 0):
                incoming_pmids.update(decoded_fragment)
            defragmented_row_data.update(decoded_fragment)
            defragmented_row_size += len(encoded_fragment)

            if defragmented_row_size > max_row_bytes or i == len(fragment_rows) - 1:
                defragmented_row_data_bytes = _msgpack_dump(defragmented_row_data)

                # defragmented_row_size is technically wrong here (too high). but if we insert two rows with size <1_000_000
                # into the shard, that will mess everything up.
                defragmented_rows.append((defragmented_row_uuid, ngram, defragmented_row_data_bytes, defragmented_row_size))

            if defragmented_row_size > max_row_bytes:
                # reset for next row
                defragmented_row_data = set() if gram_n == 1 else dict()
                defragmented_row_size = 0
                defragmented_row_uuid = str(uuid.uuid4())

        # the n-gram's rows once these are written: uuid -> (data, size)
        rows_after = {shard_row[0]: (shard_row[2], shard_row[3]) for shard_row in shard_rows}
        to_write = {}
        for defragmented_row in defragmented_rows:
            rows_after[defragmented_row[0]] = (defragmented_row[2], defragmented_row[3])
            to_write[defragmented_row[0]] = defragmented_row

        # --- data integrity check for ngrams with >1 defragmented row (rare) ---
        if len(rows_after) > 1:
            # each PMID should only be observed once.
            # the other rows were consistent before this merge, so a duplicate is an incoming PMID
            # that two rows hold: one row not written now (e.g. a revised document's n-gram that
            # its old version had too), or two of the rows just written (a merge split over
            # several rows can put a revised document's old version, from the active row, in one,
            # and its new version, from a later fragment, in another). only rows whose bytes can
            # hold an incoming PMID are decoded: a common n-gram has many rows, and decoding all
            # of them for every merge was much of the time this step took.
            # the newest data for a PMID is in the rows just written: fragments are always newer
            # than the shard's other rows (they're defragmented in the same run that wrote them,
            # or, after a crash, in the next one), and within this merge a later row holds a
            # later fragment. so each duplicate is kept in the last written row that holds it and
            # removed from every other row. (no document has to be read and indexed again, which
            # for revised documents was most of the time this step took.)
            written_order = {defragmented_row[0]: i for i, defragmented_row in enumerate(defragmented_rows)}
            duplicate_pmids = set[int]()
            seen_in_written = set[int]()
            pmid_to_keeper = dict[int, int]()  # PMID -> position in written_order of the row that keeps it
            decoded_rows = dict[str, set[int] | dict[int, list[int]]]()
            incoming_keys = _pmid_keys(incoming_pmids)  # once for all of the n-gram's rows
            for row_uuid, (data, _) in rows_after.items():
                if not _row_may_contain(data, incoming_keys):
                    continue
                decoded = _msgpack_load(data)
                in_row = incoming_pmids.intersection(decoded)
                if not in_row:
                    continue
                decoded_rows[row_uuid] = decoded
                if row_uuid in written_order:
                    duplicate_pmids.update(in_row & seen_in_written)
                    seen_in_written.update(in_row)
                    order = written_order[row_uuid]
                    for pmid in in_row:
                        if pmid_to_keeper.get(pmid, -1) < order:
                            pmid_to_keeper[pmid] = order
                else:
                    duplicate_pmids.update(in_row)

            # delete each duplicate PMID from every row but the one that keeps it
            for row_uuid, decoded in decoded_rows.items():
                order = written_order.get(row_uuid)
                to_delete = [pmid for pmid in duplicate_pmids.intersection(decoded) if pmid_to_keeper[pmid] != order]
                if not to_delete:
                    continue
                for pmid in to_delete:
                    if isinstance(decoded, set):
                        decoded.remove(pmid)
                    else:
                        del decoded[pmid]
                # a row's size isn't changed by deleting from it (as when rows are rewritten in step 3)
                to_write[row_uuid] = (row_uuid, ngram, _msgpack_dump(decoded), rows_after[row_uuid][1])

        rows_to_write.extend(to_write.values())

    conn.close()
    return rows_to_write

def _ngram_to_shard_name(ngram: str, get_fragmented_name: bool = False) -> str:
    # sqlite has a max num tables of 2000, so if we want 2 tables per shard,
    # (one fragmented and one not), we can have up to 1000 shards.
    # we will use 950 shards to leave some room for other tables (e.g. 
    # metadata, pmid counts, etc.)
    n_total_shards = 950

    # could use md5 or sha256, this is kind of ugly
    hash_val = zlib.crc32(ngram.encode('utf-8')) & 0xffffffff
    shard_num = (hash_val % n_total_shards) + 1
    shard_name = f'shard_{shard_num:04d}'

    if get_fragmented_name:
        return f'fragmented_{shard_name}'
    
    return shard_name

def _cheapest_bi_gram_cover(sizes: list[int]) -> list[int]:
    """Given the sizes of a phrase's consecutive bi-grams, pick the offsets of the
    cheapest set of bi-grams that still covers every token of the phrase.
    The first and last bi-grams are always needed, and no two picked bi-grams may be
    more than 2 apart, or the token between them would go unchecked."""
    # best[i] = (cost, offsets) of the cheapest cover of tokens 0..i+1 that picks bi-gram i
    best = [(sizes[0], [0])]
    for i in range(1, len(sizes)):
        candidates = [best[i - 1]] if i < 2 else [best[i - 1], best[i - 2]]
        cost, offsets = min(candidates, key=lambda c: c[0])
        best.append((cost + sizes[i], offsets + [i]))
    return best[-1][1]

def _pmid_to_table_name(pmid: int) -> str:
    return f'documents_{(pmid // 1_000_000):02d}m'

def _evaluate_composite_term(composite_term: str, pmids: dict[str, set[int]]) -> set[int]:
    namespace = dict()
    names = dict[str, str]()

    subterms = util.get_subterms(composite_term, keep_logical_operators=True)
    for i in range(len(subterms)):
        subterm = subterms[i]

        # don't modify logical operators
        if subterm in util.logical_operators:
            continue

        # we need to make each subterm a valid Python variable name,
        # so we generate a variable name here for each subterm.
        # (a name made from the subterm itself can fail: Python reads 'µ' (micro sign) as 'μ')
        if subterm not in names:
            names[subterm] = f"_{len(names)}"
            namespace[names[subterm]] = pmids.get(subterm, set())
        subterms[i] = names[subterm]
    
    space_replaced_composite_term = " ".join(subterms)
    try:
        return eval(space_replaced_composite_term, {"__builtins__": {}}, namespace)
    except Exception as e:
        # raise FastKmException(f"Malformed expression: {composite_term}")
        print(f"Error evaluating composite term '{composite_term}': {e}")
        return set()
    
def _pmid_keys(pmids: set[int]) -> np.ndarray | None:
    """The PMIDs, sorted, for _row_may_contain to check many rows against. None if one of them
    isn't written as 0xce plus 4 bytes, so every row has to be decoded to find out."""
    if pmids and (min(pmids) < 0x10000 or max(pmids) >= 2**32):
        return None
    return np.sort(np.fromiter(pmids, dtype=np.uint32, count=len(pmids)))

def _row_may_contain(data: bytes, pmids: set[int] | np.ndarray | None) -> bool:
    """False only if none of the PMIDs is a key in this msgpack-encoded row. msgpack writes an
    integer key 0x10000 <= pmid < 2**32 as 0xce followed by its 4 big-endian bytes, so if the row
    has one of the PMIDs, its bytes contain that sequence. Other bytes can match by chance, which
    only means the row is decoded. pmids can be a set, or _pmid_keys of one, which is much faster
    when checking several rows against the same PMIDs."""
    keys = pmids if pmids is None or isinstance(pmids, np.ndarray) else _pmid_keys(pmids)
    if keys is None:
        return True  # encoded differently: decode the row to find out
    if not keys.size:
        return False
    row = np.frombuffer(data, dtype=np.uint8)
    at = np.flatnonzero(row[:-4] == 0xce) + 1
    candidates = (row[at].astype(np.uint32) << 24) | (row[at + 1].astype(np.uint32) << 16) | (row[at + 2].astype(np.uint32) << 8) | row[at + 3]
    # binary search of the sorted PMIDs: much faster than np.isin, which sorts both every time
    i = np.searchsorted(keys, candidates)
    np.minimum(i, keys.size - 1, out=i)
    return bool((keys[i] == candidates).any())

def _find_cached_phrases(doc: Document, matcher: dict[tuple[str, str], list[tuple[str, tuple[str, ...]]]]) -> set[str]:
    """The cached phrases (from _start_query_cache_tracking) that occur in a document.
    Tokenized the same way as indexing, and like search, a phrase never spans the title
    and abstract."""
    found = set[str]()
    for text in (doc.title or "", doc.abstract or ""):
        tokens = util.tokenize_text(text)
        for i in range(len(tokens) - 2):
            candidates = matcher.get((tokens[i], tokens[i + 1]))
            if not candidates:
                continue
            for term, phrase_tokens in candidates:
                if tuple(tokens[i:i + len(phrase_tokens)]) == phrase_tokens:
                    found.add(term)
    return found

def _msgpack_load(data: bytes) -> set[int] | dict[int, list[int]]:
    decoded = msgpack.loads(data, strict_map_key=False)
    if isinstance(decoded, list):
        return set(decoded)
    return decoded

def _msgpack_dump(data: set[int] | dict[int, list[int]]) -> bytes:
    if isinstance(data, set):
        data = list(data)
    return msgpack.dumps(data)