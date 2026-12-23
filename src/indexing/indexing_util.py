import re
import nltk
from src.documents.document import Document

word_tokenizer = nltk.RegexpTokenizer(r"\w+") # remove all non-word characters
word_tokenizer_lop = nltk.RegexpTokenizer(r"\w+|[&|()]") # keep logical operators as separate tokens
logical_operators = ['&', '|', '(', ')']

def sanitize_term_for_search(term: str, keep_logical_operators=True, text_parentheses=True) -> str:
    """Lowercase a term and drop punctuation, keeping & | ( ) if keep_logical_operators.
    text_parentheses: also drop parentheses that are text, not grouping (see
    remove_text_parentheses). Off only for strings that must stay as they were stored."""
    if keep_logical_operators and text_parentheses:
        term = remove_text_parentheses(term)
    tokens = _tokenize_text(term, keep_logical_operators)

    if not keep_logical_operators:
        sanitized = ' '.join(tokens)
    else:
        out = []
        for i, token in enumerate(tokens):
            if i > 0 and token not in logical_operators and tokens[i-1] not in logical_operators:
                out.append(' ')
            out.append(token)
        sanitized = ''.join(out)
    return sanitized

_paren_token = re.compile(r"\w+|[&|()]")

def remove_text_parentheses(term: str) -> str:
    """Replace parentheses that aren't grouping with spaces. Term lists often use them as text,
    e.g. 'acute (transverse) myelitis', '(+)-aldosterone', 'ATP-BINDING CASSETTE, SUB-FAMILY A
    (ABC1), MEMBER 1', which as a query is not valid and matches nothing. A pair of parentheses is
    grouping if it encloses a word and is bounded on both sides by an operator or by the term's
    start or end, as in '(a|b)&c'. Unmatched parentheses are never grouping.
    A pair that encloses an operator ('cancer (breast|lung)') is left as it is: unwrapping it
    would let the operator apply to the whole term ('cancer breast' OR 'lung')."""
    tokens = [(m.group(), m.start()) for m in _paren_token.finditer(term)]
    pairs, stack, text = [], [], []
    for i, (token, _start) in enumerate(tokens):
        if token == "(":
            stack.append(i)
        elif token == ")":
            if stack:
                pairs.append((stack.pop(), i))
            else:
                text.append(i)
    text.extend(stack)

    for open_i, close_i in pairs:
        opens_group = open_i == 0 or tokens[open_i - 1][0] in ("(", "|", "&")
        closes_group = close_i == len(tokens) - 1 or tokens[close_i + 1][0] in (")", "|", "&")
        inside = [tokens[k][0] for k in range(open_i + 1, close_i)]
        has_word = any(t not in logical_operators for t in inside)
        has_operator = "|" in inside or "&" in inside
        if not has_operator and not (opens_group and closes_group and has_word):
            text.extend((open_i, close_i))

    chars = list(term)
    for i in text:
        chars[tokens[i][1]] = " "
    return "".join(chars)

def get_subterms(composite_term: str, keep_logical_operators=False) -> list[str]:
    """Split a composite term into subterms based on logical operators."""
    tokens = _tokenize_text(composite_term, True)
    subterms = []
    current_subterm = []
    for token in tokens:
        if token in logical_operators:
            subterms.append(' '.join(current_subterm).strip())
            current_subterm = []
            if keep_logical_operators:
                subterms.append(token)
        else:
            current_subterm.append(token)
    if current_subterm:
        subterms.append(' '.join(current_subterm).strip())
    subterms = [subterm for subterm in subterms if subterm]  # remove empty strings
    return subterms

def get_ngrams(subterm: str, n: list[int] = [1, 2]) -> list[str]:
    """Get n-grams from a list of tokens."""
    tokens = _tokenize_text(subterm, keep_logical_operators=False)
    ngrams = []
    for i in range(len(tokens)):
        for k in n:
            if i + k <= len(tokens):
                ngram = str.join(' ', tokens[i:i+k])
                ngrams.append(ngram)
    return ngrams

def get_ngram_n(ngram: str) -> int:
    return ngram.count(' ') + 1

def index_document(doc: Document, index: dict) -> None:
    """Add a document's unigrams (as a set of PMIDs) and bi-grams (PMID -> positions) to index.
    A title token's position is its index; an abstract token's is its index plus the position
    of the title's last token plus 2 (2 if there's no title), so a phrase never spans the two."""
    tokens = _tokenize_text(doc.title, keep_logical_operators=False)
    _index_tokens(tokens, 0, doc.pmid, index)
    last_title_position = len(tokens) - 1 if tokens else 0
    tokens = _tokenize_text(doc.abstract, keep_logical_operators=False)
    _index_tokens(tokens, last_title_position + 2, doc.pmid, index)

def _index_tokens(tokens: list[str], offset: int, pmid: int, index: dict) -> None:
    # each token, then the bi-gram it starts, in order: the same order (and so the same index)
    # as placing every n-gram one at a time, without a call and a slice per n-gram. this runs
    # for every document indexed, so it's most of indexing's time after tokenizing.
    get = index.get
    last = len(tokens) - 1
    for j, token in enumerate(tokens):
        # for unigrams we presumably do not need their position information
        # so we store those as a set of PMIDs instead of a dict of PMIDs to positions
        pmids = get(token)
        if pmids is None:
            index[token] = {pmid}
        else:
            pmids.add(pmid)

        if j < last:
            bi_gram = token + ' ' + tokens[j + 1]
            pmid_to_positions = get(bi_gram)
            if pmid_to_positions is None:
                index[bi_gram] = {pmid: [offset + j]}
            else:
                positions = pmid_to_positions.get(pmid)
                if positions is None:
                    pmid_to_positions[pmid] = [offset + j]
                else:
                    positions.append(offset + j)

def _tokenize_text(text: str, keep_logical_operators: bool) -> list[str]:
    """Split text into a list of words (tokens)."""
    # underscore counts as a 'word character' in regex but not in our search system.
    # we replace underscore with a space here, which is a non-word character in regex.
    text = text.lower().strip().replace('_', ' ')
    if not keep_logical_operators:
        tokens = word_tokenizer.tokenize(text)
    else:
        tokens = word_tokenizer_lop.tokenize(text)

    return tokens
