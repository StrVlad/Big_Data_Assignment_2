import os
import re
from collections import Counter

from pathvalidate import sanitize_filename


TOKEN_PATTERN = re.compile(r"[A-Za-z0-9]+(?:['-][A-Za-z0-9]+)?")
WHITESPACE_PATTERN = re.compile(r"\s+")


def tokenize(text):
    return TOKEN_PATTERN.findall((text or "").lower())


def count_terms(text):
    tokens = tokenize(text)
    return Counter(tokens), len(tokens)


def normalize_text(text):
    if text is None:
        return ""
    sanitized = text.replace("\t", " ").replace("\r", " ").replace("\n", " ")
    return WHITESPACE_PATTERN.sub(" ", sanitized).strip()


def parse_doc_filename(path):
    filename = os.path.basename(path)
    if filename.endswith(".txt"):
        filename = filename[:-4]

    if "_" not in filename:
        raise ValueError(f"Document filename must follow <doc_id>_<doc_title>.txt: {path}")

    doc_id, raw_title = filename.split("_", 1)
    return doc_id, raw_title.replace("_", " ")


def build_doc_filename(doc_id, title):
    safe_title = sanitize_filename(str(title)).replace(" ", "_")
    return f"{doc_id}_{safe_title}.txt"
