
from __future__ import annotations

import json
import re
from collections import Counter, defaultdict
from html import unescape
from pathlib import Path


from marker.config.parser import ConfigParser
from marker.converters.pdf import PdfConverter
from marker.models import create_model_dict

from pathlib import Path; import os
os.chdir(Path(__file__).resolve().parent)

# =============================================================================
# GraphRAG向け PDF抽出スクリプト
# =============================================================================
# 目的:
# - 本文だけでなく、Title / Abstract / Keywords / Section / Caption / Table text を残す
# - References は検索ノイズになるので除外
# - 出現順を維持する
# - 後段の「3文 + 前1文」チャンク分割に使いやすいJSON/JSONLを出力する
#
# 注意:
# - この段階ではスコアリングしない
# - 10項目の評価RubricはDify側プロンプトで使う
# - GraphRAG側には source_type / section / page / text を渡す


# ---------- 設定 ----------
# 本文として候補にする block_type
BODY_TYPES = {
    "Text",
    "TextInlineMath",
}

# 必要ならListItemも入れる。
# 論文によっては箇条書きに改変内容が入るが、References周辺のノイズも増える。
INCLUDE_LIST_ITEMS = False
if INCLUDE_LIST_ITEMS:
    BODY_TYPES.add("ListItem")


# 見出し・タイトル・キャプション・表
TITLE_TYPES = {
    "Title",
}

SECTION_TYPES = {
    "SectionHeader",
}

CAPTION_TYPES = {
    "Caption",
}

TABLE_TYPES = {
    "Table",
}


# source_typeごとの最小文字数
# caption/tableは短くても意味があるので本文より小さくする。
MIN_CHARS_BY_SOURCE_TYPE = {
    "abstract": 80,
    "main_text": 100,
    "figure_caption": 25,
    "table_caption": 25,
    "caption": 25,
    "table_text": 30,
}

# 短文の繰り返しを header/footer とみなす上限
REPEATED_SHORT_MAX_CHARS = 180

# 結合時に、次ブロックの先頭語として「続きっぽい」とみなす語
CONTINUATION_WORDS = {
    "and", "or", "but", "nor", "so", "yet",
    "because", "while", "whereas", "although", "though",
    "which", "that", "who", "whom", "whose", "when", "where",
    "with", "without", "using", "including", "included",
    "via", "thereby", "therefore", "however", "thus", "then",
    "than", "of", "to", "for", "from", "in", "on", "at", "by", "as",
    "is", "are", "was", "were", "be", "been", "being",
    "has", "have", "had", "can", "could", "may", "might", "should", "would",
}

AFFILIATION_WORDS = {
    "university", "department", "faculty", "school", "college", "institute",
    "laboratory", "lab", "center", "centre", "hospital", "clinic", "division",
    "correspondence", "corresponding author", "author contributions",
    "supplementary", "available online", "received", "accepted", "published",
    "copyright", "all rights reserved",
}

JOURNAL_WORDS = {
    "journal", "vol.", "volume", "issue", "issn", "published by",
    "elsevier", "springer", "wiley", "taylor", "francis",
}

# 参考文献セクション開始の見出し
REFERENCE_HEADING_RE = re.compile(
    r"^\s*(?:(?:\d+(?:\.\d+)*)|[IVXLCM]+)?\.?\s*"
    r"(references|bibliography|literature cited|works cited)\s*$",
    re.I,
)

# 収集しない後方セクション
NON_CONTENT_HEADING_RE = re.compile(
    r"^\s*(?:(?:\d+(?:\.\d+)*)|[IVXLCM]+)?\.?\s*"
    r"(acknowledg(e)?ments?|funding|conflicts? of interest|"
    r"author contributions?|credit authorship contribution statement|"
    r"data availability statement|supplementary material|appendix)\s*$",
    re.I,
)

ABSTRACT_HEADING_RE = re.compile(r"^\s*abstract\s*$", re.I)

KEYWORDS_RE = re.compile(
    r"^\s*(keywords?|key words?|index terms?)\s*[:：]\s*(.+)$",
    re.I | re.S,
)


# ---------- 基本ユーティリティ ----------
def get_attr(obj, name, default=None):
    """dict / pydantic model 両対応の取得。"""
    if obj is None:
        return default
    if isinstance(obj, dict):
        return obj.get(name, default)
    return getattr(obj, name, default)


def iter_children(node):
    children = get_attr(node, "children", None)
    if children is None:
        return []
    return list(children)


def normalize_block_type(value) -> str:
    """block_type を文字列へ統一。"""
    if value is None:
        return ""

    if isinstance(value, str):
        return value

    if isinstance(value, dict):
        for key in ("value", "name", "block_type", "type"):
            v = value.get(key)
            if isinstance(v, str):
                return v
        return ""

    if hasattr(value, "value") and isinstance(value.value, str):
        return value.value

    if hasattr(value, "name") and isinstance(value.name, str):
        return value.name

    return str(value)


def normalize_spaces(text: str) -> str:
    text = text.replace("\u00ad", "")  # soft hyphen
    text = text.replace("\xa0", " ")
    text = re.sub(r"[ \t]+", " ", text)
    text = re.sub(r"\n\s*\n+", "\n", text)
    return text.strip()


def html_to_text(html: str | None) -> str:
    """Marker の html 断片を埋め込み用テキストへ。"""
    if not html:
        return ""

    text = html
    text = re.sub(r"<\s*br\s*/?\s*>", "\n", text, flags=re.I)
    text = re.sub(r"</\s*(p|div|h\d|li|tr|ul|ol|thead|tbody|table)\s*>", "\n", text, flags=re.I)
    text = re.sub(r"</\s*(td|th)\s*>", "\t", text, flags=re.I)
    text = re.sub(r"<[^>]+>", "", text)
    text = unescape(text)
    return normalize_spaces(text)


def extract_text_from_block(block) -> str:
    """block から使える文字列を取る。"""
    html = get_attr(block, "html", None)
    text = html_to_text(html)
    if text:
        return text

    raw_text = get_attr(block, "raw_text", None)
    if isinstance(raw_text, str) and raw_text.strip():
        return normalize_spaces(raw_text)

    plain_text = get_attr(block, "text", None)
    if isinstance(plain_text, str) and plain_text.strip():
        return normalize_spaces(plain_text)

    return ""


def norm_key(text: str) -> str:
    """繰り返し検出用。数字差を吸収。"""
    text = normalize_spaces(text).lower()
    text = re.sub(r"\d+", "#", text)
    return text


def strip_numbering_from_heading(text: str) -> str:
    """'2.1 Results' のような番号を取り除いたsection名を返す。"""
    t = normalize_spaces(text)
    t = re.sub(r"^\s*(?:\d+(?:\.\d+)*|[IVXLCM]+)\.?\s+", "", t, flags=re.I)
    return t.strip()


def is_reference_heading(text: str) -> bool:
    """参考文献見出しかどうか。"""
    t = normalize_spaces(text)
    return bool(REFERENCE_HEADING_RE.match(t))


def is_non_content_heading(text: str) -> bool:
    """Acknowledgementsなど、検索対象から外したい後方セクションか。"""
    t = normalize_spaces(text)
    return bool(NON_CONTENT_HEADING_RE.match(t))


def is_abstract_section(section: str | None) -> bool:
    if not section:
        return False
    return bool(ABSTRACT_HEADING_RE.match(strip_numbering_from_heading(section)))


def extract_keywords(text: str) -> list[str]:
    """
    Keywords行を抽出する。
    cis,cis-Muconic acid のようにカンマを含む物質名があるので、
    カンマ分割はしない。セミコロンがある場合だけ分割する。
    """
    m = KEYWORDS_RE.match(text)
    if not m:
        return []

    raw = normalize_spaces(m.group(2))
    if ";" in raw:
        return [x.strip() for x in raw.split(";") if x.strip()]
    return [raw] if raw else []


def remove_leading_abstract_label(text: str) -> str:
    """'Abstract: ...' のような先頭ラベルを取り除く。"""
    return re.sub(r"^\s*abstract\s*[:：.]?\s+", "", text, flags=re.I).strip()


# ---------- Page 収集 ----------
def collect_pages(node, out_pages: list):
    """ツリーを再帰でたどって Page を集める。"""
    block_type = normalize_block_type(get_attr(node, "block_type", ""))

    if block_type == "Page":
        out_pages.append(node)
        return

    for child in iter_children(node):
        collect_pages(child, out_pages)


def get_pages(rendered_obj):
    pages = []
    collect_pages(rendered_obj, pages)
    return pages


# ---------- 不要チャンク判定 ----------
URL_RE = re.compile(r"(https?://|www\.|doi\.org/|doi:|@)", re.I)

EMAIL_RE = re.compile(
    r"\b[A-Z0-9._%+\-]+@[A-Z0-9.\-]+\.[A-Z]{2,}\b",
    re.I,
)

DOI_ONLY_RE = re.compile(
    r"^\s*(doi:?\s*)?10\.\d{4,9}/[-._;()/:A-Z0-9]+\s*$",
    re.I,
)

HEADING_COMMON_RE = re.compile(
    r"^(abstract|introduction|materials and methods|methods|results|discussion|"
    r"conclusion|conclusions|references|acknowledg(e)?ments?)$",
    re.I,
)

NUMBERED_HEADING_RE = re.compile(
    r"^\s*(\d+(\.\d+)*|[IVXLCM]+)\.?\s+[A-Z].*$"
)

SENTENCE_END_RE = re.compile(r'[.!?。！？]["”’)\]]*$')

# 括弧つき見出し・列挙っぽいもの
BRACKETED_HEADING_RE = re.compile(
    r'^\s*\(\s*(\d+|[A-Z]|[IVXLCM]+)\s*\)\s+[A-Z]'
)

# 括弧つき引用っぽいもの
PAREN_CITATION_RE = re.compile(
    r'^\s*\('
    r'\s*[A-Z][A-Za-z\'\-]+'
    r'(?:\s+et al\.?)?'
    r'(?:,\s*\d{4}[a-z]?)?'
    r'(?:\s*;\s*[A-Z][A-Za-z\'\-]+(?:\s+et al\.?)?(?:,\s*\d{4}[a-z]?)?)*'
    r'\s*\)'
)

# 括弧つき補足説明っぽいもの
PAREN_CONTINUATION_RE = re.compile(
    r'^\s*\(\s*'
    r'('
    r'see\b|cf\.\b|e\.g\.\b|i\.e\.\b|vs\.\b|n\s*=|p\s*[<=>]|'
    r'fig\.?\b|figure\b|table\b|tables\b|eq\.?\b|equation\b|'
    r'because\b|although\b|while\b|whereas\b|which\b|that\b|with\b|without\b|'
    r'for\b|to\b|from\b|in\b|on\b|at\b|by\b|as\b'
    r')',
    re.I,
)


def is_url_or_email_chunk(text: str) -> bool:
    if DOI_ONLY_RE.match(text):
        return True

    if len(text) <= 250 and (URL_RE.search(text) or EMAIL_RE.search(text)):
        return True

    return False


def is_probable_affiliation_or_journal_chunk(text: str) -> bool:
    """
    所属・雑誌名・受付日などのメタデータっぽい短文を落とす。
    """
    low = text.lower()

    if len(text) <= 260:
        if any(word in low for word in AFFILIATION_WORDS):
            return True
        if any(word in low for word in JOURNAL_WORDS):
            return True

    if len(text) <= 260 and re.search(
        r"\b(received|accepted|published|available online|corresponding author|copyright)\b",
        low,
    ):
        return True

    if len(text) <= 220 and re.search(
        r"\b(issn|vol\.?|volume|issue|pp\.?|pages?)\b",
        low,
    ):
        return True

    return False


def is_probable_author_chunk(text: str) -> bool:
    """
    著者名だけっぽい短文を落とす。
    完璧ではないので、かなり保守的。
    """
    t = text.strip()

    if len(t) > 220:
        return False

    if SENTENCE_END_RE.search(t):
        return False

    parts = [p.strip() for p in re.split(r",| and ", t) if p.strip()]
    if len(parts) < 3:
        return False

    name_like = 0
    for p in parts:
        if re.fullmatch(
            r"(?:[A-Z][a-z'\-]+|[A-Z]\.)"
            r"(?:\s+(?:[A-Z][a-z'\-]+|[A-Z]\.)){0,3}"
            r"(?:\s*\d+)?",
            p,
        ):
            name_like += 1

    if name_like >= 3 and name_like >= len(parts) - 1:
        return True

    return False


def is_probable_heading(text: str) -> bool:
    """
    見出しっぽいものを落とす。
    SectionHeaderとして拾ったものは別途sectionに保存している。
    """
    t = text.strip()

    if not t:
        return True

    if HEADING_COMMON_RE.match(t):
        return True

    if NUMBERED_HEADING_RE.match(t) and len(t) <= 120:
        return True

    if BRACKETED_HEADING_RE.match(t) and len(t) <= 120:
        return True

    if len(t) <= 100 and "\n" not in t and not SENTENCE_END_RE.search(t):
        if re.fullmatch(r"[A-Z][A-Za-z0-9 ,/\-\(\):]{0,99}", t):
            return True
        if re.fullmatch(r"[A-Z0-9 \-/:()]{2,100}", t):
            return True

    return False


def drop_repeated_short_noise(records: list[dict]) -> list[dict]:
    """
    短い繰り返し短文を header/footer 扱いで落とす。
    CaptionやTableはページ反復が意味を持つ場合があるので、text系だけに適用する。
    """
    page_sets = defaultdict(set)
    for r in records:
        if r.get("kind") != "text":
            continue
        key = norm_key(r["text"])
        if len(key) <= REPEATED_SHORT_MAX_CHARS:
            page_sets[key].add(r["page_start"])

    repeated = Counter({k: len(v) for k, v in page_sets.items()})

    out = []
    for r in records:
        if r.get("kind") != "text":
            out.append(r)
            continue

        key = norm_key(r["text"])
        if len(key) <= REPEATED_SHORT_MAX_CHARS and repeated[key] >= 2:
            continue
        out.append(r)

    return out


def filter_records(records: list[dict]) -> list[dict]:
    """
    不要レコードを落とす。
    source_typeごとに閾値を変える。
    """
    filtered = []

    for rec in records:
        text = normalize_spaces(rec["text"])

        if not text:
            continue

        source_type = rec.get("source_type", "main_text")
        min_chars = MIN_CHARS_BY_SOURCE_TYPE.get(source_type, 100)

        if len(text) < min_chars:
            continue

        # Keywords行はPaper metadataに入れるので、検索レコードからは外す。
        if extract_keywords(text):
            continue

        if is_url_or_email_chunk(text):
            continue

        # table_textでは著者名っぽい判定をしない。短い表セルが誤判定されやすいため。
        if source_type != "table_text":
            if is_probable_author_chunk(text):
                continue

            if is_probable_affiliation_or_journal_chunk(text):
                continue

            if is_probable_heading(text):
                continue

        new_rec = dict(rec)
        new_rec["text"] = text
        filtered.append(new_rec)

    filtered = drop_repeated_short_noise(filtered)
    return filtered


# ---------- キャプション種別推定 ----------
def infer_caption_source_type(text: str) -> str:
    low = text.lower().lstrip()

    if re.match(r"^(fig\.?|figure)\s*\d+", low):
        return "figure_caption"

    if re.match(r"^table\s*\d+", low):
        return "table_caption"

    return "caption"


# ---------- 収集 ----------
def add_record(
    records: list[dict],
    state: dict,
    *,
    kind: str,
    source_type: str,
    page_no: int,
    text: str,
) -> None:
    """出現順を維持するため raw_order を付けて追加する。"""
    records.append(
        {
            "kind": kind,
            "source_type": source_type,
            "section": state.get("current_section"),
            "page_start": page_no,
            "page_end": page_no,
            "raw_order": state["raw_order"],
            "text": normalize_spaces(text),
        }
    )
    state["raw_order"] += 1


def walk_blocks(block, page_no: int, records: list[dict], state: dict) -> None:
    """
    深さ優先でたどる。
    参考文献見出しを見つけたら、それ以降は収集しない。
    """
    if state["in_references"]:
        return

    if state["in_non_content_section"]:
        # Referencesより前でも、Acknowledgements/Funding以降は検索対象外にする。
        # ただし、新しい本文系sectionが始まる可能性は低いので、そのまま打ち切り扱い。
        return

    block_type = normalize_block_type(get_attr(block, "block_type", ""))
    text = extract_text_from_block(block)

    # References / 後方メタセクションの検出
    if text and is_reference_heading(text):
        state["in_references"] = True
        return

    if text and is_non_content_heading(text):
        state["in_non_content_section"] = True
        return

    # Title
    if block_type in TITLE_TYPES:
        if text:
            state["title_candidates"].append(text)
        return

    # Section heading
    if block_type in SECTION_TYPES:
        if text:
            section = strip_numbering_from_heading(text)
            if is_reference_heading(section):
                state["in_references"] = True
                return
            if is_non_content_heading(section):
                state["in_non_content_section"] = True
                return
            state["current_section"] = section
        return

    # Table
    if block_type in TABLE_TYPES:
        if text:
            add_record(
                records,
                state,
                kind="table",
                source_type="table_text",
                page_no=page_no,
                text=text,
            )
        return

    # Caption
    if block_type in CAPTION_TYPES:
        if text:
            add_record(
                records,
                state,
                kind="caption",
                source_type=infer_caption_source_type(text),
                page_no=page_no,
                text=text,
            )
        return

    # Body text
    if block_type in BODY_TYPES:
        if text:
            kws = extract_keywords(text)
            if kws:
                state["keywords"].extend(kws)
                return

            # "Abstract: ..." 形式に対応
            source_type = "abstract" if is_abstract_section(state.get("current_section")) else "main_text"
            if re.match(r"^\s*abstract\s*[:：.]\s+", text, flags=re.I):
                source_type = "abstract"
                text = remove_leading_abstract_label(text)

            add_record(
                records,
                state,
                kind="text",
                source_type=source_type,
                page_no=page_no,
                text=text,
            )
        return

    for child in iter_children(block):
        walk_blocks(child, page_no, records, state)


# ---------- 段落結合 ----------
HYPHENS = ("-", "‐", "-", "‒", "–", "—")


def starts_like_continuation(text: str) -> bool:
    """
    次のチャンクが段落の続きっぽいか。
    括弧始まりも、中身を見て判定する。
    """
    s = text.lstrip()
    if not s:
        return False

    if BRACKETED_HEADING_RE.match(s):
        return False

    if PAREN_CITATION_RE.match(s):
        return True

    if PAREN_CONTINUATION_RE.match(s):
        return True

    s2 = re.sub(r'^[\(\[\{"\'“‘]+', "", s)
    if not s2:
        return False

    first = s2[0]

    if first.islower() or first.isdigit():
        return True

    if first in ",.;:%)]}":
        return True

    m = re.match(r"[A-Za-z]+", s2)
    if m:
        word = m.group(0).lower()
        if word in CONTINUATION_WORDS:
            return True

    return False


def should_merge(prev: dict, cur: dict) -> bool:
    """
    前が文として終わっておらず、次が続きっぽいときだけ結合する。
    text同士、かつ同一source_type/sectionのときだけ結合する。
    """
    if prev["kind"] != "text" or cur["kind"] != "text":
        return False

    if prev.get("source_type") != cur.get("source_type"):
        return False

    if prev.get("section") != cur.get("section"):
        return False

    prev_text = prev["text"].rstrip()
    cur_text = cur["text"].lstrip()

    if not prev_text or not cur_text:
        return False

    if prev_text.endswith(HYPHENS):
        return True

    if SENTENCE_END_RE.search(prev_text):
        return False

    if re.search(r'[:：]["”’)\]]*$', prev_text):
        return False

    return starts_like_continuation(cur_text)


def merge_text_records(records: list[dict]) -> list[dict]:
    """
    本文/Abstractだけ慎重に結合する。
    Caption/Tableは結合しない。
    """
    if not records:
        return []

    records = sorted(records, key=lambda r: r["raw_order"])
    merged = [dict(records[0])]

    for cur in records[1:]:
        prev = merged[-1]

        if should_merge(prev, cur):
            prev_text = prev["text"].rstrip()
            cur_text = cur["text"].lstrip()

            if prev_text.endswith(HYPHENS):
                new_text = prev_text[:-1] + cur_text
            else:
                new_text = prev_text + " " + cur_text

            prev["text"] = normalize_spaces(new_text)
            prev["page_end"] = cur["page_end"]
        else:
            merged.append(dict(cur))

    return merged


# ---------- Paper metadata ----------
def choose_title(title_candidates: list[str], records: list[dict]) -> str:
    """
    Title blockが取れたらそれを優先。
    取れない場合は空文字にする。
    無理な推定は誤爆しやすいので避ける。
    """
    clean = []
    for t in title_candidates:
        t = normalize_spaces(t)
        if not t:
            continue
        if is_probable_author_chunk(t):
            continue
        if is_probable_affiliation_or_journal_chunk(t):
            continue
        if len(t) < 8:
            continue
        clean.append(t)

    if clean:
        # 論文タイトルは最初のTitle候補であることが多い。
        return clean[0]

    return ""


def build_paper_metadata(
    pdf_path: str,
    title_candidates: list[str],
    records: list[dict],
    keywords: list[str],
) -> dict:
    abstract_text = " ".join(
        r["text"] for r in records
        if r.get("source_type") == "abstract"
    ).strip()

    # 重複を除きつつ順序を維持
    seen = set()
    uniq_keywords = []
    for kw in keywords:
        k = normalize_spaces(kw)
        if not k:
            continue
        key = k.lower()
        if key not in seen:
            seen.add(key)
            uniq_keywords.append(k)

    return {
        "source_pdf": str(Path(pdf_path)),
        "title": choose_title(title_candidates, records),
        "abstract": abstract_text,
        "keywords": uniq_keywords,
    }


# ---------- 出力 ----------
def reindex_records(records: list[dict]) -> list[dict]:
    records = sorted(records, key=lambda r: r["raw_order"])
    out = []
    for i, rec in enumerate(records):
        new_rec = dict(rec)
        new_rec["order"] = i
        new_rec.pop("raw_order", None)
        out.append(new_rec)
    return out


def export_outputs(
    *,
    paper: dict,
    records: list[dict],
    pdf_path: str,
    out_json: str,
    out_jsonl: str,
) -> None:
    output_obj = {
        "source_pdf": str(Path(pdf_path)),
        "paper": paper,
        "record_count": len(records),
        "counts_by_source_type": dict(Counter(r["source_type"] for r in records)),
        "records": records,
    }

    with open(out_json, "w", encoding="utf-8") as f:
        json.dump(output_obj, f, ensure_ascii=False, indent=2)

    # JSONLはrecordsのみ。
    # Paper metadataは各行に必要最小限だけ入れておく。
    with open(out_jsonl, "w", encoding="utf-8") as f:
        for rec in records:
            row = {
                "paper_title": paper.get("title", ""),
                "paper_keywords": paper.get("keywords", []),
                **rec,
            }
            f.write(json.dumps(row, ensure_ascii=False) + "\n")


# ---------- 本体 ----------
def marker_pdf_to_graphrag_json(
    pdf_path: str,
    out_json: str = "marker_graphrag_ready.json",
    out_jsonl: str = "marker_graphrag_ready.jsonl",
) -> list[dict]:
    config = {
        "output_format": "json",
    }
    config_parser = ConfigParser(config)

    converter = PdfConverter(
        config=config_parser.generate_config_dict(),
        artifact_dict=create_model_dict(),
        processor_list=config_parser.get_processors(),
        renderer=config_parser.get_renderer(),
        llm_service=config_parser.get_llm_service(),
    )

    rendered = converter(pdf_path)
    pages = get_pages(rendered)

    if not pages:
        root_type = normalize_block_type(get_attr(rendered, "block_type", ""))
        raise ValueError(f"Page が見つかりませんでした。root block_type={root_type!r}")

    records: list[dict] = []
    state = {
        "in_references": False,
        "in_non_content_section": False,
        "current_section": None,
        "title_candidates": [],
        "keywords": [],
        "raw_order": 0,
    }

    for page_index, page in enumerate(pages, start=1):
        for child in iter_children(page):
            walk_blocks(child, page_index, records, state)

    records = filter_records(records)
    records = merge_text_records(records)
    records = reindex_records(records)

    paper = build_paper_metadata(
        pdf_path=pdf_path,
        title_candidates=state["title_candidates"],
        records=records,
        keywords=state["keywords"],
    )

    export_outputs(
        paper=paper,
        records=records,
        pdf_path=pdf_path,
        out_json=out_json,
        out_jsonl=out_jsonl,
    )

    return records


def process_all_pdfs(
    input_dir: str,
    output_dir: str,
    recursive: bool = True,
) -> None:
    """
    input_dir 内のPDFをまとめて処理する。
    出力は output_dir 側に、元PDFと同じファイル名で .json / .jsonl を保存する。
    サブフォルダがある場合は、その構造も維持する。
    """
    in_root = Path(input_dir)
    out_root = Path(output_dir)

    if not in_root.exists():
        raise FileNotFoundError(f"入力フォルダが見つかりません: {in_root}")

    pdf_paths = sorted(in_root.rglob("*.pdf") if recursive else in_root.glob("*.pdf"))

    if not pdf_paths:
        raise FileNotFoundError(f"PDF が見つかりませんでした: {in_root}")

    for pdf_path in pdf_paths:
        rel_path = pdf_path.relative_to(in_root)

        out_dir = out_root / rel_path.parent
        out_dir.mkdir(parents=True, exist_ok=True)

        out_json = out_dir / f"{pdf_path.stem}.json"
        out_jsonl = out_dir / f"{pdf_path.stem}.jsonl"

        records = marker_pdf_to_graphrag_json(
            pdf_path=str(pdf_path),
            out_json=str(out_json),
            out_jsonl=str(out_jsonl),
        )

        counts = Counter(r["source_type"] for r in records)
        print(
            f"{rel_path}: "
            f"main_text={counts.get('main_text', 0)}, "
            f"abstract={counts.get('abstract', 0)}, "
            f"figure_caption={counts.get('figure_caption', 0)}, "
            f"table_caption={counts.get('table_caption', 0)}, "
            f"table_text={counts.get('table_text', 0)}, "
            f"caption={counts.get('caption', 0)}"
        )


if __name__ == "__main__":
    process_all_pdfs(
        input_dir="PDFs",
        output_dir="PDFs_json",
        recursive=True,
    )
