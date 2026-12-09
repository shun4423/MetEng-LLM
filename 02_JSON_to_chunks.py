from __future__ import annotations


import csv
import gzip
import hashlib
import json
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ProcessPoolExecutor, as_completed
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


# =============================================================================
# 02 v5: JSON -> resumable compound candidate extraction -> PubChem/ChEBI-
#        resolved compound dictionary -> paper-local abbreviations -> chunks + tags
# =============================================================================
# 目的:
# - PDF抽出済みJSONを読む
# - PDF本文から化合物候補語を抽出する
# - PubChem/ChEBIで名前解決する
# - PubChem CID / InChIKey / SMILES が取れる具体的化合物だけ採用する
# - amino acid などの総称語は除外する
# - 同義語は canonical/preferred name に統合してアノテーションする
# - 論文内で定義された略語は paper-local alias として、その論文内だけで使う
# - チャンク化時に compound_mentions と candidate_aspects を付与する
# - 最終出力は Config/Chunks/all_chunks.jsonl
#
# 実行:
#   python 02_JSON_to_chunks.py
#
# 主な出力ファイル:
# - Config/Compounds/compound_candidate_inventory.json
#     候補抽出の内部保存用。candidate_keyごとの集計済み候補語を保持する。
#     既存ファイルがあれば、次回はここに未処理JSON分だけ追記する。
# - Config/Compounds/compound_candidate_extraction_manifest.json
#     どのJSONファイルから候補抽出済みかを記録するresume用台帳。
#     JSONのサイズ・更新時刻が同じなら抽出済みとしてスキップする。
# - Config/Compounds/compound_candidates_from_text.csv
#     候補語レビュー用CSV。candidate_inventory.jsonから毎回書き出す。
# - Config/Compounds/compound_candidates_resolved.csv
#     PubChem/ChEBI名前解決結果のCSV。1000件ごとに途中保存する。
# - Config/Compounds/pubchem_lookup_cache.json
#     PubChem問い合わせキャッシュ。1000件ごとに途中保存する。
# - Config/Compounds/compound_dictionary_auto.json
#     Neo4jに入れる化合物辞書本体。accepted化合物をcanonical/preferred nameへ統合する。
# - Config/Compounds/compound_dictionary_auto_review.csv
#     人間確認用の化合物辞書CSV。aliasやID確認に使う。
# - Config/Compounds/paper_local_abbreviations.json
#     論文内だけで有効な略語辞書。global aliasには混ぜない。
# - Config/Chunks/all_chunks.jsonl
#     最終チャンク出力。compound/aspectタグ付き。
# - Config/Chunks/chunk_manifest.json
#     チャンク生成の概要・件数ログ。
#
# 並列化:
# - チャンク化＋アノテーションはファイル単位で並列処理できます。
# - CHUNK_WORKERS 環境変数でワーカー数を指定できます。
#   例: CHUNK_WORKERS=16 python 02_JSON_to_chunks.py
# - PubChem/ChEBI問い合わせは外部API・cache競合のため並列化していません。
#
# 注意:
# - 初回は PubChem/ChEBI への問い合わせが多くなります。
# - PubChem cache と ChEBI index を使うため、2回目以降は速くなります。
# - 以前の compound_candidates_from_text.csv だけが存在する場合は、
#   BOOTSTRAP_CANDIDATE_RESUME_FROM_EXISTING_CSV=True により、
#   現在のJSON群は抽出済みとみなしてresume台帳を初期化します。
#   そのCSV作成後にJSONを追加済みの場合は、この値をFalseにして全抽出し直してください。
# =============================================================================




# =============================================================================
# VSCode実行用 設定
# =============================================================================
os.chdir(Path(__file__).resolve().parent)


INPUT_JSON_DIR = "PDFs_json"


CONFIG_DIR = "Config"
COMPOUND_DIR = "Config/Compounds"
CHUNKS_DIR = "Config/Chunks"


PAPER_METADATA_JSONL = "Config/paper_metadata.jsonl"


# 人間が管理する seed。任意。存在すれば、候補抽出とは別に必ず解決対象に入れる。
COMPOUND_SEED_JSON = "Config/Compounds/compound_seed_terms.json"


# 自動更新される辞書
COMPOUND_DICTIONARY_JSON = "Config/Compounds/compound_dictionary_auto.json"
COMPOUND_REVIEW_CSV = "Config/Compounds/compound_dictionary_auto_review.csv"


# 候補語と解決結果のレビュー用ファイル
COMPOUND_CANDIDATE_INVENTORY_JSON = "Config/Compounds/compound_candidate_inventory.json"
COMPOUND_CANDIDATE_EXTRACTION_MANIFEST_JSON = "Config/Compounds/compound_candidate_extraction_manifest.json"
COMPOUND_CANDIDATES_CSV = "Config/Compounds/compound_candidates_from_text.csv"
COMPOUND_RESOLUTION_CSV = "Config/Compounds/compound_candidates_resolved.csv"
LOCAL_ABBREVIATIONS_JSON = "Config/Compounds/paper_local_abbreviations.json"


# PubChem cache
PUBCHEM_CACHE_JSON = "Config/Compounds/pubchem_lookup_cache.json"


# ChEBI cache
CHEBI_CACHE_DIR = "Config/Compounds/ChEBI"
CHEBI_OBO_GZ = "Config/Compounds/ChEBI/chebi.obo.gz"
CHEBI_INDEX_JSON = "Config/Compounds/ChEBI/chebi_index.json"
CHEBI_OBO_URL = "https://purl.obolibrary.org/obo/chebi.obo"


OUTPUT_CHUNKS_JSONL = "Config/Chunks/all_chunks.jsonl"
OUTPUT_CHUNK_MANIFEST_JSON = "Config/Chunks/chunk_manifest.json"
OUTPUT_COMPOUND_MANIFEST_JSON = "Config/Compounds/compound_dictionary_manifest.json"


RECURSIVE = True


# PubChem
USE_PUBCHEM = True
PUBCHEM_SLEEP_SEC = 0.25
FORCE_REFRESH_PUBCHEM = False


# ChEBI
USE_CHEBI = True
FORCE_REFRESH_CHEBI = False

# paper_local_abbreviations.json に登録済みの論文は abbreviation 再検出をスキップする。
# True にすると既存登録を無視して再検出する。
FORCE_REDETECT_LOCAL_ABBREVIATIONS = False


# 候補抽出・解決
MIN_CANDIDATE_COUNT_TO_RESOLVE = 1
MAX_CANDIDATES_TO_RESOLVE: int | None = None  # Noneなら上限なし。例: 20000 で上位2万件だけ解決。
MAX_EXAMPLES_PER_CANDIDATE = 3
RESOLVE_CHECKPOINT_EVERY = 1000
BOOTSTRAP_CANDIDATE_RESUME_FROM_EXISTING_CSV = True


# PubChem/ChEBI synonym数
MAX_PUBCHEM_SYNONYMS = 120
MAX_CHEBI_SYNONYMS = 120
MAX_ALIASES_TO_KEEP = 180


# チャンク設定
WINDOW_SENTENCES = 3
PREV_CONTEXT_SENTENCES = 1
MIN_CHARS = 40


# 表は文分割せず、文字数で分割
TABLE_MAX_CHARS = 1800
TABLE_OVERLAP_LINES = 1


TEXT_SOURCE_TYPES = {
    "main_text",
    "abstract",
    "figure_caption",
    "table_caption",
    "caption",
}


TABLE_SOURCE_TYPES = {
    "table_text",
}


# 候補抽出の並列化
# 0なら自動設定。環境変数 CANDIDATE_WORKERS があれば優先。
# PubChem/ChEBI問い合わせは外部API・cache競合を避けるため、この設定では並列化しない。
PARALLEL_CANDIDATE_EXTRACTION = True
CANDIDATE_WORKERS = int(os.getenv("CANDIDATE_WORKERS", "0"))
MAX_AUTO_CANDIDATE_WORKERS = 8
CANDIDATE_PROGRESS_EVERY = 50


# チャンク化＋アノテーションの並列化
# 0なら自動設定。環境変数 CHUNK_WORKERS があれば優先。
PARALLEL_CHUNKING = True
CHUNK_WORKERS = int(os.getenv("CHUNK_WORKERS", "0"))
MAX_AUTO_CHUNK_WORKERS = 8
CHUNK_PROGRESS_EVERY = 10




# =============================================================================
# 10項目: 検索補助ラベル
# =============================================================================
ASPECT_RULES: list[dict[str, Any]] = [
    {
        "aspect_id": "overexpression_of_key_genes",
        "name": "Overexpression of Key Genes",
        "patterns": [
            r"\boverexpress(?:ed|ion)?\b",
            r"\bupregulat(?:ed|ion)\b",
            r"\bincreased expression\b",
            r"\bplasmid expression\b",
            r"\bexpress(?:ed|ion) of\b",
            r"\bintroduced .* gene\b",
        ],
    },
    {
        "aspect_id": "gene_deletion",
        "name": "Gene Deletion",
        "patterns": [
            r"\bdelet(?:e|ed|ion)\b",
            r"\bknockout\b",
            r"\bknock[- ]?out\b",
            r"\bdisrupt(?:ed|ion)\b",
            r"\binactivat(?:ed|ion)\b",
            r"\bdeleted strain\b",
            r"\bΔ[A-Za-z0-9_\-]+\b",
            r"\bdelta [A-Za-z0-9_\-]+\b",
        ],
    },
    {
        "aspect_id": "precursor_supply_pathway_optimization",
        "name": "Precursor Supply Pathway Optimization",
        "patterns": [
            r"\bprecursor\b",
            r"\bprecursor supply\b",
            r"\bshikimate pathway\b",
            r"\bglycolysis\b",
            r"\bTCA\b",
            r"\btricarboxylic acid\b",
            r"\bacetyl[- ]?CoA\b",
            r"\bpyruvate\b",
            r"\boxaloacetate\b",
            r"\bPEP\b",
            r"\bphosphoenolpyruvate\b",
            r"\bE4P\b",
            r"\berythrose[- ]?4[- ]?phosphate\b",
            r"\bflux .* precursor\b",
        ],
    },
    {
        "aspect_id": "cofactor_balancing",
        "name": "Cofactor Balancing",
        "patterns": [
            r"\bcofactor\b",
            r"\bNADH\b",
            r"\bNADPH\b",
            r"\bNAD\+\b",
            r"\bNADP\+\b",
            r"\bFAD\b",
            r"\bredox\b",
            r"\btranshydrogenase\b",
            r"\bcofactor regeneration\b",
            r"\bROS\b",
            r"\breactive oxygen species\b",
            r"\boxidoreductase\b",
            r"\bP450\b",
        ],
    },
    {
        "aspect_id": "transporter_engineering",
        "name": "Transporter Engineering",
        "patterns": [
            r"\btransport(?:er|ers)?\b",
            r"\befflux\b",
            r"\befflux pump\b",
            r"\bexport(?:er|ed|s)?\b",
            r"\buptake\b",
            r"\bmembrane protein\b",
            r"\bsecretion\b",
            r"\bpermease\b",
        ],
    },
    {
        "aspect_id": "promoter_rbs_optimization",
        "name": "Promoter / RBS Optimization",
        "patterns": [
            r"\bpromoter\b",
            r"\bRBS\b",
            r"\bribosome binding site\b",
            r"\bexpression level\b",
            r"\bsynthetic promoter\b",
            r"\binducible promoter\b",
            r"\bconstitutive promoter\b",
            r"\b5['′]-UTR\b",
            r"\bterminator\b",
        ],
    },
    {
        "aspect_id": "fermentation_parameter_optimization",
        "name": "Fermentation Parameter Optimization",
        "patterns": [
            r"\bfermentation\b",
            r"\bfed[- ]?batch\b",
            r"\bbatch culture\b",
            r"\bpH\b",
            r"\btemperature\b",
            r"\bdissolved oxygen\b",
            r"\bDO\b",
            r"\baeration\b",
            r"\bagitation\b",
            r"\bfeeding strategy\b",
            r"\bmedium\b",
            r"\bnitrogen\b",
            r"\bglucose concentration\b",
            r"\bsubstrate feeding\b",
            r"\bculture condition",
        ],
    },
    {
        "aspect_id": "metabolic_flux_analysis_modeling",
        "name": "Metabolic Flux Analysis & Modeling",
        "patterns": [
            r"\bflux\b",
            r"\bmetabolic flux\b",
            r"\b13C[- ]?MFA\b",
            r"\bMFA\b",
            r"\bFBA\b",
            r"\bflux balance analysis\b",
            r"\bmodel(?:ing|ling)?\b",
            r"\bsimulation\b",
            r"\bconstraint[- ]?based\b",
            r"\bgenome[- ]?scale model\b",
            r"\bin silico\b",
        ],
    },
    {
        "aspect_id": "heterologous_expression_system",
        "name": "Heterologous Expression System",
        "patterns": [
            r"\bheterologous\b",
            r"\bexogenous\b",
            r"\bfrom [A-Z][A-Za-z0-9_\-\.]+",
            r"\bderived from\b",
            r"\bintroduced .* from\b",
            r"\bforeign gene\b",
            r"\bcodon optim",
            r"\boperon\b",
            r"\baccessory protein\b",
        ],
    },
    {
        "aspect_id": "byproduct_reduction_pathway_control",
        "name": "Byproduct Reduction / Pathway Control",
        "patterns": [
            r"\bby[- ]?product\b",
            r"\bside product\b",
            r"\bcompeting pathway\b",
            r"\breduced accumulation\b",
            r"\baccumulation of .* was reduced\b",
            r"\blactate\b",
            r"\bacetate\b",
            r"\bsuccinate\b",
            r"\bformate\b",
            r"\bcarbon loss\b",
            r"\bpathway control\b",
            r"\bbranch pathway\b",
        ],
    },
]




# =============================================================================
# 基本ユーティリティ
# =============================================================================
def now_utc_iso() -> str:
    return datetime.now(timezone.utc).isoformat()




def normalize_spaces(text: Any) -> str:
    text = str(text).replace("\u00ad", "")
    text = text.replace("\u200b", "")
    text = text.replace("\xa0", " ")
    text = text.replace("−", "-")
    text = text.replace("‐", "-")
    text = text.replace("‒", "-")
    text = text.replace("–", "-")
    text = text.replace("—", "-")
    text = re.sub(r"[ \t\r\n]+", " ", text)
    return text.strip()




def stable_id(*parts: str, length: int = 16) -> str:
    raw = "||".join(str(p) for p in parts)
    return hashlib.sha1(raw.encode("utf-8")).hexdigest()[:length]




def normalize_lookup_key(text: str) -> str:
    text = normalize_spaces(text).lower()
    text = re.sub(r"[^a-z0-9α-ω]+", "", text)
    return text




def source_pdf_from_any(value: Any, fallback_stem: str) -> str:
    if not value:
        return fallback_stem
    return Path(str(value)).stem




def make_fallback_paper_id(source_pdf: str, title: str = "") -> str:
    base = title.strip() or source_pdf
    return "paper_" + stable_id(base, source_pdf, length=16)




def read_json(path: str | Path) -> Any:
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)




def write_json_atomic(path: str | Path, obj: Any) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=2)
    tmp_path.replace(path)




def read_jsonl(path: str | Path):
    path = Path(path)
    if not path.exists():
        return
    with open(path, "r", encoding="utf-8") as f:
        for line_no, line in enumerate(f, start=1):
            line = line.strip()
            if not line:
                continue
            try:
                row = json.loads(line)
            except json.JSONDecodeError as e:
                raise ValueError(f"JSONL parse error: {path} line {line_no}: {e}") from e
            if isinstance(row, dict):
                yield row




def write_jsonl_atomic(path: str | Path, rows: list[dict[str, Any]]) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    with open(tmp_path, "w", encoding="utf-8") as f:
        for row in rows:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")
    tmp_path.replace(path)




def unique_keep_order(values: list[str]) -> list[str]:
    seen = set()
    out = []
    for v in values:
        if not isinstance(v, str):
            continue
        v = normalize_spaces(v)
        if not v:
            continue
        key = v.lower()
        if key in seen:
            continue
        seen.add(key)
        out.append(v)
    return out




def get_json_paths(input_dir: str, recursive: bool = True) -> list[Path]:
    root = Path(input_dir)
    if not root.exists():
        raise FileNotFoundError(f"入力JSONフォルダが見つかりません: {root}")
    paths = sorted(root.rglob("*.json") if recursive else root.glob("*.json"))
    paths = [
        p for p in paths
        if not p.name.endswith("_chunks.json")
        and "chunks" not in [part.lower() for part in p.parts]
    ]
    if not paths:
        raise FileNotFoundError(f"JSONが見つかりませんでした: {root}")
    return paths




def load_paper_metadata() -> dict[str, dict[str, Any]]:
    path = Path(PAPER_METADATA_JSONL)
    if not path.exists():
        print(f"[warning] paper metadata not found: {path}")
        return {}
    rows = {}
    for row in read_jsonl(path):
        source_pdf = row.get("source_pdf")
        if source_pdf:
            rows[str(source_pdf)] = row
    return rows




# =============================================================================
# Seed terms
# =============================================================================
def normalize_chebi_id(value: Any) -> str | None:
    if value is None:
        return None
    s = normalize_spaces(value)
    if not s:
        return None
    if re.fullmatch(r"\d+", s):
        return f"CHEBI:{s}"
    m = re.search(r"CHEBI:\d+", s, flags=re.I)
    if m:
        return m.group(0).upper()
    return s




def load_seed_terms_optional() -> list[dict[str, Any]]:
    path = Path(COMPOUND_SEED_JSON)
    if not path.exists():
        print(f"[info] seed file not found. Continue without seed: {path}")
        return []


    data = read_json(path)
    if not isinstance(data, list):
        raise ValueError(f"seed JSONはlist形式にしてください: {path}")


    rows = []
    for item in data:
        if not isinstance(item, dict):
            continue
        if item.get("enabled") is False:
            continue


        query = normalize_spaces(item.get("query", ""))
        canonical_name = normalize_spaces(item.get("canonical_name", "")) or query
        aliases_manual = item.get("aliases_manual", [])
        if isinstance(aliases_manual, str):
            aliases_manual = [aliases_manual]
        if not isinstance(aliases_manual, list):
            aliases_manual = []


        pubchem_cid = item.get("pubchem_cid")
        chebi_id = normalize_chebi_id(item.get("chebi_id"))


        if not query and not pubchem_cid and not chebi_id:
            continue


        rows.append(
            {
                "query": query,
                "pubchem_cid": pubchem_cid,
                "chebi_id": chebi_id,
                "canonical_name": canonical_name,
                "aliases_manual": unique_keep_order([str(x) for x in aliases_manual]),
                "note": item.get("note", ""),
            }
        )
    return rows




# =============================================================================
# PubChem
# =============================================================================
PUGREST_BASE = "https://pubchem.ncbi.nlm.nih.gov/rest/pug"




def load_pubchem_cache() -> dict[str, Any]:
    path = Path(PUBCHEM_CACHE_JSON)
    if not path.exists():
        return {}
    try:
        data = read_json(path)
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}




def save_pubchem_cache(cache: dict[str, Any]) -> None:
    write_json_atomic(PUBCHEM_CACHE_JSON, cache)




def pug_get_json(url: str) -> dict[str, Any] | None:
    try:
        req = urllib.request.Request(
            url,
            headers={"User-Agent": "bio-potential-graphrag/1.0"},
        )
        with urllib.request.urlopen(req, timeout=60) as response:
            return json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        if e.code in {400, 404}:
            return None
        print(f"[warning] PubChem HTTPError {e.code}: {url}")
        return None
    except Exception as e:
        print(f"[warning] PubChem request failed: {e}: {url}")
        return None




def pubchem_lookup_cid_by_name(name: str, cache: dict[str, Any]) -> int | None:
    name = normalize_spaces(name)
    key = f"name_to_cid::{name.lower()}"
    if not FORCE_REFRESH_PUBCHEM and key in cache:
        value = cache[key]
        return int(value) if value else None


    encoded = urllib.parse.quote(name, safe="")
    url = f"{PUGREST_BASE}/compound/name/{encoded}/cids/JSON"
    data = pug_get_json(url)
    time.sleep(PUBCHEM_SLEEP_SEC)


    cid = None
    if data:
        try:
            cids = data["IdentifierList"]["CID"]
            if cids:
                cid = int(cids[0])
        except Exception:
            cid = None


    cache[key] = cid
    return cid




def pubchem_get_properties(cid: int, cache: dict[str, Any]) -> dict[str, Any]:
    key = f"properties::{cid}"
    if not FORCE_REFRESH_PUBCHEM and key in cache:
        return cache[key]


    props = [
        "MolecularFormula",
        "MolecularWeight",
        "CanonicalSMILES",
        "IsomericSMILES",
        "InChIKey",
        "IUPACName",
    ]
    url = f"{PUGREST_BASE}/compound/cid/{cid}/property/{','.join(props)}/JSON"
    data = pug_get_json(url)
    time.sleep(PUBCHEM_SLEEP_SEC)


    out = {}
    if data:
        try:
            out = data["PropertyTable"]["Properties"][0]
        except Exception:
            out = {}


    cache[key] = out
    return out




def pubchem_get_synonyms(cid: int, cache: dict[str, Any]) -> list[str]:
    key = f"synonyms::{cid}"
    if not FORCE_REFRESH_PUBCHEM and key in cache:
        return cache[key]


    url = f"{PUGREST_BASE}/compound/cid/{cid}/synonyms/JSON"
    data = pug_get_json(url)
    time.sleep(PUBCHEM_SLEEP_SEC)


    synonyms = []
    if data:
        try:
            synonyms = data["InformationList"]["Information"][0].get("Synonym", [])
        except Exception:
            synonyms = []


    synonyms = [normalize_spaces(x) for x in synonyms if isinstance(x, str)]
    cache[key] = synonyms[:500]
    return cache[key]




# =============================================================================
# ChEBI OBO download + parse
# =============================================================================
def download_file(url: str, output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = output_path.with_suffix(output_path.suffix + ".tmp")
    print(f"[download] {url}")
    print(f"[download] -> {output_path}")
    req = urllib.request.Request(url, headers={"User-Agent": "bio-potential-graphrag/1.0"})
    with urllib.request.urlopen(req, timeout=180) as response:
        with open(tmp_path, "wb") as f:
            while True:
                chunk = response.read(1024 * 1024)
                if not chunk:
                    break
                f.write(chunk)
    tmp_path.replace(output_path)




def ensure_chebi_obo() -> Path:
    path = Path(CHEBI_OBO_GZ)
    if path.exists() and not FORCE_REFRESH_CHEBI:
        return path
    raw_path = path.with_suffix("")
    download_file(CHEBI_OBO_URL, raw_path)
    with open(raw_path, "rb") as src, gzip.open(path, "wb") as dst:
        dst.write(src.read())
    raw_path.unlink(missing_ok=True)
    return path




def parse_obo_synonym_line(line: str) -> str | None:
    m = re.match(r'^synonym:\s+"(.+?)"', line)
    if m:
        return normalize_spaces(m.group(1))
    return None




def parse_obo_xref_line(line: str) -> tuple[str, str] | None:
    m = re.match(r"^xref:\s+([^:\s]+):([^\s]+)", line)
    if m:
        return m.group(1), m.group(2)
    return None




def build_chebi_index_from_obo() -> dict[str, Any]:
    obo_path = ensure_chebi_obo()
    print(f"[ChEBI] parse OBO: {obo_path}")


    terms: dict[str, dict[str, Any]] = {}
    name_to_ids: dict[str, list[str]] = {}
    pubchem_to_ids: dict[str, list[str]] = {}
    current: dict[str, Any] | None = None


    def commit(term: dict[str, Any] | None) -> None:
        if not term:
            return
        chebi_id = term.get("chebi_id")
        name = term.get("name")
        if not chebi_id or not name:
            return


        aliases = unique_keep_order([name] + term.get("synonyms", []))
        term["aliases"] = aliases
        terms[chebi_id] = term


        for alias in aliases:
            key = normalize_lookup_key(alias)
            if key:
                name_to_ids.setdefault(key, []).append(chebi_id)


        for pcid in term.get("pubchem_cids", []):
            pubchem_to_ids.setdefault(str(pcid), []).append(chebi_id)


    with gzip.open(obo_path, "rt", encoding="utf-8", errors="replace") as f:
        for line in f:
            line = line.rstrip("\n")
            if line == "[Term]":
                commit(current)
                current = {
                    "chebi_id": None,
                    "name": "",
                    "synonyms": [],
                    "pubchem_cids": [],
                    "xref_raw": [],
                    "is_obsolete": False,
                }
                continue


            if current is None:
                continue


            if line.startswith("id: CHEBI:"):
                current["chebi_id"] = line.replace("id:", "").strip()
            elif line.startswith("name:"):
                current["name"] = normalize_spaces(line.replace("name:", "", 1))
            elif line.startswith("is_obsolete: true"):
                current["is_obsolete"] = True
            elif line.startswith("synonym:"):
                syn = parse_obo_synonym_line(line)
                if syn:
                    current["synonyms"].append(syn)
            elif line.startswith("xref:"):
                xref = parse_obo_xref_line(line)
                current["xref_raw"].append(line.replace("xref:", "", 1).strip())
                if xref:
                    db, value = xref
                    if "pubchem" in db.lower() and re.fullmatch(r"\d+", value):
                        current["pubchem_cids"].append(int(value))


        commit(current)


    # obsolete term は name_to_ids から候補に出さない。
    active_terms = {k: v for k, v in terms.items() if not v.get("is_obsolete")}
    name_to_ids2: dict[str, list[str]] = {}
    pubchem_to_ids2: dict[str, list[str]] = {}


    for chebi_id, term in active_terms.items():
        for alias in term.get("aliases", []):
            key = normalize_lookup_key(alias)
            if key:
                name_to_ids2.setdefault(key, []).append(chebi_id)
        for pcid in term.get("pubchem_cids", []):
            pubchem_to_ids2.setdefault(str(pcid), []).append(chebi_id)


    index = {
        "terms": active_terms,
        "name_to_ids": {k: unique_keep_order(v) for k, v in name_to_ids2.items()},
        "pubchem_to_ids": {k: unique_keep_order(v) for k, v in pubchem_to_ids2.items()},
        "source": CHEBI_OBO_URL,
        "built_at": now_utc_iso(),
    }
    write_json_atomic(CHEBI_INDEX_JSON, index)
    return index




def load_chebi_index() -> dict[str, Any]:
    path = Path(CHEBI_INDEX_JSON)
    if path.exists() and not FORCE_REFRESH_CHEBI:
        try:
            data = read_json(path)
            if isinstance(data, dict) and data.get("terms"):
                return data
        except Exception:
            pass
    return build_chebi_index_from_obo()




def chebi_find_by_id(chebi_id: str, index: dict[str, Any]) -> dict[str, Any] | None:
    chebi_id = normalize_chebi_id(chebi_id) or ""
    return index.get("terms", {}).get(chebi_id)




def chebi_find_by_name(name: str, index: dict[str, Any]) -> dict[str, Any] | None:
    key = normalize_lookup_key(name)
    ids = index.get("name_to_ids", {}).get(key, [])
    if not ids:
        return None
    return index.get("terms", {}).get(ids[0])




def chebi_find_by_pubchem_cid(cid: int | str | None, index: dict[str, Any]) -> dict[str, Any] | None:
    if not cid:
        return None
    ids = index.get("pubchem_to_ids", {}).get(str(cid), [])
    if not ids:
        return None
    return index.get("terms", {}).get(ids[0])




# =============================================================================
# Alias / generic term filters
# =============================================================================
BAD_ALIAS_PATTERNS = [
    r"^\d{2,7}-\d{2}-\d$",       # CAS
    r"^[A-Z]{1,8}-?\d{2,}$",     # registry-like
    r"^\d+$",
    r"^CID\s*\d+$",
    r"^SCHEMBL\d+$",
    r"^CHEMBL\d+$",
    r"^DTXSID\d+$",
    r"^AKOS\d+",
    r"^ZINC\d+",
]


BAD_ALIAS_CONTAINS = [
    "http://",
    "https://",
    "source=",
    "pubchem",
    "substance",
    "unknown",
]


GENERIC_COMPOUND_TERMS = {
    "acid",
    "acids",
    "amino acid",
    "amino acids",
    "organic acid",
    "organic acids",
    "fatty acid",
    "fatty acids",
    "carboxylic acid",
    "carboxylic acids",
    "dicarboxylic acid",
    "dicarboxylic acids",
    "aromatic compound",
    "aromatic compounds",
    "phenolic compound",
    "phenolic compounds",
    "chemical compound",
    "chemical compounds",
    "compound",
    "compounds",
    "chemical",
    "chemicals",
    "metabolite",
    "metabolites",
    "substrate",
    "substrates",
    "product",
    "products",
    "intermediate",
    "intermediates",
    "precursor",
    "precursors",
    "byproduct",
    "byproducts",
    "side product",
    "side products",
    "carbon source",
    "carbon sources",
    "nitrogen source",
    "nitrogen sources",
    "sugar",
    "sugars",
    "protein",
    "proteins",
    "peptide",
    "peptides",
    "lipid",
    "lipids",
    "cofactor",
    "cofactors",
    "vitamin",
    "vitamins",
}


GENERIC_TERM_PATTERNS = [
    r"^(?:\w+[ -])?amino acids?$",
    r"^(?:\w+[ -])?organic acids?$",
    r"^(?:\w+[ -])?fatty acids?$",
    r"^(?:\w+[ -])?carboxylic acids?$",
    r"^(?:\w+[ -])?dicarboxylic acids?$",
    r"^(?:\w+[ -])?aromatic compounds?$",
    r"^(?:\w+[ -])?phenolic compounds?$",
    r"^\w+ compounds?$",
    r"^\w+ metabolites?$",
    r"^\w+ substrates?$",
    r"^\w+ products?$",
]


# 候補語のノイズ除去用。化合物名の一部として許容しにくい語。
CANDIDATE_EDGE_STOPWORDS = {
    "and", "or", "of", "the", "a", "an", "in", "on", "for", "from", "to", "with", "without",
    "by", "as", "at", "into", "via", "than", "then", "using", "used", "produced", "production",
    "accumulation", "concentration", "level", "levels", "pathway", "pathways", "metabolism",
    "biosynthesis", "degradation", "strain", "strains", "culture", "medium", "media",
}




def is_generic_compound_term(name: str) -> bool:
    name = normalize_spaces(name)
    low = name.lower().strip(" .;:,()[]{}")
    if not low:
        return True


    if low in GENERIC_COMPOUND_TERMS:
        return True


    for pat in GENERIC_TERM_PATTERNS:
        if re.fullmatch(pat, low, flags=re.I):
            return True


    return False




def is_good_alias(alias: str) -> bool:
    alias = normalize_spaces(alias)
    if len(alias) < 2:
        return False
    if len(alias) > 120:
        return False


    low = alias.lower()
    if any(x in low for x in BAD_ALIAS_CONTAINS):
        return False
    if is_generic_compound_term(alias):
        return False


    for pat in BAD_ALIAS_PATTERNS:
        if re.search(pat, alias, flags=re.I):
            return False


    if re.fullmatch(r"[\d\W_]+", alias):
        return False


    return True




def clean_aliases(values: list[str], max_keep: int = MAX_ALIASES_TO_KEEP) -> list[str]:
    aliases = unique_keep_order(values)
    aliases = [a for a in aliases if is_good_alias(a)]
    return aliases[:max_keep]




# =============================================================================
# PDF text iteration / candidate extraction
# =============================================================================
def iter_json_texts(json_paths: list[Path]) -> list[tuple[Path, str]]:
    out = []
    for json_path in json_paths:
        obj = read_json(json_path)
        paper = obj.get("paper", {})
        if not isinstance(paper, dict):
            paper = {}


        parts = [paper.get("title", ""), paper.get("abstract", "")]
        keywords = paper.get("keywords", [])
        if isinstance(keywords, list):
            parts.extend([str(x) for x in keywords])
        elif isinstance(keywords, str):
            parts.append(keywords)


        records = obj.get("records", [])
        if isinstance(records, list):
            for rec in records:
                if isinstance(rec, dict):
                    parts.append(str(rec.get("text", "")))


        out.append((json_path, "\n".join(parts)))
    return out




def candidate_clean(value: str) -> str:
    value = normalize_spaces(value)
    value = value.strip(" .;:,()[]{}<>\"'“”‘’")
    value = re.sub(r"^(?:and|or|of|the|a|an|in|on|for|from|to|with|without)\s+", "", value, flags=re.I)
    value = re.sub(r"\s+(?:and|or|of|the|a|an|in|on|for|from|to|with|without)$", "", value, flags=re.I)
    return normalize_spaces(value)




def is_reasonable_candidate(value: str) -> bool:
    value = candidate_clean(value)
    low = value.lower()
    if not value:
        return False
    if len(value) < 3 or len(value) > 90:
        return False
    if is_generic_compound_term(value):
        return False
    if re.fullmatch(r"[\d\W_]+", value):
        return False
    if re.search(r"\b(?:gene|protein|enzyme|operon|mutant|strain|plasmid|promoter|transporter)\b", low):
        return False


    tokens = re.split(r"\s+", value)
    if len(tokens) > 6:
        return False
    if tokens[0].lower().strip("-.,") in CANDIDATE_EDGE_STOPWORDS:
        return False
    if tokens[-1].lower().strip("-.,") in CANDIDATE_EDGE_STOPWORDS:
        return False


    return True




# 化合物候補抽出用の保守的パターン。
# 任意の大文字略語は拾わない。略語は後段の paper-local abbreviation で拾う。
CANDIDATE_PATTERNS = [
    # cis,cis-muconic acid / 3-hydroxypropionic acid / L-glutamic acid
    r"\b(?:[A-Za-z0-9α-ωΑ-Ω]+[,\-]){0,3}[A-Za-z0-9α-ωΑ-Ω]+(?:\s+[A-Za-z0-9α-ωΑ-Ω,\-]+){0,4}\s+acids?\b",


    # acetyl-CoA / malonyl-CoA / succinyl-CoA
    r"\b[A-Za-z0-9α-ωΑ-Ω,\-]+[- ]?CoA\b",


    # phosphoenolpyruvate, erythrose-4-phosphate, glucose-6-phosphate など
    r"\b(?:[A-Za-z0-9α-ωΑ-Ω,\-]+[- ]){0,3}(?:phosphate|pyruvate|oxaloacetate|acetate|lactate|succinate|fumarate|malate|citrate|isocitrate|aconitate|shikimate|chorismate|prephenate|phenylpyruvate|glutamate|aspartate|alanine|valine|leucine|isoleucine|lysine|methionine|threonine|tryptophan|tyrosine|phenylalanine|serine|glycine|proline|arginine|histidine|cysteine|glutamine|asparagine)\b",


    # sugars, alcohols, aldehydes, ketones, lactones, amines など。
    # ノイズを避けるため 1語または接頭辞付きの短い語を中心にする。
    r"\b(?:D-|L-|d-|l-|cis-|trans-)?[A-Za-z][A-Za-z0-9,\-]{2,45}(?:ose|itol|ol|diol|triol|one|ane|ene|yne|amine|amide|aldehyde|lactone|quinone|benzene|phenol|catechol|vanillin|xylitol|glycerol|ethanol|butanol|propanol)\b",


    # 3-HP / 4-HB などは略語っぽいが、PubChemで解決できることがある。
    # ただし広げすぎない。
    r"\b\d[- ]?(?:HP|HB|HBA|HPP|HPA)\b",
]




def extract_compound_candidates_from_text(text: str) -> list[str]:
    text = normalize_spaces(text)
    if not text:
        return []


    candidates: list[str] = []
    for pat in CANDIDATE_PATTERNS:
        for m in re.finditer(pat, text, flags=re.I):
            cand = candidate_clean(m.group(0))
            if is_reasonable_candidate(cand):
                candidates.append(cand)


    # 重複を減らす。ただし大文字小文字違いは後で頻度集計する。
    return unique_keep_order(candidates)




def source_pdf_from_json_path(json_path: Path) -> str:
    try:
        obj = read_json(json_path)
    except Exception:
        return json_path.stem
    paper = obj.get("paper", {})
    if not isinstance(paper, dict):
        paper = {}
    raw_source_pdf = obj.get("source_pdf") or paper.get("source_pdf") or json_path.stem
    return source_pdf_from_any(raw_source_pdf, json_path.stem)




def file_fingerprint(path: Path) -> dict[str, Any]:
    """JSON単位のresume判定に使う軽量fingerprint。"""
    stat = path.stat()
    return {
        "size": stat.st_size,
        "mtime_ns": stat.st_mtime_ns,
    }




def same_fingerprint(a: dict[str, Any] | None, b: dict[str, Any] | None) -> bool:
    if not isinstance(a, dict) or not isinstance(b, dict):
        return False
    return a.get("size") == b.get("size") and a.get("mtime_ns") == b.get("mtime_ns")




def load_candidate_inventory_json() -> dict[str, dict[str, Any]]:
    path = Path(COMPOUND_CANDIDATE_INVENTORY_JSON)
    if not path.exists():
        return {}


    try:
        data = read_json(path)
    except Exception as e:
        print(f"[warning] could not read candidate inventory JSON: {path}: {e}")
        return {}


    if not isinstance(data, dict):
        return {}


    inventory = data.get("candidates", data)
    if not isinstance(inventory, dict):
        return {}


    out: dict[str, dict[str, Any]] = {}
    for key, row in inventory.items():
        if not isinstance(row, dict):
            continue
        candidate_key = str(row.get("candidate_key") or key)
        forms = row.get("forms", {})
        if not isinstance(forms, dict):
            forms = {}
        source_pdfs = row.get("source_pdfs", [])
        if not isinstance(source_pdfs, list):
            source_pdfs = []
        examples = row.get("examples", [])
        if not isinstance(examples, list):
            examples = []


        out[candidate_key] = {
            "candidate_key": candidate_key,
            "candidate_name": normalize_spaces(row.get("candidate_name", "")),
            "count": int(row.get("count", 0) or 0),
            "source_pdf_count": int(row.get("source_pdf_count", len(source_pdfs)) or 0),
            "source_pdfs": [str(x) for x in source_pdfs],
            "forms": {str(k): int(v) for k, v in forms.items() if str(k)},
            "examples": examples[:MAX_EXAMPLES_PER_CANDIDATE],
        }
    return out




def parse_forms_cell(value: str) -> dict[str, int]:
    forms: dict[str, int] = {}
    value = normalize_spaces(value)
    if not value:
        return forms


    for part in value.split(" | "):
        part = part.strip()
        if not part:
            continue
        # form名にコロンが入る可能性を考えて右側から1回だけsplitする。
        if ":" in part:
            name, count_text = part.rsplit(":", 1)
            try:
                count = int(count_text)
            except Exception:
                count = 1
            name = normalize_spaces(name)
        else:
            name = normalize_spaces(part)
            count = 1
        if name:
            forms[name] = forms.get(name, 0) + count
    return forms




def load_candidate_inventory_from_csv() -> dict[str, dict[str, Any]]:
    """
    旧版で作成済みの compound_candidates_from_text.csv から集計済み候補を復元する。
    ファイル単位の候補内訳はCSVにはないため、これは初回resume用の近似復元。
    """
    path = Path(COMPOUND_CANDIDATES_CSV)
    if not path.exists():
        return {}


    inventory: dict[str, dict[str, Any]] = {}
    try:
        with open(path, "r", encoding="utf-8-sig", newline="") as f:
            reader = csv.DictReader(f)
            for row in reader:
                candidate_name = normalize_spaces(row.get("candidate_name", ""))
                candidate_key = normalize_spaces(row.get("candidate_key", "")) or normalize_lookup_key(candidate_name)
                if not candidate_key or not candidate_name:
                    continue


                forms = parse_forms_cell(row.get("forms", "")) or {candidate_name: int(row.get("count", 1) or 1)}
                example_sources = [x.strip() for x in str(row.get("example_sources", "")).split(" | ") if x.strip()]


                try:
                    count = int(row.get("count", 0) or 0)
                except Exception:
                    count = sum(forms.values())
                try:
                    source_pdf_count = int(row.get("source_pdf_count", 0) or 0)
                except Exception:
                    source_pdf_count = len(set(example_sources))


                inventory[candidate_key] = {
                    "candidate_key": candidate_key,
                    "candidate_name": candidate_name,
                    "count": count,
                    "source_pdf_count": source_pdf_count,
                    "source_pdfs": [],
                    "forms": forms,
                    "examples": [{"source_pdf": x, "form": candidate_name} for x in example_sources[:MAX_EXAMPLES_PER_CANDIDATE]],
                }
    except Exception as e:
        print(f"[warning] could not bootstrap candidate inventory from CSV: {path}: {e}")
        return {}


    return inventory




def write_candidate_inventory_json(inventory: dict[str, dict[str, Any]]) -> None:
    rows = {
        key: {
            "candidate_key": row.get("candidate_key", key),
            "candidate_name": row.get("candidate_name", ""),
            "count": int(row.get("count", 0) or 0),
            "source_pdf_count": int(row.get("source_pdf_count", 0) or 0),
            "source_pdfs": row.get("source_pdfs", []),
            "forms": row.get("forms", {}),
            "examples": row.get("examples", [])[:MAX_EXAMPLES_PER_CANDIDATE],
        }
        for key, row in inventory.items()
    }
    payload = {
        "version": 3,
        "description": "Aggregated compound candidate inventory. Used to resume candidate extraction without reprocessing already extracted JSON files.",
        "candidate_count": len(rows),
        "updated_at": now_utc_iso(),
        "candidates": rows,
    }
    write_json_atomic(COMPOUND_CANDIDATE_INVENTORY_JSON, payload)




def load_candidate_extraction_manifest() -> dict[str, Any]:
    path = Path(COMPOUND_CANDIDATE_EXTRACTION_MANIFEST_JSON)
    if not path.exists():
        return {"version": 3, "processed_files": {}}


    try:
        data = read_json(path)
    except Exception as e:
        print(f"[warning] could not read candidate extraction manifest: {path}: {e}")
        return {"version": 3, "processed_files": {}}


    if not isinstance(data, dict):
        return {"version": 3, "processed_files": {}}
    if not isinstance(data.get("processed_files"), dict):
        data["processed_files"] = {}
    return data




def write_candidate_extraction_manifest(manifest: dict[str, Any]) -> None:
    manifest = dict(manifest)
    manifest["version"] = 3
    manifest["updated_at"] = now_utc_iso()
    manifest["processed_file_count"] = len(manifest.get("processed_files", {}))
    manifest["candidate_inventory_json"] = COMPOUND_CANDIDATE_INVENTORY_JSON
    manifest["candidate_csv"] = COMPOUND_CANDIDATES_CSV
    write_json_atomic(COMPOUND_CANDIDATE_EXTRACTION_MANIFEST_JSON, manifest)




def merge_candidates_into_inventory(
    inventory: dict[str, dict[str, Any]],
    *,
    source_pdf: str,
    candidates: list[str],
) -> None:
    # 1ファイル内で同じ候補が重複した場合は、そのファイル内頻度として加算する。
    forms_counter = Counter(candidates)


    for cand, n in forms_counter.items():
        key = normalize_lookup_key(cand)
        if not key:
            continue


        if key not in inventory:
            inventory[key] = {
                "candidate_key": key,
                "candidate_name": cand,
                "count": 0,
                "source_pdf_count": 0,
                "source_pdfs": [],
                "forms": {},
                "examples": [],
            }


        row = inventory[key]
        forms = row.get("forms", {})
        if not isinstance(forms, dict):
            forms = {}
        forms[cand] = int(forms.get(cand, 0) or 0) + int(n)
        row["forms"] = forms
        row["count"] = int(row.get("count", 0) or 0) + int(n)


        source_pdfs = row.get("source_pdfs", [])
        if not isinstance(source_pdfs, list):
            source_pdfs = []
        if source_pdf not in source_pdfs:
            source_pdfs.append(source_pdf)
        row["source_pdfs"] = sorted(source_pdfs)
        row["source_pdf_count"] = max(int(row.get("source_pdf_count", 0) or 0), len(row["source_pdfs"]))


        examples = row.get("examples", [])
        if not isinstance(examples, list):
            examples = []
        if len(examples) < MAX_EXAMPLES_PER_CANDIDATE:
            examples.append({"source_pdf": source_pdf, "form": cand})
        row["examples"] = examples[:MAX_EXAMPLES_PER_CANDIDATE]


        # 最頻表記をcandidate_nameにする。
        try:
            row["candidate_name"] = Counter({str(k): int(v) for k, v in forms.items()}).most_common(1)[0][0]
        except Exception:
            row["candidate_name"] = cand




def bootstrap_candidate_resume_if_needed(json_paths: list[Path]) -> tuple[dict[str, dict[str, Any]], dict[str, Any], bool]:
    """
    v2のCSVだけが残っている状態から、v3のresume用JSON/manifestを初期化する。
    戻り値のboolはbootstrapしたかどうか。
    """
    inventory_json_exists = Path(COMPOUND_CANDIDATE_INVENTORY_JSON).exists()
    manifest_exists = Path(COMPOUND_CANDIDATE_EXTRACTION_MANIFEST_JSON).exists()


    if inventory_json_exists or manifest_exists:
        return load_candidate_inventory_json(), load_candidate_extraction_manifest(), False


    if not BOOTSTRAP_CANDIDATE_RESUME_FROM_EXISTING_CSV:
        return {}, {"version": 3, "processed_files": {}}, False


    inventory = load_candidate_inventory_from_csv()
    if not inventory:
        return {}, {"version": 3, "processed_files": {}}, False


    processed_files = {}
    for json_path in json_paths:
        source_json = str(json_path)
        processed_files[source_json] = {
            "source_json": source_json,
            "source_pdf": source_pdf_from_json_path(json_path),
            "fingerprint": file_fingerprint(json_path),
            "candidate_count_in_file": None,
            "extracted_at": now_utc_iso(),
            "resume_source": "bootstrapped_from_existing_candidate_csv",
        }


    manifest = {
        "version": 3,
        "processed_files": processed_files,
        "bootstrap_note": (
            "Initialized from existing compound_candidates_from_text.csv. "
            "All JSON files present at bootstrap time are treated as already extracted."
        ),
    }
    write_candidate_inventory_json(inventory)
    write_candidate_extraction_manifest(manifest)
    print(f"[candidates] bootstrapped resume state from existing CSV: {COMPOUND_CANDIDATES_CSV}")
    print(f"[candidates] bootstrapped processed files={len(processed_files)}")
    return inventory, manifest, True




def get_candidate_worker_count(json_count: int) -> int:
    """化合物候補抽出のワーカー数を決める。"""
    if not PARALLEL_CANDIDATE_EXTRACTION:
        return 1

    if json_count <= 1:
        return 1

    if CANDIDATE_WORKERS > 0:
        return max(1, min(CANDIDATE_WORKERS, json_count))

    cpu_count = os.cpu_count() or 1
    auto = max(1, cpu_count - 1)
    auto = min(auto, MAX_AUTO_CANDIDATE_WORKERS)
    return max(1, min(auto, json_count))




def extract_candidates_from_json_worker(json_path_str: str) -> dict[str, Any]:
    """
    ProcessPoolExecutorから呼ぶ1ファイル分の候補抽出。
    親プロセスではinventory mergeだけを行うので、並列実行しても集計ファイルは競合しない。
    """
    json_path = Path(json_path_str)
    obj = read_json(json_path)
    paper = obj.get("paper", {})
    if not isinstance(paper, dict):
        paper = {}

    parts = [paper.get("title", ""), paper.get("abstract", "")]
    keywords = paper.get("keywords", [])
    if isinstance(keywords, list):
        parts.extend([str(x) for x in keywords])
    elif isinstance(keywords, str):
        parts.append(keywords)

    records = obj.get("records", [])
    if isinstance(records, list):
        for rec in records:
            if isinstance(rec, dict):
                parts.append(str(rec.get("text", "")))

    text = "\n".join(parts)
    source_pdf = source_pdf_from_json_path(json_path)
    candidates = extract_compound_candidates_from_text(text)

    return {
        "source_json": str(json_path),
        "source_pdf": source_pdf,
        "fingerprint": file_fingerprint(json_path),
        "candidate_count_in_file": len(candidates),
        "candidates": candidates,
    }




def extract_candidate_inventory(json_paths: list[Path]) -> dict[str, dict[str, Any]]:
    print("")
    print("=== Extract compound candidates from PDF text ===")


    inventory, manifest, bootstrapped = bootstrap_candidate_resume_if_needed(json_paths)
    if not bootstrapped:
        # 通常resume: 既存のinventory/manifestを読む。
        inventory = load_candidate_inventory_json()
        manifest = load_candidate_extraction_manifest()


    processed_files = manifest.setdefault("processed_files", {})


    skipped = 0
    changed_without_subtract = 0
    pending_paths: list[Path] = []


    for json_path in json_paths:
        source_json = str(json_path)
        fp = file_fingerprint(json_path)
        old = processed_files.get(source_json)


        if isinstance(old, dict) and same_fingerprint(old.get("fingerprint"), fp):
            skipped += 1
            continue


        if isinstance(old, dict) and old.get("resume_source") == "bootstrapped_from_existing_candidate_csv":
            # CSV bootstrapではファイル別候補を保持していないため、変更分だけを正確に差し替えられない。
            # 旧集計は残したまま新候補を加算する。厳密にやり直す場合はinventory/manifestを削除する。
            changed_without_subtract += 1


        pending_paths.append(json_path)


    worker_count = get_candidate_worker_count(len(pending_paths))
    print(f"[candidates] pending={len(pending_paths)}, skipped={skipped}, workers={worker_count}")


    processed = 0


    def consume_candidate_result(result: dict[str, Any]) -> None:
        merge_candidates_into_inventory(
            inventory,
            source_pdf=result["source_pdf"],
            candidates=result["candidates"],
        )

        processed_files[result["source_json"]] = {
            "source_json": result["source_json"],
            "source_pdf": result["source_pdf"],
            "fingerprint": result["fingerprint"],
            "candidate_count_in_file": result["candidate_count_in_file"],
            "extracted_at": now_utc_iso(),
            "resume_source": "direct_extraction",
        }


    if worker_count <= 1:
        for json_path in pending_paths:
            result = extract_candidates_from_json_worker(str(json_path))
            consume_candidate_result(result)
            processed += 1

            if processed % 100 == 0:
                print(f"[candidates] newly_processed={processed}, skipped={skipped}, unique_so_far={len(inventory)}")
                write_candidate_inventory_json(inventory)
                write_candidate_extraction_manifest(manifest)
                write_candidate_inventory_csv(inventory)

    else:
        with ProcessPoolExecutor(max_workers=worker_count) as executor:
            futures = {
                executor.submit(extract_candidates_from_json_worker, str(path)): path
                for path in pending_paths
            }

            for future in as_completed(futures):
                json_path = futures[future]
                try:
                    result = future.result()
                except Exception as e:
                    raise RuntimeError(f"Candidate extraction failed: {json_path}: {e}") from e

                consume_candidate_result(result)
                processed += 1

                if processed % CANDIDATE_PROGRESS_EVERY == 0 or processed == len(pending_paths):
                    print(
                        f"[candidates progress] {processed}/{len(pending_paths)} files done, "
                        f"unique_so_far={len(inventory)}"
                    )

                if processed % 500 == 0:
                    write_candidate_inventory_json(inventory)
                    write_candidate_extraction_manifest(manifest)
                    write_candidate_inventory_csv(inventory)


    if changed_without_subtract:
        print(
            "[warning] changed files were previously bootstrapped from CSV. "
            f"count={changed_without_subtract}. Old aggregate contribution could not be subtracted. "
            "For a strict rebuild, delete compound_candidate_inventory.json and "
            "compound_candidate_extraction_manifest.json, then rerun."
        )


    write_candidate_inventory_json(inventory)
    write_candidate_extraction_manifest(manifest)
    write_candidate_inventory_csv(inventory)


    print(f"[candidates] unique={len(inventory)}")
    print(f"[candidates] newly_processed={processed}, skipped={skipped}")
    print(f"[candidates] inventory_json={COMPOUND_CANDIDATE_INVENTORY_JSON}")
    print(f"[candidates] manifest={COMPOUND_CANDIDATE_EXTRACTION_MANIFEST_JSON}")
    return inventory




def write_candidate_inventory_csv(inventory: dict[str, dict[str, Any]]) -> None:
    path = Path(COMPOUND_CANDIDATES_CSV)
    path.parent.mkdir(parents=True, exist_ok=True)
    rows = sorted(inventory.values(), key=lambda x: (-int(x.get("source_pdf_count", 0)), -int(x.get("count", 0)), x.get("candidate_name", "")))


    with open(path, "w", encoding="utf-8-sig", newline="") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=["candidate_name", "candidate_key", "count", "source_pdf_count", "forms", "example_sources"],
        )
        writer.writeheader()
        for row in rows:
            forms = row.get("forms", {})
            if not isinstance(forms, dict):
                forms = {}
            examples = row.get("examples", [])
            if not isinstance(examples, list):
                examples = []
            writer.writerow(
                {
                    "candidate_name": row.get("candidate_name", ""),
                    "candidate_key": row.get("candidate_key", ""),
                    "count": row.get("count", 0),
                    "source_pdf_count": row.get("source_pdf_count", 0),
                    "forms": " | ".join(f"{k}:{v}" for k, v in forms.items()),
                    "example_sources": " | ".join(str(x.get("source_pdf", "")) for x in examples),
                }
            )
    print(f"[candidates] csv={path}")




# =============================================================================
# Compound resolution and dictionary construction
# =============================================================================
def choose_preferred_name(
    *,
    candidate_name: str,
    seed_canonical_name: str | None,
    chebi_name: str | None,
    iupac_name: str | None,
    existing_name: str | None = None,
) -> str:
    # 表示用の一般名を優先する。IUPACは最後の手段。
    for value in [existing_name, seed_canonical_name, candidate_name, chebi_name, iupac_name]:
        value = normalize_spaces(value or "")
        if value and is_good_alias(value):
            return value
    return normalize_spaces(candidate_name or chebi_name or iupac_name or "unknown")




def compound_id_from_sources(pubchem_cid: int | None, inchi_key: str | None, chebi_id: str | None, preferred_name: str) -> str:
    if pubchem_cid:
        return f"pubchem:{pubchem_cid}"
    if inchi_key:
        return f"inchikey:{inchi_key}"
    if chebi_id:
        return f"chebi:{chebi_id}"
    return f"local:{normalize_lookup_key(preferred_name)}"




def has_specific_structure(pubchem_cid: int | None, props: dict[str, Any]) -> bool:
    if not pubchem_cid:
        return False
    if props.get("InChIKey"):
        return True
    if props.get("CanonicalSMILES"):
        return True
    if props.get("IsomericSMILES"):
        return True
    return False




def resolve_one_name(
    *,
    name: str,
    pubchem_cache: dict[str, Any],
    chebi_index: dict[str, Any],
    seed: dict[str, Any] | None = None,
) -> dict[str, Any]:
    name = normalize_spaces(name)
    seed = seed or {}


    if not name and not seed.get("pubchem_cid") and not seed.get("chebi_id"):
        return {"status": "rejected", "reject_reason": "empty_name"}


    if name and is_generic_compound_term(name):
        return {"status": "rejected", "reject_reason": "generic_term", "candidate_name": name}


    pubchem_cid: int | None = None
    props: dict[str, Any] = {}
    pubchem_synonyms: list[str] = []


    if USE_PUBCHEM:
        if seed.get("pubchem_cid"):
            pubchem_cid = int(seed["pubchem_cid"])
        elif name:
            pubchem_cid = pubchem_lookup_cid_by_name(name, pubchem_cache)


        if pubchem_cid:
            props = pubchem_get_properties(pubchem_cid, pubchem_cache)
            pubchem_synonyms = pubchem_get_synonyms(pubchem_cid, pubchem_cache)


    chebi_term = None
    if USE_CHEBI:
        if seed.get("chebi_id"):
            chebi_term = chebi_find_by_id(seed["chebi_id"], chebi_index)
        if chebi_term is None and pubchem_cid:
            chebi_term = chebi_find_by_pubchem_cid(pubchem_cid, chebi_index)
        if chebi_term is None and name:
            chebi_term = chebi_find_by_name(name, chebi_index)


    chebi_id = chebi_term.get("chebi_id") if chebi_term else seed.get("chebi_id")
    chebi_name = chebi_term.get("name") if chebi_term else ""
    chebi_aliases = chebi_term.get("aliases", []) if chebi_term else []


    if not has_specific_structure(pubchem_cid, props):
        return {
            "status": "rejected",
            "reject_reason": "no_pubchem_structure",
            "candidate_name": name,
            "pubchem_cid": pubchem_cid,
            "chebi_id": chebi_id,
            "chebi_name": chebi_name,
        }


    iupac_name = normalize_spaces(props.get("IUPACName", "") or "")
    preferred_name = choose_preferred_name(
        candidate_name=name,
        seed_canonical_name=seed.get("canonical_name"),
        chebi_name=chebi_name,
        iupac_name=iupac_name,
    )


    if is_generic_compound_term(preferred_name):
        return {
            "status": "rejected",
            "reject_reason": "generic_preferred_name",
            "candidate_name": name,
            "pubchem_cid": pubchem_cid,
            "chebi_id": chebi_id,
        }


    aliases_manual = seed.get("aliases_manual", []) or []
    aliases = clean_aliases(
        [preferred_name, name, chebi_name, iupac_name]
        + [str(x) for x in aliases_manual]
        + pubchem_synonyms[:MAX_PUBCHEM_SYNONYMS]
        + chebi_aliases[:MAX_CHEBI_SYNONYMS]
    )


    compound_id = compound_id_from_sources(
        pubchem_cid=pubchem_cid,
        inchi_key=props.get("InChIKey"),
        chebi_id=chebi_id,
        preferred_name=preferred_name,
    )


    return {
        "status": "accepted",
        "compound_id": compound_id,
        "preferred_name": preferred_name,
        "canonical_name": preferred_name,
        "candidate_name": name,
        "source": "PubChem+ChEBI" if pubchem_cid and chebi_id else ("PubChem" if pubchem_cid else "local"),
        "pubchem_cid": pubchem_cid,
        "pubchem_url": f"https://pubchem.ncbi.nlm.nih.gov/compound/{pubchem_cid}" if pubchem_cid else "",
        "chebi_id": chebi_id,
        "chebi_url": f"https://www.ebi.ac.uk/chebi/searchId.do?chebiId={chebi_id}" if chebi_id else "",
        "pubchem_iupac_name": iupac_name or None,
        "iupac_name": iupac_name or None,
        "inchi_key": props.get("InChIKey"),
        "canonical_smiles": props.get("CanonicalSMILES"),
        "isomeric_smiles": props.get("IsomericSMILES"),
        "molecular_formula": props.get("MolecularFormula"),
        "molecular_weight": props.get("MolecularWeight"),
        "aliases": aliases,
        "aliases_manual": aliases_manual,
        "aliases_pdf": [],
        "aliases_pubchem": clean_aliases(pubchem_synonyms, max_keep=MAX_PUBCHEM_SYNONYMS),
        "aliases_chebi": clean_aliases(chebi_aliases, max_keep=MAX_CHEBI_SYNONYMS),
        "query_names": unique_keep_order([name]),
        "note": seed.get("note", ""),
        "updated_at": now_utc_iso(),
    }




def merge_resolved_compound(existing: dict[str, Any] | None, new: dict[str, Any], candidate_meta: dict[str, Any] | None = None) -> dict[str, Any]:
    if existing is None:
        row = dict(new)
        row["candidate_names"] = unique_keep_order([new.get("candidate_name", "")])
        row["candidate_count_total"] = int(candidate_meta.get("count", 0)) if candidate_meta else 0
        row["candidate_source_pdf_count"] = int(candidate_meta.get("source_pdf_count", 0)) if candidate_meta else 0
        return row


    row = dict(existing)
    row["aliases"] = clean_aliases(
        [str(x) for x in row.get("aliases", [])]
        + [str(x) for x in new.get("aliases", [])]
    )
    row["aliases_manual"] = clean_aliases(
        [str(x) for x in row.get("aliases_manual", [])]
        + [str(x) for x in new.get("aliases_manual", [])],
        max_keep=80,
    )
    row["aliases_pubchem"] = clean_aliases(
        [str(x) for x in row.get("aliases_pubchem", [])]
        + [str(x) for x in new.get("aliases_pubchem", [])],
        max_keep=MAX_PUBCHEM_SYNONYMS,
    )
    row["aliases_chebi"] = clean_aliases(
        [str(x) for x in row.get("aliases_chebi", [])]
        + [str(x) for x in new.get("aliases_chebi", [])],
        max_keep=MAX_CHEBI_SYNONYMS,
    )
    row["query_names"] = unique_keep_order(
        [str(x) for x in row.get("query_names", [])]
        + [str(x) for x in new.get("query_names", [])]
    )
    row["candidate_names"] = unique_keep_order(
        [str(x) for x in row.get("candidate_names", [])]
        + [new.get("candidate_name", "")]
    )
    if candidate_meta:
        row["candidate_count_total"] = int(row.get("candidate_count_total", 0)) + int(candidate_meta.get("count", 0))
        row["candidate_source_pdf_count"] = max(
            int(row.get("candidate_source_pdf_count", 0)),
            int(candidate_meta.get("source_pdf_count", 0)),
        )
    row["updated_at"] = now_utc_iso()
    return row




def load_existing_compound_dictionary() -> dict[str, dict[str, Any]]:
    """既存のcompound_dictionary_auto.jsonからaccepted化合物を復元する。"""
    path = Path(COMPOUND_DICTIONARY_JSON)
    if not path.exists():
        return {}


    try:
        data = read_json(path)
    except Exception as e:
        print(f"[warning] could not read existing compound dictionary: {path}: {e}")
        return {}


    if not isinstance(data, list):
        return {}


    out: dict[str, dict[str, Any]] = {}
    for row in data:
        if not isinstance(row, dict):
            continue
        compound_id = row.get("compound_id")
        if compound_id:
            out[str(compound_id)] = row
    return out




def load_existing_resolution_rows() -> list[dict[str, Any]]:
    """既存のcompound_candidates_resolved.csvを読み、resolve済み候補のresumeに使う。"""
    path = Path(COMPOUND_RESOLUTION_CSV)
    if not path.exists():
        return []


    rows: list[dict[str, Any]] = []
    try:
        with open(path, "r", encoding="utf-8-sig", newline="") as f:
            reader = csv.DictReader(f)
            for row in reader:
                rows.append(dict(row))
    except Exception as e:
        print(f"[warning] could not read existing resolution CSV: {path}: {e}")
        return []


    return rows




def resolution_key(name: Any) -> str:
    return normalize_lookup_key(normalize_spaces(name))




def checkpoint_resolution(
    *,
    pubchem_cache: dict[str, Any],
    resolution_rows: list[dict[str, Any]],
    compounds_by_id: dict[str, dict[str, Any]],
    processed_new: int,
    total_pending: int,
) -> None:
    accepted = sum(1 for x in resolution_rows if x.get("status") == "accepted")
    print(f"[resolve] checkpoint {processed_new}/{total_pending} new_processed accepted_total={accepted}")
    save_pubchem_cache(pubchem_cache)
    write_resolution_csv(resolution_rows)
    rows = list(compounds_by_id.values())
    rows.sort(key=lambda x: str(x.get("canonical_name", "")).lower())
    write_compound_dictionary(rows)




def build_or_update_compound_dictionary(json_paths: list[Path]) -> list[dict[str, Any]]:
    seeds = load_seed_terms_optional()
    pubchem_cache = load_pubchem_cache()
    chebi_index = load_chebi_index() if USE_CHEBI else {"terms": {}, "name_to_ids": {}, "pubchem_to_ids": {}}


    inventory = extract_candidate_inventory(json_paths)


    # 解決対象: 本文候補 + seed
    candidate_rows_all = [
        row for row in inventory.values()
        if int(row.get("count", 0)) >= MIN_CANDIDATE_COUNT_TO_RESOLVE
    ]
    candidate_rows_all.sort(key=lambda x: (-int(x.get("source_pdf_count", 0)), -int(x.get("count", 0)), x.get("candidate_name", "")))


    if MAX_CANDIDATES_TO_RESOLVE is None:
        candidate_rows = candidate_rows_all
    else:
        candidate_rows = candidate_rows_all[:MAX_CANDIDATES_TO_RESOLVE]


    skipped_by_limit = len(candidate_rows_all) - len(candidate_rows)


    # 既存のresolve CSVと辞書を読み、処理済み候補はスキップする。
    existing_resolution_rows = load_existing_resolution_rows()
    resolved_candidate_keys = {
        resolution_key(row.get("candidate_name"))
        for row in existing_resolution_rows
        if resolution_key(row.get("candidate_name"))
    }


    compounds_by_id = load_existing_compound_dictionary()
    resolution_rows: list[dict[str, Any]] = list(existing_resolution_rows)


    pending_candidate_rows = [
        row for row in candidate_rows
        if resolution_key(row.get("candidate_name")) not in resolved_candidate_keys
    ]


    print("")
    print("=== Resolve compound candidates by PubChem/ChEBI ===")
    print(
        f"[resolve] text candidates={len(candidate_rows)}, "
        f"pending={len(pending_candidate_rows)}, "
        f"already_resolved={len(candidate_rows) - len(pending_candidate_rows)}, "
        f"skipped_by_limit={skipped_by_limit}, "
        f"all_candidates={len(candidate_rows_all)}, "
        f"seeds={len(seeds)}"
    )


    try:
        for i, candidate in enumerate(pending_candidate_rows, start=1):
            name = candidate["candidate_name"]
            result = resolve_one_name(name=name, pubchem_cache=pubchem_cache, chebi_index=chebi_index)
            result_for_csv = dict(result)
            result_for_csv["candidate_count"] = candidate.get("count", 0)
            result_for_csv["source_pdf_count"] = candidate.get("source_pdf_count", 0)
            resolution_rows.append(result_for_csv)


            if result.get("status") == "accepted":
                cid = result["compound_id"]
                compounds_by_id[cid] = merge_resolved_compound(compounds_by_id.get(cid), result, candidate)


            if i % RESOLVE_CHECKPOINT_EVERY == 0:
                checkpoint_resolution(
                    pubchem_cache=pubchem_cache,
                    resolution_rows=resolution_rows,
                    compounds_by_id=compounds_by_id,
                    processed_new=i,
                    total_pending=len(pending_candidate_rows),
                )


        # seedは必ず解決対象にする。本文から拾えなかった重要化合物の補助。
        existing_seed_keys = {
            resolution_key(row.get("candidate_name"))
            for row in resolution_rows
            if str(row.get("candidate_count", "")).lower() == "seed"
        }


        for seed in seeds:
            name = seed.get("query") or seed.get("canonical_name") or ""
            if resolution_key(name) in existing_seed_keys:
                continue


            result = resolve_one_name(name=name, pubchem_cache=pubchem_cache, chebi_index=chebi_index, seed=seed)
            result_for_csv = dict(result)
            result_for_csv["candidate_count"] = "seed"
            result_for_csv["source_pdf_count"] = "seed"
            resolution_rows.append(result_for_csv)


            if result.get("status") == "accepted":
                cid = result["compound_id"]
                compounds_by_id[cid] = merge_resolved_compound(compounds_by_id.get(cid), result, None)


    finally:
        # Ctrl+Cや例外時でも、そこまでのPubChem cacheとresolve CSVを保存する。
        save_pubchem_cache(pubchem_cache)
        rows = list(compounds_by_id.values())
        rows.sort(key=lambda x: str(x.get("canonical_name", "")).lower())
        write_resolution_csv(resolution_rows)
        write_compound_dictionary(rows)


    rows = list(compounds_by_id.values())
    rows.sort(key=lambda x: str(x.get("canonical_name", "")).lower())


    return rows




def write_resolution_csv(rows: list[dict[str, Any]]) -> None:
    path = Path(COMPOUND_RESOLUTION_CSV)
    path.parent.mkdir(parents=True, exist_ok=True)


    fieldnames = [
        "status",
        "reject_reason",
        "candidate_name",
        "candidate_count",
        "source_pdf_count",
        "compound_id",
        "canonical_name",
        "preferred_name",
        "pubchem_cid",
        "chebi_id",
        "inchi_key",
        "canonical_smiles",
        "isomeric_smiles",
        "molecular_formula",
        "molecular_weight",
        "source",
    ]


    with open(path, "w", encoding="utf-8-sig", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        for row in rows:
            writer.writerow({k: row.get(k, "") for k in fieldnames})


    accepted = sum(1 for r in rows if r.get("status") == "accepted")
    rejected = len(rows) - accepted
    print(f"[resolve] accepted={accepted}, rejected={rejected}")
    print(f"[resolve] csv={path}")




def write_compound_dictionary(rows: list[dict[str, Any]]) -> None:
    write_json_atomic(COMPOUND_DICTIONARY_JSON, rows)
    write_review_csv(rows)


    pubchem_count = sum(1 for c in rows if c.get("pubchem_cid"))
    chebi_count = sum(1 for c in rows if c.get("chebi_id"))


    manifest = {
        "seed_json": COMPOUND_SEED_JSON,
        "candidate_inventory_json": COMPOUND_CANDIDATE_INVENTORY_JSON,
        "candidate_extraction_manifest_json": COMPOUND_CANDIDATE_EXTRACTION_MANIFEST_JSON,
        "candidate_csv": COMPOUND_CANDIDATES_CSV,
        "resolution_csv": COMPOUND_RESOLUTION_CSV,
        "dictionary_json": COMPOUND_DICTIONARY_JSON,
        "review_csv": COMPOUND_REVIEW_CSV,
        "pubchem_cache_json": PUBCHEM_CACHE_JSON,
        "chebi_obo_gz": CHEBI_OBO_GZ,
        "chebi_index_json": CHEBI_INDEX_JSON,
        "compound_count": len(rows),
        "pubchem_count": pubchem_count,
        "chebi_count": chebi_count,
        "note": "text_candidates_resolved_by_pubchem_chebi_then_normalized_to_canonical_name",
        "updated_at": now_utc_iso(),
    }
    write_json_atomic(OUTPUT_COMPOUND_MANIFEST_JSON, manifest)


    print(f"[dictionary] compounds={len(rows)}, pubchem={pubchem_count}, chebi={chebi_count}")
    print(f"[dictionary] json={COMPOUND_DICTIONARY_JSON}")
    print(f"[dictionary] review_csv={COMPOUND_REVIEW_CSV}")




def write_review_csv(rows: list[dict[str, Any]]) -> None:
    path = Path(COMPOUND_REVIEW_CSV)
    path.parent.mkdir(parents=True, exist_ok=True)


    fieldnames = [
        "compound_id",
        "canonical_name",
        "preferred_name",
        "source",
        "pubchem_cid",
        "chebi_id",
        "pubchem_url",
        "chebi_url",
        "pubchem_iupac_name",
        "inchi_key",
        "canonical_smiles",
        "isomeric_smiles",
        "molecular_formula",
        "molecular_weight",
        "candidate_names",
        "candidate_count_total",
        "candidate_source_pdf_count",
        "aliases_manual",
        "aliases",
        "aliases_pubchem",
        "aliases_chebi",
        "query_names",
        "note",
        "updated_at",
    ]


    with open(path, "w", encoding="utf-8-sig", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        for row in rows:
            out = dict(row)
            for key in ["candidate_names", "aliases_manual", "aliases", "aliases_pubchem", "aliases_chebi", "query_names"]:
                value = out.get(key, [])
                if isinstance(value, list):
                    out[key] = " | ".join(str(x) for x in value)
                else:
                    out[key] = str(value)
            writer.writerow({k: out.get(k, "") for k in fieldnames})




# =============================================================================
# Paper-local abbreviation detection
# =============================================================================
def alias_to_flexible_pattern(alias: str) -> str:
    alias = normalize_spaces(alias)
    pat = re.escape(alias)
    pat = pat.replace(r"\ ", r"\s+")
    pat = re.sub(r"(\\\-|\-|‐|‒|–|—)", r"[-‐‒–—]", pat)
    return pat




def is_valid_pdf_abbreviation(value: str) -> bool:
    value = normalize_spaces(value).strip(" .;:[]{}")
    if not value:
        return False
    if len(value) > 24:
        return False
    if len(value.split()) > 3:
        return False
    if re.fullmatch(r"\d+", value):
        return False
    if re.fullmatch(r"\d{4}", value):
        return False


    # ccMA, PCA, 3-HP, L-DOPA など
    if re.fullmatch(r"[A-Za-z][A-Za-z0-9\-]{1,23}", value):
        return True
    if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9,\-_/]{1,23}", value):
        return True
    return False




def build_base_compound_patterns(compounds: list[dict[str, Any]]) -> list[dict[str, Any]]:
    patterns = []
    for compound in compounds:
        compound_id = compound.get("compound_id")
        canonical = compound.get("canonical_name")
        pubchem_cid = compound.get("pubchem_cid")
        chebi_id = compound.get("chebi_id")
        aliases = compound.get("aliases", [])
        if isinstance(aliases, str):
            aliases = [aliases]
        if not isinstance(aliases, list):
            aliases = []


        for alias in aliases:
            alias = normalize_spaces(alias)
            if not alias or not is_good_alias(alias):
                continue
            patterns.append(
                {
                    "compound_id": compound_id,
                    "canonical_name": canonical,
                    "pubchem_cid": pubchem_cid,
                    "chebi_id": chebi_id,
                    "alias": alias,
                    "pattern": make_alias_pattern(alias),
                    "alias_scope": "global",
                }
            )
    patterns.sort(key=lambda x: len(x["alias"]), reverse=True)
    return patterns




def load_existing_local_abbreviations_by_paper() -> dict[str, list[dict[str, Any]]]:
    """
    paper_local_abbreviations.json を「処理済み論文台帳」として読み込む。

    重要:
    - source_pdf がキーとして存在する論文は、再検出しない。
    - 値が [] の論文も「処理済み」とみなす。
    - 再検出したい場合は FORCE_REDETECT_LOCAL_ABBREVIATIONS=True にするか、
      対象論文のキーを paper_local_abbreviations.json から削除する。
    """
    if FORCE_REDETECT_LOCAL_ABBREVIATIONS:
        return {}

    path = Path(LOCAL_ABBREVIATIONS_JSON)
    if not path.exists():
        return {}

    try:
        data = read_json(path)
    except Exception as e:
        print(f"[local abbreviations] existing file could not be read. Start fresh: {path}: {e}")
        return {}

    if not isinstance(data, dict):
        print(f"[local abbreviations] existing file is not a dict. Start fresh: {path}")
        return {}

    out: dict[str, list[dict[str, Any]]] = {}
    invalid_items = 0

    for source_pdf, items in data.items():
        source_pdf = str(source_pdf)

        # [] でも「この論文は処理済み」として保持する。
        if items is None:
            out[source_pdf] = []
            continue

        if not isinstance(items, list):
            invalid_items += 1
            out[source_pdf] = []
            continue

        clean_items: list[dict[str, Any]] = []
        for item in items:
            if not isinstance(item, dict):
                invalid_items += 1
                continue
            row = dict(item)
            row["source_pdf"] = row.get("source_pdf") or source_pdf
            clean_items.append(row)

        out[source_pdf] = clean_items

    print(f"[local abbreviations] loaded registered papers={len(out)}, aliases={sum(len(v) for v in out.values())}")
    if invalid_items:
        print(f"[local abbreviations] ignored invalid entries={invalid_items}")

    return out



def detect_paper_local_abbreviations(
    json_paths: list[Path],
    compounds: list[dict[str, Any]],
) -> dict[str, list[dict[str, Any]]]:
    print("")
    print("=== Detect paper-local compound abbreviations ===")

    # 既に paper_local_abbreviations.json に source_pdf キーがある論文は処理済みとして扱う。
    existing_by_source = load_existing_local_abbreviations_by_paper()
    processed_sources = set(existing_by_source.keys())

    by_compound = {row["compound_id"]: row for row in compounds if row.get("compound_id")}
    base_patterns = []


    for row in by_compound.values():
        compound_id = row["compound_id"]
        base_aliases = []
        for key in ["canonical_name", "aliases_manual", "aliases_pubchem", "aliases_chebi", "aliases"]:
            value = row.get(key)
            if isinstance(value, str):
                base_aliases.append(value)
            elif isinstance(value, list):
                base_aliases.extend([str(x) for x in value])


        base_aliases = clean_aliases(base_aliases, max_keep=100)
        for alias in base_aliases:
            if len(alias) < 4:
                continue
            base_patterns.append(
                {
                    "compound_id": compound_id,
                    "alias": alias,
                    "pattern": re.compile(
                        rf"(?<![A-Za-z0-9]){alias_to_flexible_pattern(alias)}"
                        rf"(?![A-Za-z0-9])\s*\((?P<abbr>[^()]+)\)",
                        re.I,
                    ),
                }
            )


    base_patterns.sort(key=lambda x: len(x["alias"]), reverse=True)

    # 既存の登録内容を保持した上で、新規論文だけ追記する。
    local_by_source: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for source_pdf, items in existing_by_source.items():
        local_by_source[source_pdf] = list(items)

    seen = set()
    for source_pdf, items in local_by_source.items():
        for item in items:
            if not isinstance(item, dict):
                continue
            compound_id = item.get("compound_id")
            abbr = normalize_spaces(item.get("abbreviation", "")).lower()
            if compound_id and abbr:
                seen.add((source_pdf, compound_id, abbr))

    skipped_registered = 0
    processed_new = 0

    for json_path, text in iter_json_texts(json_paths):
        source_pdf = source_pdf_from_json_path(json_path)

        if source_pdf in processed_sources:
            skipped_registered += 1
            continue

        # abbreviation が1件も見つからなくても、この論文は処理済みとして [] で登録する。
        # これにより、次回以降に同じファイルを再スキャンしない。
        local_by_source.setdefault(source_pdf, [])
        processed_new += 1

        for item in base_patterns:
            compound_id = item["compound_id"]
            compound = by_compound.get(compound_id, {})
            for m in item["pattern"].finditer(text):
                abbr = normalize_spaces(m.group("abbr")).strip(" .;:[]{}")
                if not is_valid_pdf_abbreviation(abbr):
                    continue


                key = (source_pdf, compound_id, abbr.lower())
                if key in seen:
                    continue
                seen.add(key)


                local_by_source[source_pdf].append(
                    {
                        "source_pdf": source_pdf,
                        "compound_id": compound_id,
                        "canonical_name": compound.get("canonical_name"),
                        "pubchem_cid": compound.get("pubchem_cid"),
                        "chebi_id": compound.get("chebi_id"),
                        "abbreviation": abbr,
                        "defined_by": m.group(0),
                    }
                )


    out = {k: v for k, v in sorted(local_by_source.items())}
    write_json_atomic(LOCAL_ABBREVIATIONS_JSON, out)

    alias_count = sum(len(v) for v in out.values())
    print(f"[local abbreviations] skipped_registered_papers={skipped_registered}")
    print(f"[local abbreviations] newly_processed_papers={processed_new}")
    print(f"[local abbreviations] papers={len(out)}, aliases={alias_count}")
    print(f"[local abbreviations] json={LOCAL_ABBREVIATIONS_JSON}")
    return out



# =============================================================================
# Mention + aspect tagging
# =============================================================================
def make_alias_pattern(alias: str) -> re.Pattern:
    alias = normalize_spaces(alias)
    pat = alias_to_flexible_pattern(alias)
    return re.compile(rf"(?<![A-Za-z0-9]){pat}(?![A-Za-z0-9])", re.I)




def build_compound_patterns_for_source(
    *,
    global_patterns: list[dict[str, Any]],
    local_abbreviations: dict[str, list[dict[str, Any]]],
    source_pdf: str,
) -> list[dict[str, Any]]:
    patterns = list(global_patterns)
    for item in local_abbreviations.get(source_pdf, []):
        abbr = item.get("abbreviation", "")
        if not abbr:
            continue
        patterns.append(
            {
                "compound_id": item.get("compound_id"),
                "canonical_name": item.get("canonical_name"),
                "pubchem_cid": item.get("pubchem_cid"),
                "chebi_id": item.get("chebi_id"),
                "alias": abbr,
                "pattern": make_alias_pattern(abbr),
                "alias_scope": "paper_local",
            }
        )
    patterns.sort(key=lambda x: len(x["alias"]), reverse=True)
    return patterns




def find_compound_mentions(
    text: str,
    compound_patterns: list[dict[str, Any]],
) -> tuple[list[str], list[dict[str, Any]]]:
    text = normalize_spaces(text)
    if not text or not compound_patterns:
        return [], []


    by_compound: dict[str, dict[str, Any]] = {}
    for item in compound_patterns:
        if item["pattern"].search(text):
            compound_id = item["compound_id"]
            if not compound_id:
                continue
            if compound_id not in by_compound:
                by_compound[compound_id] = {
                    "compound_id": compound_id,
                    "canonical_name": item["canonical_name"],
                    "pubchem_cid": item.get("pubchem_cid"),
                    "chebi_id": item.get("chebi_id"),
                    "matched_aliases": set(),
                    "alias_scopes": set(),
                }
            by_compound[compound_id]["matched_aliases"].add(item["alias"])
            by_compound[compound_id]["alias_scopes"].add(item.get("alias_scope", "global"))


    mentioned_ids = sorted(by_compound.keys())
    detail = []
    for cid in mentioned_ids:
        v = by_compound[cid]
        detail.append(
            {
                "compound_id": v["compound_id"],
                "canonical_name": v["canonical_name"],
                "pubchem_cid": v.get("pubchem_cid"),
                "chebi_id": v.get("chebi_id"),
                "matched_aliases": sorted(v["matched_aliases"], key=str.lower),
                "alias_scopes": sorted(v["alias_scopes"]),
            }
        )
    return mentioned_ids, detail




def build_aspect_patterns() -> list[dict[str, Any]]:
    compiled = []
    for aspect in ASPECT_RULES:
        compiled.append(
            {
                "aspect_id": aspect["aspect_id"],
                "name": aspect["name"],
                "patterns": [{"raw": pat, "compiled": re.compile(pat, re.I)} for pat in aspect["patterns"]],
            }
        )
    return compiled




ASPECT_PATTERNS = build_aspect_patterns()




def find_candidate_aspects(text: str) -> list[dict[str, Any]]:
    text = normalize_spaces(text)
    if not text:
        return []


    out = []
    for aspect in ASPECT_PATTERNS:
        matched = []
        for p in aspect["patterns"]:
            if p["compiled"].search(text):
                matched.append(p["raw"])
        if matched:
            out.append(
                {
                    "aspect_id": aspect["aspect_id"],
                    "name": aspect["name"],
                    "matched_patterns": matched,
                }
            )
    return out




def enrich_chunk_tags(chunk: dict[str, Any], compound_patterns: list[dict[str, Any]]) -> dict[str, Any]:
    text = chunk.get("text", "")
    context_text = chunk.get("context_text", "")


    mentioned, mention_detail = find_compound_mentions(text, compound_patterns)
    context_mentioned, context_mention_detail = find_compound_mentions(context_text, compound_patterns)
    candidate_aspects = find_candidate_aspects(context_text or text)


    chunk["mentioned_compound_ids"] = mentioned
    chunk["compound_mentions"] = mention_detail
    chunk["context_mentioned_compound_ids"] = context_mentioned
    chunk["context_compound_mentions"] = context_mention_detail
    chunk["candidate_aspects"] = candidate_aspects
    return chunk




# =============================================================================
# Sentence split / chunking
# =============================================================================
_PLACEHOLDER_PREFIX = "§DOT"




def _protect_dots(text: str) -> tuple[str, dict[str, str]]:
    repl: dict[str, str] = {}
    counter = 0


    def put(match: re.Match) -> str:
        nonlocal counter
        key = f"{_PLACEHOLDER_PREFIX}{counter}§"
        repl[key] = match.group(0)
        counter += 1
        return key


    protected = text
    protected = re.sub(r"\b\d+\.\d+\b", put, protected)


    abbrev_patterns = [
        r"\bi\.e\.", r"\be\.g\.", r"\bcf\.", r"\bvs\.", r"\bet al\.",
        r"\bFig\.", r"\bFigs\.", r"\bEq\.", r"\bEqs\.", r"\bRef\.", r"\bRefs\.",
        r"\bNo\.", r"\bDr\.", r"\bProf\.", r"\bInc\.", r"\bLtd\.", r"\bCo\.",
        r"\bsp\.", r"\bspp\.", r"\bapprox\.", r"\bca\.",
        r"\bvol\.", r"\bpp\.", r"\bp\.", r"\bmin\.", r"\bmax\.",
        r"\bSt\.", r"\bNo\.", r"\bNos\.", r"\bU\.S\.", r"\bU\.K\.",
    ]
    for pat in abbrev_patterns:
        protected = re.sub(pat, put, protected, flags=re.I)


    protected = re.sub(r"\b(?:[A-Z]\.){2,}", put, protected)
    protected = re.sub(r"\b[A-Z]\.\s+(?=[a-z]{2,})", put, protected)
    protected = re.sub(r"\b[A-Z]\.(?=\s+[A-Z]\.)", put, protected)
    return protected, repl




def _restore_dots(text: str, repl: dict[str, str]) -> str:
    for key, value in repl.items():
        text = text.replace(key, value)
    return text




def split_sentences(text: str) -> list[str]:
    text = normalize_spaces(text)
    if not text:
        return []
    text = re.sub(r"\s*\n\s*", " ", text)
    protected, repl = _protect_dots(text)
    # 文境界は、基本的に「ピリオド + 空白 + 大文字」で判定する。
    # 事前に _protect_dots() で e.g., i.e., Fig., et al. などを保護しているため、
    # 略語のピリオドによる過分割を避けやすい。
    parts = re.split(
        r'(?<=\.)\s+(?=(?:["“”‘’\'(\[])?[A-Z])',
        protected,
    )
    sentences = []
    for part in parts:
        s = _restore_dots(part, repl)
        s = normalize_spaces(s)
        if s:
            sentences.append(s)
    return sentences




def split_table_lines(text: str) -> list[str]:
    lines = []
    for line in re.split(r"\n+", text):
        line = normalize_spaces(line)
        if line:
            lines.append(line)
    return lines




def chunk_text_record(
    *,
    paper_id: str,
    record: dict[str, Any],
    source_json: str,
    source_pdf: str,
    compound_patterns: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    sentences = split_sentences(record.get("text", ""))
    if not sentences:
        return []


    chunks = []
    order = int(record.get("order", 0))


    for start in range(0, len(sentences), WINDOW_SENTENCES):
        body_sentences = sentences[start:start + WINDOW_SENTENCES]
        if not body_sentences:
            continue


        context_start = max(0, start - PREV_CONTEXT_SENTENCES)
        context_sentences = sentences[context_start:start + WINDOW_SENTENCES]
        chunk_text = " ".join(body_sentences)
        context_text = " ".join(context_sentences)


        if len(chunk_text) < MIN_CHARS:
            continue


        chunk_index = len(chunks)
        chunk_id = (
            f"{paper_id}_r{order:05d}_c{chunk_index:03d}_"
            f"{stable_id(source_json, str(order), str(start), length=8)}"
        )


        chunk = {
            "chunk_id": chunk_id,
            "paper_id": paper_id,
            "source_pdf": source_pdf,
            "source_json": source_json,
            "source_record_order": order,
            "source_type": record.get("source_type", ""),
            "section": record.get("section"),
            "page_start": record.get("page_start"),
            "page_end": record.get("page_end"),
            "sentence_start": start,
            "sentence_end": start + len(body_sentences) - 1,
            "text": chunk_text,
            "context_text": context_text,
            "context_sentence_start": context_start,
            "context_sentence_end": start + len(body_sentences) - 1,
        }
        chunks.append(enrich_chunk_tags(chunk, compound_patterns))


    return chunks




def chunk_table_record(
    *,
    paper_id: str,
    record: dict[str, Any],
    source_json: str,
    source_pdf: str,
    compound_patterns: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    text = record.get("text", "")
    lines = split_table_lines(text)
    if not lines:
        text = normalize_spaces(text)
        if not text:
            return []
        lines = [text]


    chunks = []
    order = int(record.get("order", 0))
    current_lines = []
    current_len = 0


    def flush() -> None:
        nonlocal current_lines, current_len
        if not current_lines:
            return


        chunk_index = len(chunks)
        chunk_id = (
            f"{paper_id}_r{order:05d}_t{chunk_index:03d}_"
            f"{stable_id(source_json, str(order), 'table', str(chunk_index), length=8)}"
        )
        chunk_text = "\n".join(current_lines)
        if len(chunk_text) < MIN_CHARS:
            current_lines = []
            current_len = 0
            return


        chunk = {
            "chunk_id": chunk_id,
            "paper_id": paper_id,
            "source_pdf": source_pdf,
            "source_json": source_json,
            "source_record_order": order,
            "source_type": record.get("source_type", "table_text"),
            "section": record.get("section"),
            "page_start": record.get("page_start"),
            "page_end": record.get("page_end"),
            "sentence_start": None,
            "sentence_end": None,
            "text": chunk_text,
            "context_text": chunk_text,
            "context_sentence_start": None,
            "context_sentence_end": None,
        }
        chunks.append(enrich_chunk_tags(chunk, compound_patterns))


        if TABLE_OVERLAP_LINES > 0:
            current_lines = current_lines[-TABLE_OVERLAP_LINES:]
            current_len = sum(len(x) for x in current_lines)
        else:
            current_lines = []
            current_len = 0


    for line in lines:
        next_len = current_len + len(line) + 1
        if current_lines and next_len > TABLE_MAX_CHARS:
            flush()
        current_lines.append(line)
        current_len += len(line) + 1


    if current_lines:
        if not chunks or "\n".join(current_lines) != chunks[-1]["text"]:
            if len(current_lines) > TABLE_OVERLAP_LINES or not chunks:
                flush()


    return chunks




def chunk_record(
    *,
    paper_id: str,
    record: dict[str, Any],
    source_json: str,
    source_pdf: str,
    compound_patterns: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    source_type = record.get("source_type", "")
    if source_type in TABLE_SOURCE_TYPES:
        return chunk_table_record(
            paper_id=paper_id,
            record=record,
            source_json=source_json,
            source_pdf=source_pdf,
            compound_patterns=compound_patterns,
        )
    return chunk_text_record(
        paper_id=paper_id,
        record=record,
        source_json=source_json,
        source_pdf=source_pdf,
        compound_patterns=compound_patterns,
    )




def chunk_extracted_json(
    json_path: Path,
    global_patterns: list[dict[str, Any]],
    local_abbreviations: dict[str, list[dict[str, Any]]],
    paper_metadata_by_source: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    obj = read_json(json_path)
    paper = obj.get("paper", {})
    if not isinstance(paper, dict):
        paper = {}


    raw_source_pdf = obj.get("source_pdf") or paper.get("source_pdf") or json_path.stem
    source_pdf = source_pdf_from_any(raw_source_pdf, json_path.stem)
    paper_meta = paper_metadata_by_source.get(source_pdf, {})
    paper_id = paper_meta.get("paper_id") or paper.get("paper_id") or make_fallback_paper_id(source_pdf, paper.get("title", ""))


    title = paper_meta.get("title") or paper.get("title", "") or ""
    keywords = paper.get("keywords", []) or []
    if not isinstance(keywords, list):
        keywords = []


    paper_out = {
        "paper_id": paper_id,
        "source_pdf": source_pdf,
        "title": title,
        "abstract": paper.get("abstract", ""),
        "keywords": keywords,
        "doi": paper_meta.get("doi", ""),
        "doi_url": paper_meta.get("doi_url", ""),
        "source_url": paper_meta.get("source_url", ""),
    }


    compound_patterns = build_compound_patterns_for_source(
        global_patterns=global_patterns,
        local_abbreviations=local_abbreviations,
        source_pdf=source_pdf,
    )


    chunks: list[dict[str, Any]] = []
    for record in obj.get("records", []):
        if not isinstance(record, dict):
            continue
        chunks.extend(
            chunk_record(
                paper_id=paper_id,
                record=record,
                source_json=str(json_path),
                source_pdf=source_pdf,
                compound_patterns=compound_patterns,
            )
        )


    chunks.sort(
        key=lambda x: (
            int(x.get("source_record_order", 0)),
            -1 if x.get("sentence_start") is None else int(x.get("sentence_start")),
        )
    )


    for i, chunk in enumerate(chunks):
        chunk["order"] = i
        chunk["paper_title"] = paper_out.get("title", "")
        chunk["paper_keywords"] = paper_out.get("keywords", [])
        chunk["doi"] = paper_out.get("doi", "")
        chunk["doi_url"] = paper_out.get("doi_url", "")
        chunk["source_url"] = paper_out.get("source_url", "")
        chunk["chunk_created_at"] = now_utc_iso()


    for i, chunk in enumerate(chunks):
        chunk["prev_chunk_id"] = chunks[i - 1]["chunk_id"] if i > 0 else None
        chunk["next_chunk_id"] = chunks[i + 1]["chunk_id"] if i < len(chunks) - 1 else None


    return {"paper": paper_out, "chunk_count": len(chunks), "chunks": chunks}




# =============================================================================
# Parallel chunking workers
# =============================================================================
_WORKER_GLOBAL_PATTERNS: list[dict[str, Any]] | None = None
_WORKER_LOCAL_ABBREVIATIONS: dict[str, list[dict[str, Any]]] | None = None
_WORKER_PAPER_METADATA_BY_SOURCE: dict[str, dict[str, Any]] | None = None




def get_chunk_worker_count(json_count: int) -> int:
    """チャンク化＋アノテーションのワーカー数を決める。"""
    if not PARALLEL_CHUNKING:
        return 1


    if json_count <= 1:
        return 1


    if CHUNK_WORKERS > 0:
        return max(1, min(CHUNK_WORKERS, json_count))


    cpu_count = os.cpu_count() or 1
    auto = max(1, cpu_count - 1)
    auto = min(auto, MAX_AUTO_CHUNK_WORKERS)
    return max(1, min(auto, json_count))




def _init_chunk_worker(
    compounds: list[dict[str, Any]],
    local_abbreviations: dict[str, list[dict[str, Any]]],
    paper_metadata_by_source: dict[str, dict[str, Any]],
) -> None:
    """
    各worker内で一度だけglobal compound patternを構築する。
    毎ファイルごとに巨大な正規表現リストを作り直さないための初期化。
    """
    global _WORKER_GLOBAL_PATTERNS
    global _WORKER_LOCAL_ABBREVIATIONS
    global _WORKER_PAPER_METADATA_BY_SOURCE


    _WORKER_GLOBAL_PATTERNS = build_base_compound_patterns(compounds)
    _WORKER_LOCAL_ABBREVIATIONS = local_abbreviations
    _WORKER_PAPER_METADATA_BY_SOURCE = paper_metadata_by_source




def _chunk_extracted_json_worker(json_path_str: str) -> dict[str, Any]:
    """ProcessPoolExecutorから呼ぶ1ファイル処理。"""
    if _WORKER_GLOBAL_PATTERNS is None:
        raise RuntimeError("Worker global patterns are not initialized.")
    if _WORKER_LOCAL_ABBREVIATIONS is None:
        raise RuntimeError("Worker local abbreviations are not initialized.")
    if _WORKER_PAPER_METADATA_BY_SOURCE is None:
        raise RuntimeError("Worker paper metadata is not initialized.")


    return chunk_extracted_json(
        json_path=Path(json_path_str),
        global_patterns=_WORKER_GLOBAL_PATTERNS,
        local_abbreviations=_WORKER_LOCAL_ABBREVIATIONS,
        paper_metadata_by_source=_WORKER_PAPER_METADATA_BY_SOURCE,
    )




def log_chunk_result(result: dict[str, Any], local_abbreviations: dict[str, list[dict[str, Any]]]) -> None:
    """1論文分のチャンク処理ログを出す。"""
    paper = result["paper"]
    source_pdf = paper["source_pdf"]
    chunks = result["chunks"]


    counts = Counter(c.get("source_type", "") for c in chunks)
    aspect_count = sum(1 for c in chunks if c.get("candidate_aspects"))
    compound_count = sum(
        1 for c in chunks
        if c.get("mentioned_compound_ids") or c.get("context_mentioned_compound_ids")
    )
    local_alias_count = len(local_abbreviations.get(source_pdf, []))


    print(
        f"[chunk] {source_pdf}: chunks={result['chunk_count']}, "
        f"main_text={counts.get('main_text', 0)}, "
        f"abstract={counts.get('abstract', 0)}, "
        f"figure_caption={counts.get('figure_caption', 0)}, "
        f"table_text={counts.get('table_text', 0)}, "
        f"aspect_tagged={aspect_count}, "
        f"compound_tagged={compound_count}, "
        f"local_aliases={local_alias_count}"
    )




def chunk_all_jsons(
    *,
    json_paths: list[Path],
    compounds: list[dict[str, Any]],
    local_abbreviations: dict[str, list[dict[str, Any]]],
    paper_metadata_by_source: dict[str, dict[str, Any]],
) -> tuple[list[dict[str, Any]], set[str]]:
    """
    全JSONをチャンク化＋アノテーションする。
    ワーカー数が1なら従来どおり逐次処理し、2以上ならファイル単位で並列処理する。
    """
    worker_count = get_chunk_worker_count(len(json_paths))
    print(f"[chunk] workers={worker_count}")


    new_chunks: list[dict[str, Any]] = []
    processed_sources: set[str] = set()


    if worker_count <= 1:
        global_patterns = build_base_compound_patterns(compounds)


        for json_path in json_paths:
            result = chunk_extracted_json(
                json_path=json_path,
                global_patterns=global_patterns,
                local_abbreviations=local_abbreviations,
                paper_metadata_by_source=paper_metadata_by_source,
            )
            paper = result["paper"]
            processed_sources.add(paper["source_pdf"])
            new_chunks.extend(result["chunks"])
            log_chunk_result(result, local_abbreviations)


        return new_chunks, processed_sources


    # 並列処理。各workerでcompound regexを一度だけ構築する。
    completed = 0
    with ProcessPoolExecutor(
        max_workers=worker_count,
        initializer=_init_chunk_worker,
        initargs=(compounds, local_abbreviations, paper_metadata_by_source),
    ) as executor:
        futures = {
            executor.submit(_chunk_extracted_json_worker, str(path)): path
            for path in json_paths
        }


        for future in as_completed(futures):
            json_path = futures[future]
            try:
                result = future.result()
            except Exception as e:
                raise RuntimeError(f"Chunking failed: {json_path}: {e}") from e


            paper = result["paper"]
            processed_sources.add(paper["source_pdf"])
            new_chunks.extend(result["chunks"])
            completed += 1


            log_chunk_result(result, local_abbreviations)


            if completed % CHUNK_PROGRESS_EVERY == 0 or completed == len(json_paths):
                print(f"[chunk progress] {completed}/{len(json_paths)} files done")


    return new_chunks, processed_sources




def load_existing_chunks(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    return list(read_jsonl(path))




def merge_chunks_by_source(
    *,
    existing_chunks: list[dict[str, Any]],
    new_chunks: list[dict[str, Any]],
    processed_sources: set[str],
) -> list[dict[str, Any]]:
    kept_old = [row for row in existing_chunks if row.get("source_pdf") not in processed_sources]
    merged = kept_old + new_chunks
    merged.sort(
        key=lambda x: (
            str(x.get("source_pdf", "")),
            int(x.get("order", 0) or 0),
            str(x.get("chunk_id", "")),
        )
    )
    return merged




# =============================================================================
# Main
# =============================================================================
def main() -> None:
    Path(COMPOUND_DIR).mkdir(parents=True, exist_ok=True)
    Path(CHUNKS_DIR).mkdir(parents=True, exist_ok=True)
    Path(CHEBI_CACHE_DIR).mkdir(parents=True, exist_ok=True)


    print("=== Step 1: Load extracted JSON ===")
    json_paths = get_json_paths(INPUT_JSON_DIR, recursive=RECURSIVE)
    print(f"[input] json files={len(json_paths)}")


    paper_metadata_by_source = load_paper_metadata()
    print(f"[metadata] papers={len(paper_metadata_by_source)}")


    print("")
    print("=== Step 2: Build compound dictionary from text candidates + PubChem + ChEBI ===")
    compounds = build_or_update_compound_dictionary(json_paths)


    print("")
    print("=== Step 3: Detect paper-local abbreviations ===")
    local_abbreviations = detect_paper_local_abbreviations(json_paths, compounds)


    print("")
    print("=== Step 4: Chunking + compound/aspect tagging ===")
    new_chunks, processed_sources = chunk_all_jsons(
        json_paths=json_paths,
        compounds=compounds,
        local_abbreviations=local_abbreviations,
        paper_metadata_by_source=paper_metadata_by_source,
    )


    print("")
    print("=== Step 5: Merge into master chunks JSONL ===")
    master_path = Path(OUTPUT_CHUNKS_JSONL)
    existing_chunks = load_existing_chunks(master_path)
    merged_chunks = merge_chunks_by_source(
        existing_chunks=existing_chunks,
        new_chunks=new_chunks,
        processed_sources=processed_sources,
    )
    write_jsonl_atomic(master_path, merged_chunks)


    counts_by_source_type = Counter(c.get("source_type", "unknown") for c in merged_chunks)
    counts_by_source_pdf = Counter(c.get("source_pdf", "unknown") for c in merged_chunks)
    compound_tagged_total = sum(
        1 for c in merged_chunks
        if c.get("mentioned_compound_ids") or c.get("context_mentioned_compound_ids")
    )


    manifest = {
        "input_json_dir": INPUT_JSON_DIR,
        "output_chunks_jsonl": OUTPUT_CHUNKS_JSONL,
        "compound_dictionary_json": COMPOUND_DICTIONARY_JSON,
        "compound_review_csv": COMPOUND_REVIEW_CSV,
        "compound_candidate_inventory_json": COMPOUND_CANDIDATE_INVENTORY_JSON,
        "compound_candidate_extraction_manifest_json": COMPOUND_CANDIDATE_EXTRACTION_MANIFEST_JSON,
        "compound_candidates_csv": COMPOUND_CANDIDATES_CSV,
        "compound_resolution_csv": COMPOUND_RESOLUTION_CSV,
        "local_abbreviations_json": LOCAL_ABBREVIATIONS_JSON,
        "pubchem_cache_json": PUBCHEM_CACHE_JSON,
        "chebi_obo_gz": CHEBI_OBO_GZ,
        "chebi_index_json": CHEBI_INDEX_JSON,
        "processed_source_count": len(processed_sources),
        "processed_sources": sorted(processed_sources),
        "chunk_workers": get_chunk_worker_count(len(json_paths)),
        "new_chunk_count": len(new_chunks),
        "total_chunk_count": len(merged_chunks),
        "compound_tagged_total": compound_tagged_total,
        "counts_by_source_type": dict(counts_by_source_type),
        "counts_by_source_pdf": dict(counts_by_source_pdf),
        "updated_at": now_utc_iso(),
    }
    write_json_atomic(OUTPUT_CHUNK_MANIFEST_JSON, manifest)


    print(f"[chunks] output={OUTPUT_CHUNKS_JSONL}")
    print(f"[chunks] manifest={OUTPUT_CHUNK_MANIFEST_JSON}")
    print(f"[chunks] new_chunks={len(new_chunks)}")
    print(f"[chunks] total_chunks={len(merged_chunks)}")
    print(f"[chunks] compound_tagged_total={compound_tagged_total}")


    print("")
    print("=== Done ===")




if __name__ == "__main__":
    main()