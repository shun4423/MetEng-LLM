from __future__ import annotations


import json
import os
import re
from collections import defaultdict
from pathlib import Path
from typing import Any


from neo4j import GraphDatabase




# =============================================================================
# 05: Import embedded chunks into Neo4j
# =============================================================================
# 目的:
# - embedding付きチャンクJSONLをNeo4jに投入する
# - Paper / Chunk / Compound / Organism / Aspect ノードを作る
# - 検索用に Chunk.embedding と Chunk.*_ids を保持する
# - グラフ関係は必要最小限にする
#
# グラフ構成:
#   (:Paper)-[:HAS_CHUNK]->(:Chunk)
#   (:Chunk)-[:NEXT]->(:Chunk)
#   (:Chunk)-[:MENTIONS_COMPOUND]->(:Compound)
#   (:Chunk)-[:CONTEXT_MENTIONS_COMPOUND]->(:Compound)
#   (:Chunk)-[:MENTIONS_ORGANISM]->(:Organism)
#   (:Chunk)-[:RELEVANT_TO]->(:Aspect)
#
# 検索の本質:
#   生物種 / 化合物 / Aspectでフィルター
#   ↓
#   Chunk.embedding(context_text由来) でベクトル検索
#   ↓
#   Paper metadata + DOI link付きで返す




# =============================================================================
# VSCode実行用 設定
# =============================================================================
os.chdir(Path(__file__).resolve().parent)


# Neo4j接続情報
NEO4J_URI = os.getenv("NEO4J_URI", "bolt://localhost:7687")
NEO4J_USER = os.getenv("NEO4J_USER", "neo4j")
NEO4J_PASSWORD = os.getenv("NEO4J_PASSWORD")
NEO4J_DATABASE = os.getenv("NEO4J_DATABASE", "neo4j")


# 入力ファイル
# 空文字なら Config/embedding_manifest.json の output_jsonl を使う
EMBEDDINGS_JSONL = os.getenv("EMBEDDINGS_JSONL", "")


EMBEDDING_MANIFEST_JSON = "Config/embedding_manifest.json"
COMPOUND_DICTIONARY_JSON = "Config/Compounds/compound_dictionary_auto.json"
ORGANISM_DICTIONARY_JSON = "Config/Organisms/organism_dictionary_auto.json"


IMPORT_MANIFEST_JSON = "Config/Neo4j/neo4j_import_manifest.json"


# DB全削除してから入れる場合だけ True
# 既存DBを消すので通常は False
RESET_DATABASE = os.getenv("NEO4J_RESET_DATABASE", "false").strip().lower() == "true"


# JSONLに存在しないChunkをNeo4jから削除する場合だけ True
# master JSONLを常に全件持っている運用なら Trueでもよい
# ただし安全のため初期値は False
SYNC_DELETE_MISSING_CHUNKS = os.getenv("NEO4J_SYNC_DELETE_MISSING_CHUNKS", "false").strip().lower() == "true"


# Vector index
VECTOR_INDEX_NAME = "chunk_embedding_vector_index"
RECREATE_VECTOR_INDEX = os.getenv("NEO4J_RECREATE_VECTOR_INDEX", "false").strip().lower() == "true"


# Batch size
BATCH_SIZE_NODES = 300
BATCH_SIZE_RELS = 1000




# =============================================================================
# Aspect定義
# =============================================================================
ASPECTS = [
    {
        "aspect_id": "overexpression_of_key_genes",
        "name": "Overexpression of Key Genes",
    },
    {
        "aspect_id": "gene_deletion",
        "name": "Gene Deletion",
    },
    {
        "aspect_id": "precursor_supply_pathway_optimization",
        "name": "Precursor Supply Pathway Optimization",
    },
    {
        "aspect_id": "cofactor_balancing",
        "name": "Cofactor Balancing",
    },
    {
        "aspect_id": "transporter_engineering",
        "name": "Transporter Engineering",
    },
    {
        "aspect_id": "promoter_rbs_optimization",
        "name": "Promoter / RBS Optimization",
    },
    {
        "aspect_id": "fermentation_parameter_optimization",
        "name": "Fermentation Parameter Optimization",
    },
    {
        "aspect_id": "metabolic_flux_analysis_modeling",
        "name": "Metabolic Flux Analysis & Modeling",
    },
    {
        "aspect_id": "heterologous_expression_system",
        "name": "Heterologous Expression System",
    },
    {
        "aspect_id": "byproduct_reduction_pathway_control",
        "name": "Byproduct Reduction / Pathway Control",
    },
]




# =============================================================================
# 基本I/O
# =============================================================================
def normalize_spaces(text: Any) -> str:
    if text is None:
        return ""


    text = str(text).replace("\u00ad", "")
    text = text.replace("\u200b", "")
    text = text.replace("\xa0", " ")
    text = re.sub(r"[ \t\r\n]+", " ", text)
    return text.strip()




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




def read_jsonl(path: str | Path) -> list[dict[str, Any]]:
    path = Path(path)
    rows = []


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
                rows.append(row)


    return rows




def batched(items: list[Any], batch_size: int):
    for i in range(0, len(items), batch_size):
        yield items[i:i + batch_size]




def unique_keep_order(values: list[Any]) -> list[str]:
    seen = set()
    out = []


    for v in values:
        if v is None:
            continue


        if isinstance(v, (dict, list)):
            continue


        s = normalize_spaces(v)


        if not s:
            continue


        key = s.lower()


        if key in seen:
            continue


        seen.add(key)
        out.append(s)


    return out




def as_int_or_none(value: Any) -> int | None:
    if value is None or value == "":
        return None


    try:
        return int(value)
    except Exception:
        return None




def as_float_or_none(value: Any) -> float | None:
    if value is None or value == "":
        return None


    try:
        return float(value)
    except Exception:
        return None




def as_bool_or_none(value: Any) -> bool | None:
    if isinstance(value, bool):
        return value
    return None




def as_float_list(value: Any) -> list[float]:
    if not isinstance(value, list):
        return []


    out = []


    for x in value:
        try:
            out.append(float(x))
        except Exception:
            pass


    return out




def clean_neo4j_props(props: dict[str, Any]) -> dict[str, Any]:
    """
    Neo4j propertyにできる型だけ残す。
    Neo4j propertyで許されるのは、基本型 or 基本型のlist。
    dictやlist[dict]は入れない。
    """
    cleaned = {}


    for key, value in props.items():
        if value is None:
            continue


        if isinstance(value, (str, int, float, bool)):
            cleaned[key] = value
            continue


        if isinstance(value, list):
            simple_values = []


            for x in value:
                if isinstance(x, (str, int, float, bool)):
                    simple_values.append(x)
                elif x is not None and not isinstance(x, (dict, list)):
                    simple_values.append(str(x))


            cleaned[key] = simple_values
            continue


        # dictなどはNeo4j propertyにできないので除外
        continue


    return cleaned




def is_missing_title(title: Any) -> bool:
    title = normalize_spaces(title)


    if not title:
        return True


    low = title.lower()


    if low in {
        "missing",
        "no_title",
        "no title",
        "none",
        "null",
        "untitled",
        "unknown",
    }:
        return True


    return False




def safe_title(title: Any, source_pdf: Any) -> str:
    source_pdf = normalize_spaces(source_pdf)


    if is_missing_title(title):
        return source_pdf or "unknown_title"


    return normalize_spaces(title)




def get_embeddings_jsonl_path() -> Path:
    if EMBEDDINGS_JSONL:
        path = Path(EMBEDDINGS_JSONL)
        if not path.exists():
            raise FileNotFoundError(f"EMBEDDINGS_JSONL が見つかりません: {path}")
        return path


    manifest_path = Path(EMBEDDING_MANIFEST_JSON)
    if not manifest_path.exists():
        raise FileNotFoundError(
            f"{EMBEDDING_MANIFEST_JSON} が見つかりません。"
            "04_embed_chunks.py を実行してから、05を実行してください。"
        )


    manifest = read_json(manifest_path)
    output_jsonl = manifest.get("output_jsonl")


    if not output_jsonl:
        raise ValueError(f"{EMBEDDING_MANIFEST_JSON} に output_jsonl がありません。")


    path = Path(output_jsonl)
    if not path.exists():
        raise FileNotFoundError(f"embedding JSONL が見つかりません: {path}")


    return path




def infer_embedding_dim(rows: list[dict[str, Any]], manifest: dict[str, Any] | None = None) -> int:
    if manifest:
        dim = manifest.get("embedding_dim")
        if dim:
            return int(dim)


    for row in rows:
        dim = row.get("embedding_dim")
        if dim:
            return int(dim)


        embedding = row.get("embedding")
        if isinstance(embedding, list) and embedding:
            return len(embedding)


    raise ValueError("embedding_dim を推定できませんでした。")




def load_embedding_manifest() -> dict[str, Any]:
    path = Path(EMBEDDING_MANIFEST_JSON)


    if not path.exists():
        return {}


    data = read_json(path)


    if isinstance(data, dict):
        return data


    return {}




# =============================================================================
# 入力変換
# =============================================================================
def extract_compound_ids_from_mentions(mentions: Any) -> list[str]:
    ids = []


    if not isinstance(mentions, list):
        return ids


    for m in mentions:
        if isinstance(m, dict) and m.get("compound_id"):
            ids.append(str(m["compound_id"]))


    return unique_keep_order(ids)




def extract_organism_ids_from_mentions(mentions: Any) -> list[str]:
    ids = []


    if not isinstance(mentions, list):
        return ids


    for m in mentions:
        if isinstance(m, dict) and m.get("organism_id"):
            ids.append(str(m["organism_id"]))


    return unique_keep_order(ids)




def extract_organism_tax_ids_from_mentions(mentions: Any) -> list[int]:
    ids = []


    if not isinstance(mentions, list):
        return ids


    for m in mentions:
        if isinstance(m, dict) and m.get("tax_id") is not None:
            tax_id = as_int_or_none(m.get("tax_id"))
            if tax_id is not None:
                ids.append(tax_id)


    # int用のunique
    seen = set()
    out = []
    for x in ids:
        if x not in seen:
            seen.add(x)
            out.append(x)


    return out




def extract_aspect_ids(candidate_aspects: Any) -> list[str]:
    ids = []


    if not isinstance(candidate_aspects, list):
        return ids


    for a in candidate_aspects:
        if isinstance(a, dict) and a.get("aspect_id"):
            ids.append(str(a["aspect_id"]))


    return unique_keep_order(ids)




def paper_props_from_chunk(row: dict[str, Any]) -> dict[str, Any]:
    source_pdf = normalize_spaces(row.get("source_pdf") or "unknown_source")
    paper_id = normalize_spaces(row.get("paper_id") or f"paper:{source_pdf}")


    title = safe_title(row.get("paper_title"), source_pdf)


    keywords = row.get("paper_keywords", [])
    if isinstance(keywords, str):
        keywords = [keywords]
    if not isinstance(keywords, list):
        keywords = []


    props = {
        "paper_id": paper_id,
        "source_pdf": source_pdf,
        "title": title,
        "keywords": unique_keep_order(keywords),
        "doi": normalize_spaces(row.get("doi")),
        "doi_url": normalize_spaces(row.get("doi_url")),
        "source_url": normalize_spaces(row.get("source_url") or row.get("doi_url")),
    }


    return clean_neo4j_props(props)




def chunk_props(row: dict[str, Any]) -> dict[str, Any]:
    chunk_id = normalize_spaces(row.get("chunk_id"))
    if not chunk_id:
        raise ValueError("chunk_id がない行があります。")


    source_pdf = normalize_spaces(row.get("source_pdf") or "unknown_source")
    paper_id = normalize_spaces(row.get("paper_id") or f"paper:{source_pdf}")


    embedding = as_float_list(row.get("embedding"))
    if not embedding:
        raise ValueError(f"embedding が空です: chunk_id={chunk_id}")


    compound_ids = unique_keep_order(
        row.get("mentioned_compound_ids", [])
        + extract_compound_ids_from_mentions(row.get("compound_mentions"))
    )


    context_compound_ids = unique_keep_order(
        row.get("context_mentioned_compound_ids", [])
        + extract_compound_ids_from_mentions(row.get("context_compound_mentions"))
    )


    all_compound_ids = unique_keep_order(compound_ids + context_compound_ids)


    organism_ids = extract_organism_ids_from_mentions(row.get("organism_mentions"))
    organism_tax_ids = extract_organism_tax_ids_from_mentions(row.get("organism_mentions"))
    aspect_ids = extract_aspect_ids(row.get("candidate_aspects"))


    props = {
        "chunk_id": chunk_id,
        "paper_id": paper_id,
        "source_pdf": source_pdf,
        "source_json": normalize_spaces(row.get("source_json")),
        "source_record_order": as_int_or_none(row.get("source_record_order")),
        "source_type": normalize_spaces(row.get("source_type")),
        "section": normalize_spaces(row.get("section")),
        "page_start": as_int_or_none(row.get("page_start")),
        "page_end": as_int_or_none(row.get("page_end")),
        "order": as_int_or_none(row.get("order")),
        "sentence_start": as_int_or_none(row.get("sentence_start")),
        "sentence_end": as_int_or_none(row.get("sentence_end")),
        "context_sentence_start": as_int_or_none(row.get("context_sentence_start")),
        "context_sentence_end": as_int_or_none(row.get("context_sentence_end")),
        "text": normalize_spaces(row.get("text")),
        "context_text": normalize_spaces(row.get("context_text")),
        "paper_title": safe_title(row.get("paper_title"), source_pdf),
        "doi": normalize_spaces(row.get("doi")),
        "doi_url": normalize_spaces(row.get("doi_url")),
        "source_url": normalize_spaces(row.get("source_url") or row.get("doi_url")),
        "prev_chunk_id": normalize_spaces(row.get("prev_chunk_id")),
        "next_chunk_id": normalize_spaces(row.get("next_chunk_id")),
        "embedding": embedding,
        "embedding_model": normalize_spaces(row.get("embedding_model")),
        "embedding_model_slug": normalize_spaces(row.get("embedding_model_slug")),
        "embedding_dim": as_int_or_none(row.get("embedding_dim")),
        "embedding_text_field": normalize_spaces(row.get("embedding_text_field")),
        "embedding_input_sha1": normalize_spaces(row.get("embedding_input_sha1")),
        "embedding_normalized": as_bool_or_none(row.get("embedding_normalized")),
        "embedding_created_at": normalize_spaces(row.get("embedding_created_at")),
        "compound_ids": compound_ids,
        "context_compound_ids": context_compound_ids,
        "all_compound_ids": all_compound_ids,
        "organism_ids": organism_ids,
        "organism_tax_ids": organism_tax_ids,
        "aspect_ids": aspect_ids,
    }


    return clean_neo4j_props(props)




def load_compound_nodes() -> list[dict[str, Any]]:
    path = Path(COMPOUND_DICTIONARY_JSON)


    if not path.exists():
        print(f"[warning] compound dictionary not found: {path}")
        return []


    data = read_json(path)


    if not isinstance(data, list):
        raise ValueError(f"compound dictionary must be list: {path}")


    rows = []


    for item in data:
        if not isinstance(item, dict):
            continue


        compound_id = item.get("compound_id")


        if not compound_id:
            if item.get("pubchem_cid"):
                compound_id = f"pubchem:{item['pubchem_cid']}"
            elif item.get("chebi_id"):
                compound_id = f"chebi:{item['chebi_id']}"
            else:
                continue


        aliases = item.get("aliases", [])
        if isinstance(aliases, str):
            aliases = [aliases]
        if not isinstance(aliases, list):
            aliases = []


        props = {
            "compound_id": str(compound_id),
            "canonical_name": normalize_spaces(item.get("canonical_name")),
            "source": normalize_spaces(item.get("source")),
            "pubchem_cid": as_int_or_none(item.get("pubchem_cid")),
            "chebi_id": normalize_spaces(item.get("chebi_id")),
            "pubchem_url": normalize_spaces(item.get("pubchem_url")),
            "chebi_url": normalize_spaces(item.get("chebi_url")),
            "pubchem_iupac_name": normalize_spaces(item.get("pubchem_iupac_name")),
            "iupac_name": normalize_spaces(item.get("iupac_name")),
            "inchi_key": normalize_spaces(item.get("inchi_key")),
            "canonical_smiles": normalize_spaces(item.get("canonical_smiles")),
            "isomeric_smiles": normalize_spaces(item.get("isomeric_smiles")),
            "molecular_formula": normalize_spaces(item.get("molecular_formula")),
            "molecular_weight": as_float_or_none(item.get("molecular_weight")),
            "aliases": unique_keep_order(aliases),
            "aliases_manual": unique_keep_order(item.get("aliases_manual", [])),
            "aliases_pdf": unique_keep_order(item.get("aliases_pdf", [])),
            "aliases_pubchem": unique_keep_order(item.get("aliases_pubchem", [])),
            "aliases_chebi": unique_keep_order(item.get("aliases_chebi", [])),
            "query_names": unique_keep_order(item.get("query_names", [])),
            "note": normalize_spaces(item.get("note")),
            "updated_at": normalize_spaces(item.get("updated_at")),
        }


        rows.append(clean_neo4j_props(props))


    return rows




def load_organism_nodes() -> list[dict[str, Any]]:
    path = Path(ORGANISM_DICTIONARY_JSON)


    if not path.exists():
        print(f"[warning] organism dictionary not found: {path}")
        return []


    data = read_json(path)


    if not isinstance(data, list):
        raise ValueError(f"organism dictionary must be list: {path}")


    rows = []


    for item in data:
        if not isinstance(item, dict):
            continue


        organism_id = item.get("organism_id")


        if not organism_id:
            tax_id = item.get("tax_id")
            if tax_id is not None:
                organism_id = f"taxonomy_{tax_id}"
            else:
                continue


        props = {
            "organism_id": str(organism_id),
            "tax_id": as_int_or_none(item.get("tax_id")),
            "canonical_name": normalize_spaces(item.get("canonical_name")),
            "rank": normalize_spaces(item.get("rank")),
            "aliases": unique_keep_order(item.get("aliases", [])),
            "query_names": unique_keep_order(item.get("query_names", [])),
            "lineage": unique_keep_order(item.get("lineage", [])),
            "source": normalize_spaces(item.get("source")),
            "updated_at": normalize_spaces(item.get("updated_at")),
        }


        rows.append(clean_neo4j_props(props))


    return rows




def collect_aspect_nodes(chunk_rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    by_id = {a["aspect_id"]: dict(a) for a in ASPECTS}


    for row in chunk_rows:
        aspects = row.get("candidate_aspects", [])


        if not isinstance(aspects, list):
            continue


        for a in aspects:
            if not isinstance(a, dict):
                continue


            aspect_id = a.get("aspect_id")
            if not aspect_id:
                continue


            if aspect_id not in by_id:
                by_id[aspect_id] = {
                    "aspect_id": str(aspect_id),
                    "name": normalize_spaces(a.get("name") or aspect_id),
                }


    rows = list(by_id.values())
    rows.sort(key=lambda x: x["aspect_id"])
    return rows




# =============================================================================
# Relationship extraction
# =============================================================================
def relation_compound_mentions(
    rows: list[dict[str, Any]],
    *,
    context: bool,
) -> list[dict[str, Any]]:
    rels = []


    mention_key = "context_compound_mentions" if context else "compound_mentions"


    grouped = defaultdict(lambda: {"matched_aliases": set()})


    for row in rows:
        chunk_id = row.get("chunk_id")
        mentions = row.get(mention_key, [])


        if not chunk_id or not isinstance(mentions, list):
            continue


        for m in mentions:
            if not isinstance(m, dict):
                continue


            compound_id = m.get("compound_id")
            if not compound_id:
                continue


            key = (str(chunk_id), str(compound_id))
            g = grouped[key]


            aliases = m.get("matched_aliases", [])
            if isinstance(aliases, str):
                aliases = [aliases]
            if not isinstance(aliases, list):
                aliases = []


            for a in aliases:
                if a:
                    g["matched_aliases"].add(str(a))


            # 新形式の保険
            if m.get("matched_alias"):
                g["matched_aliases"].add(str(m["matched_alias"]))
            if m.get("matched_text"):
                g["matched_aliases"].add(str(m["matched_text"]))


    for (chunk_id, compound_id), g in grouped.items():
        rels.append(
            {
                "chunk_id": chunk_id,
                "compound_id": compound_id,
                "matched_aliases": sorted(g["matched_aliases"], key=str.lower),
            }
        )


    return rels




def relation_organism_mentions(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    grouped = defaultdict(
        lambda: {
            "matched_texts": set(),
            "matched_aliases": set(),
            "role_hints": set(),
            "confidences": [],
            "tax_id": None,
            "canonical_name": "",
        }
    )


    for row in rows:
        chunk_id = row.get("chunk_id")
        mentions = row.get("organism_mentions", [])


        if not chunk_id or not isinstance(mentions, list):
            continue


        for m in mentions:
            if not isinstance(m, dict):
                continue


            organism_id = m.get("organism_id")
            if not organism_id:
                continue


            key = (str(chunk_id), str(organism_id))
            g = grouped[key]


            if m.get("matched_text"):
                g["matched_texts"].add(str(m["matched_text"]))


            if m.get("matched_alias"):
                g["matched_aliases"].add(str(m["matched_alias"]))


            if m.get("role_hint"):
                g["role_hints"].add(str(m["role_hint"]))


            if m.get("confidence") is not None:
                try:
                    g["confidences"].append(float(m["confidence"]))
                except Exception:
                    pass


            if m.get("tax_id") is not None:
                g["tax_id"] = as_int_or_none(m.get("tax_id"))


            if m.get("canonical_name"):
                g["canonical_name"] = normalize_spaces(m.get("canonical_name"))


    rels = []


    for (chunk_id, organism_id), g in grouped.items():
        confidence_max = max(g["confidences"]) if g["confidences"] else None


        rels.append(
            clean_neo4j_props(
                {
                    "chunk_id": chunk_id,
                    "organism_id": organism_id,
                    "tax_id": g["tax_id"],
                    "canonical_name": g["canonical_name"],
                    "matched_texts": sorted(g["matched_texts"], key=str.lower),
                    "matched_aliases": sorted(g["matched_aliases"], key=str.lower),
                    "role_hints": sorted(g["role_hints"], key=str.lower),
                    "confidence_max": confidence_max,
                }
            )
        )


    return rels




def relation_aspects(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    grouped = defaultdict(lambda: {"matched_patterns": set(), "name": ""})


    for row in rows:
        chunk_id = row.get("chunk_id")
        aspects = row.get("candidate_aspects", [])


        if not chunk_id or not isinstance(aspects, list):
            continue


        for a in aspects:
            if not isinstance(a, dict):
                continue


            aspect_id = a.get("aspect_id")
            if not aspect_id:
                continue


            key = (str(chunk_id), str(aspect_id))
            g = grouped[key]


            if a.get("name"):
                g["name"] = normalize_spaces(a.get("name"))


            patterns = a.get("matched_patterns", [])
            if isinstance(patterns, str):
                patterns = [patterns]
            if not isinstance(patterns, list):
                patterns = []


            for p in patterns:
                if p:
                    g["matched_patterns"].add(str(p))


    rels = []


    for (chunk_id, aspect_id), g in grouped.items():
        rels.append(
            {
                "chunk_id": chunk_id,
                "aspect_id": aspect_id,
                "name": g["name"],
                "matched_patterns": sorted(g["matched_patterns"], key=str.lower),
            }
        )


    return rels




def relation_has_chunk(chunk_props_rows: list[dict[str, Any]]) -> list[dict[str, str]]:
    return [
        {
            "paper_id": row["paper_id"],
            "chunk_id": row["chunk_id"],
        }
        for row in chunk_props_rows
        if row.get("paper_id") and row.get("chunk_id")
    ]




def relation_next(chunk_props_rows: list[dict[str, Any]]) -> list[dict[str, str]]:
    rels = []


    chunk_ids = {row["chunk_id"] for row in chunk_props_rows if row.get("chunk_id")}


    for row in chunk_props_rows:
        chunk_id = row.get("chunk_id")
        next_chunk_id = row.get("next_chunk_id")


        if not chunk_id or not next_chunk_id:
            continue


        # 入力内にnextが存在する場合だけ作る
        if next_chunk_id not in chunk_ids:
            continue


        rels.append(
            {
                "chunk_id": chunk_id,
                "next_chunk_id": next_chunk_id,
            }
        )


    return rels




# =============================================================================
# Neo4j helpers
# =============================================================================
def run_write_batches(driver, query: str, rows: list[dict[str, Any]], batch_size: int, label: str) -> None:
    total = len(rows)


    if total == 0:
        print(f"[skip] {label}: 0")
        return


    print(f"[import] {label}: {total}")


    done = 0


    for batch in batched(rows, batch_size):
        with driver.session(database=NEO4J_DATABASE) as session:
            session.run(query, rows=batch).consume()


        done += len(batch)


        if done % (batch_size * 10) == 0 or done == total:
            print(f"  {label}: {done}/{total}")




def run_query(driver, query: str, **params) -> None:
    with driver.session(database=NEO4J_DATABASE) as session:
        session.run(query, **params).consume()



def run_scalar_query(driver, query: str, **params) -> Any:
    """
    1行1列の結果を返す小さなクエリ用。
    バッチ削除の件数取得に使う。
    """
    with driver.session(database=NEO4J_DATABASE) as session:
        result = session.run(query, **params)
        record = result.single()
        if record is None:
            return None
        return record[0]


def reset_database(driver) -> None:
    """
    Neo4j内の全ノード・全リレーションを削除する。
    embedding付きChunkが多いと一括DETACH DELETEはメモリ不足になるため、
    小分けのトランザクションで削除する。
    """
    print("[reset] batch DETACH DELETE all nodes")

    # Vector indexが残っていると削除・再投入時に重くなりやすいので先に落とす
    try:
        run_query(driver, f"DROP INDEX {VECTOR_INDEX_NAME} IF EXISTS")
        print(f"  dropped vector index: {VECTOR_INDEX_NAME}")
    except Exception as e:
        print(f"  [warning] drop vector index failed: {e}")

    # embeddingを持つChunkを先に小さめバッチで削除
    chunk_batch_size = 1000

    while True:
        deleted = run_scalar_query(
            driver,
            """
            MATCH (c:Chunk)
            WITH c LIMIT $limit
            DETACH DELETE c
            RETURN count(c) AS deleted
            """,
            limit=chunk_batch_size,
        )

        deleted = int(deleted or 0)

        if deleted == 0:
            break

        print(f"  deleted Chunk nodes: {deleted}")

    # 残りのPaper / Compound / Organism / Aspectなどを削除
    other_batch_size = 5000

    while True:
        deleted = run_scalar_query(
            driver,
            """
            MATCH (n)
            WITH n LIMIT $limit
            DETACH DELETE n
            RETURN count(n) AS deleted
            """,
            limit=other_batch_size,
        )

        deleted = int(deleted or 0)

        if deleted == 0:
            break

        print(f"  deleted remaining nodes: {deleted}")

    print("[reset] done")


def create_constraints_and_indexes(driver) -> None:
    print("[schema] constraints / indexes")


    queries = [
        "CREATE CONSTRAINT paper_id_unique IF NOT EXISTS FOR (p:Paper) REQUIRE p.paper_id IS UNIQUE",
        "CREATE CONSTRAINT chunk_id_unique IF NOT EXISTS FOR (c:Chunk) REQUIRE c.chunk_id IS UNIQUE",
        "CREATE CONSTRAINT compound_id_unique IF NOT EXISTS FOR (c:Compound) REQUIRE c.compound_id IS UNIQUE",
        "CREATE CONSTRAINT organism_id_unique IF NOT EXISTS FOR (o:Organism) REQUIRE o.organism_id IS UNIQUE",
        "CREATE CONSTRAINT aspect_id_unique IF NOT EXISTS FOR (a:Aspect) REQUIRE a.aspect_id IS UNIQUE",


        "CREATE INDEX paper_source_pdf_index IF NOT EXISTS FOR (p:Paper) ON (p.source_pdf)",
        "CREATE INDEX chunk_source_pdf_index IF NOT EXISTS FOR (c:Chunk) ON (c.source_pdf)",
        "CREATE INDEX chunk_paper_id_index IF NOT EXISTS FOR (c:Chunk) ON (c.paper_id)",
        "CREATE INDEX chunk_source_type_index IF NOT EXISTS FOR (c:Chunk) ON (c.source_type)",
        "CREATE INDEX compound_name_index IF NOT EXISTS FOR (c:Compound) ON (c.canonical_name)",
        "CREATE INDEX organism_name_index IF NOT EXISTS FOR (o:Organism) ON (o.canonical_name)",
        "CREATE INDEX organism_tax_id_index IF NOT EXISTS FOR (o:Organism) ON (o.tax_id)",


        # キーワード検索の補助
        "CREATE FULLTEXT INDEX chunk_text_fulltext IF NOT EXISTS FOR (c:Chunk) ON EACH [c.text, c.context_text]",
        "CREATE FULLTEXT INDEX paper_title_fulltext IF NOT EXISTS FOR (p:Paper) ON EACH [p.title]",
    ]


    for q in queries:
        run_query(driver, q)




def create_vector_index(driver, embedding_dim: int) -> None:
    print(f"[schema] vector index: dim={embedding_dim}")


    if RECREATE_VECTOR_INDEX:
        run_query(driver, f"DROP INDEX {VECTOR_INDEX_NAME} IF EXISTS")


    # Neo4j 5.x vector index syntax
    query = f"""
    CREATE VECTOR INDEX {VECTOR_INDEX_NAME} IF NOT EXISTS
    FOR (c:Chunk) ON (c.embedding)
    OPTIONS {{
      indexConfig: {{
        `vector.dimensions`: {int(embedding_dim)},
        `vector.similarity_function`: 'cosine'
      }}
    }}
    """


    run_query(driver, query)


    try:
        run_query(driver, "CALL db.awaitIndexes(300)")
    except Exception as e:
        print(f"[warning] db.awaitIndexes failed: {e}")




def sync_delete_missing_chunks(driver, chunk_ids: list[str]) -> None:
    if not SYNC_DELETE_MISSING_CHUNKS:
        return


    print("[sync] delete chunks missing from current JSONL")


    # 大きい場合に備えて一時ラベル方式ではなく、分割してimportedフラグを付ける
    run_query(driver, "MATCH (c:Chunk) REMOVE c._seen_in_current_import")


    mark_query = """
    UNWIND $rows AS row
    MATCH (c:Chunk {chunk_id: row.chunk_id})
    SET c._seen_in_current_import = true
    """


    mark_rows = [{"chunk_id": cid} for cid in chunk_ids]
    run_write_batches(driver, mark_query, mark_rows, BATCH_SIZE_RELS, "mark current chunks")


    run_query(
        driver,
        """
        MATCH (c:Chunk)
        WHERE c._seen_in_current_import IS NULL
        DETACH DELETE c
        """
    )


    run_query(driver, "MATCH (c:Chunk) REMOVE c._seen_in_current_import")




# =============================================================================
# Import queries
# =============================================================================
UPSERT_PAPERS_QUERY = """
UNWIND $rows AS row
MERGE (p:Paper {paper_id: row.paper_id})
SET p += row
"""


UPSERT_CHUNKS_QUERY = """
UNWIND $rows AS row
MERGE (c:Chunk {chunk_id: row.chunk_id})
SET c += row
"""


UPSERT_COMPOUNDS_QUERY = """
UNWIND $rows AS row
MERGE (c:Compound {compound_id: row.compound_id})
SET c += row
"""


UPSERT_ORGANISMS_QUERY = """
UNWIND $rows AS row
MERGE (o:Organism {organism_id: row.organism_id})
SET o += row
"""


UPSERT_ASPECTS_QUERY = """
UNWIND $rows AS row
MERGE (a:Aspect {aspect_id: row.aspect_id})
SET a += row
"""


HAS_CHUNK_QUERY = """
UNWIND $rows AS row
MATCH (p:Paper {paper_id: row.paper_id})
MATCH (c:Chunk {chunk_id: row.chunk_id})
MERGE (p)-[:HAS_CHUNK]->(c)
"""


NEXT_QUERY = """
UNWIND $rows AS row
MATCH (c1:Chunk {chunk_id: row.chunk_id})
MATCH (c2:Chunk {chunk_id: row.next_chunk_id})
MERGE (c1)-[:NEXT]->(c2)
"""


MENTIONS_COMPOUND_QUERY = """
UNWIND $rows AS row
MATCH (ch:Chunk {chunk_id: row.chunk_id})
MATCH (co:Compound {compound_id: row.compound_id})
MERGE (ch)-[r:MENTIONS_COMPOUND]->(co)
SET r.matched_aliases = row.matched_aliases
"""


CONTEXT_MENTIONS_COMPOUND_QUERY = """
UNWIND $rows AS row
MATCH (ch:Chunk {chunk_id: row.chunk_id})
MATCH (co:Compound {compound_id: row.compound_id})
MERGE (ch)-[r:CONTEXT_MENTIONS_COMPOUND]->(co)
SET r.matched_aliases = row.matched_aliases
"""


MENTIONS_ORGANISM_QUERY = """
UNWIND $rows AS row
MATCH (ch:Chunk {chunk_id: row.chunk_id})
MATCH (org:Organism {organism_id: row.organism_id})
MERGE (ch)-[r:MENTIONS_ORGANISM]->(org)
SET r += row
REMOVE r.chunk_id
REMOVE r.organism_id
"""


RELEVANT_TO_ASPECT_QUERY = """
UNWIND $rows AS row
MATCH (ch:Chunk {chunk_id: row.chunk_id})
MATCH (a:Aspect {aspect_id: row.aspect_id})
MERGE (ch)-[r:RELEVANT_TO]->(a)
SET r.matched_patterns = row.matched_patterns
"""




# =============================================================================
# Main
# =============================================================================
def main() -> None:
    # Avoid destructive operations from a default configuration or an accidental run.
    if not NEO4J_PASSWORD:
        raise RuntimeError("NEO4J_PASSWORD environment variable is required.")
    if RESET_DATABASE and os.getenv("NEO4J_CONFIRM_RESET") != f"DELETE:{NEO4J_DATABASE}":
        raise RuntimeError(
            "Database reset blocked. Set NEO4J_CONFIRM_RESET=DELETE:<database> "
            "only after backing up and verifying the target database."
        )
    if SYNC_DELETE_MISSING_CHUNKS and os.getenv("NEO4J_CONFIRM_SYNC_DELETE") != f"DELETE_MISSING:{NEO4J_DATABASE}":
        raise RuntimeError("Chunk deletion blocked. Set NEO4J_CONFIRM_SYNC_DELETE=DELETE_MISSING:<database> to proceed.")
    if RECREATE_VECTOR_INDEX and os.getenv("NEO4J_CONFIRM_RECREATE_INDEX") != f"RECREATE_INDEX:{NEO4J_DATABASE}":
        raise RuntimeError("Index replacement blocked. Set NEO4J_CONFIRM_RECREATE_INDEX=RECREATE_INDEX:<database> to proceed.")
    print("=== Neo4j import settings ===")
    print(f"NEO4J_URI={NEO4J_URI}")
    print(f"NEO4J_DATABASE={NEO4J_DATABASE}")
    print(f"RESET_DATABASE={RESET_DATABASE}")
    print(f"SYNC_DELETE_MISSING_CHUNKS={SYNC_DELETE_MISSING_CHUNKS}")


    embeddings_path = get_embeddings_jsonl_path()
    embedding_manifest = load_embedding_manifest()


    print("")
    print("=== Load input files ===")
    print(f"embeddings_jsonl={embeddings_path}")


    raw_rows = read_jsonl(embeddings_path)
    if not raw_rows:
        raise ValueError(f"embedding JSONLに行がありません: {embeddings_path}")


    embedding_dim = infer_embedding_dim(raw_rows, embedding_manifest)


    print(f"chunks_raw={len(raw_rows)}")
    print(f"embedding_dim={embedding_dim}")


    print("")
    print("=== Convert rows ===")


    paper_by_id: dict[str, dict[str, Any]] = {}
    chunk_rows: list[dict[str, Any]] = []


    for row in raw_rows:
        paper = paper_props_from_chunk(row)
        paper_by_id[paper["paper_id"]] = paper


        chunk = chunk_props(row)


        # embedding_dimが行にない場合は補完
        if not chunk.get("embedding_dim"):
            chunk["embedding_dim"] = embedding_dim


        # embedding_text_fieldが空ならcontext_text
        if not chunk.get("embedding_text_field"):
            chunk["embedding_text_field"] = "context_text"


        chunk_rows.append(chunk)


    paper_rows = list(paper_by_id.values())
    paper_rows.sort(key=lambda x: x["paper_id"])


    compound_rows = load_compound_nodes()
    organism_rows = load_organism_nodes()
    aspect_rows = collect_aspect_nodes(raw_rows)


    has_chunk_rels = relation_has_chunk(chunk_rows)
    next_rels = relation_next(chunk_rows)


    compound_rels = relation_compound_mentions(raw_rows, context=False)
    context_compound_rels = relation_compound_mentions(raw_rows, context=True)
    organism_rels = relation_organism_mentions(raw_rows)
    aspect_rels = relation_aspects(raw_rows)


    print(f"papers={len(paper_rows)}")
    print(f"chunks={len(chunk_rows)}")
    print(f"compounds={len(compound_rows)}")
    print(f"organisms={len(organism_rows)}")
    print(f"aspects={len(aspect_rows)}")
    print(f"HAS_CHUNK={len(has_chunk_rels)}")
    print(f"NEXT={len(next_rels)}")
    print(f"MENTIONS_COMPOUND={len(compound_rels)}")
    print(f"CONTEXT_MENTIONS_COMPOUND={len(context_compound_rels)}")
    print(f"MENTIONS_ORGANISM={len(organism_rels)}")
    print(f"RELEVANT_TO={len(aspect_rels)}")


    print("")
    print("=== Connect Neo4j ===")
    driver = GraphDatabase.driver(
        NEO4J_URI,
        auth=(NEO4J_USER, NEO4J_PASSWORD),
    )


    try:
        with driver.session(database=NEO4J_DATABASE) as session:
            session.run("RETURN 1").consume()


        if RESET_DATABASE:
            reset_database(driver)


        create_constraints_and_indexes(driver)


        print("")
        print("=== Import nodes ===")
        run_write_batches(driver, UPSERT_PAPERS_QUERY, paper_rows, BATCH_SIZE_NODES, "Paper nodes")
        run_write_batches(driver, UPSERT_COMPOUNDS_QUERY, compound_rows, BATCH_SIZE_NODES, "Compound nodes")
        run_write_batches(driver, UPSERT_ORGANISMS_QUERY, organism_rows, BATCH_SIZE_NODES, "Organism nodes")
        run_write_batches(driver, UPSERT_ASPECTS_QUERY, aspect_rows, BATCH_SIZE_NODES, "Aspect nodes")
        run_write_batches(driver, UPSERT_CHUNKS_QUERY, chunk_rows, BATCH_SIZE_NODES, "Chunk nodes")


        if SYNC_DELETE_MISSING_CHUNKS:
            sync_delete_missing_chunks(driver, [r["chunk_id"] for r in chunk_rows])


        print("")
        print("=== Import relationships ===")
        run_write_batches(driver, HAS_CHUNK_QUERY, has_chunk_rels, BATCH_SIZE_RELS, "HAS_CHUNK")
        run_write_batches(driver, NEXT_QUERY, next_rels, BATCH_SIZE_RELS, "NEXT")
        run_write_batches(driver, MENTIONS_COMPOUND_QUERY, compound_rels, BATCH_SIZE_RELS, "MENTIONS_COMPOUND")
        run_write_batches(driver, CONTEXT_MENTIONS_COMPOUND_QUERY, context_compound_rels, BATCH_SIZE_RELS, "CONTEXT_MENTIONS_COMPOUND")
        run_write_batches(driver, MENTIONS_ORGANISM_QUERY, organism_rels, BATCH_SIZE_RELS, "MENTIONS_ORGANISM")
        run_write_batches(driver, RELEVANT_TO_ASPECT_QUERY, aspect_rels, BATCH_SIZE_RELS, "RELEVANT_TO")


        print("")
        print("=== Create vector index ===")
        create_vector_index(driver, embedding_dim)


        print("")
        print("=== Write import manifest ===")
        manifest = {
            "embeddings_jsonl": str(embeddings_path),
            "embedding_manifest_json": EMBEDDING_MANIFEST_JSON,
            "compound_dictionary_json": COMPOUND_DICTIONARY_JSON,
            "organism_dictionary_json": ORGANISM_DICTIONARY_JSON,
            "neo4j_uri": NEO4J_URI,
            "neo4j_database": NEO4J_DATABASE,
            "vector_index_name": VECTOR_INDEX_NAME,
            "embedding_dim": embedding_dim,
            "counts": {
                "papers": len(paper_rows),
                "chunks": len(chunk_rows),
                "compounds": len(compound_rows),
                "organisms": len(organism_rows),
                "aspects": len(aspect_rows),
                "has_chunk": len(has_chunk_rels),
                "next": len(next_rels),
                "mentions_compound": len(compound_rels),
                "context_mentions_compound": len(context_compound_rels),
                "mentions_organism": len(organism_rels),
                "relevant_to_aspect": len(aspect_rels),
            },
        }


        write_json_atomic(IMPORT_MANIFEST_JSON, manifest)
        print(f"manifest={IMPORT_MANIFEST_JSON}")


    finally:
        driver.close()


    print("")
    print("=== Done ===")




if __name__ == "__main__":
    main()
