from __future__ import annotations


import hashlib
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


from sentence_transformers import SentenceTransformer
from tqdm import tqdm




# =============================================================================
# 04: Chunk JSONL -> Embedding JSONL
# =============================================================================
# 目的:
# - Config/Chunks/all_chunks_with_organisms.jsonl にembeddingを付与する
# - グラフ化はしない
# - 既存のembedding JSONLにマージ更新する
# - モデル名を出力ファイル名に含める
# - 同じchunk_idかつ同じembedding対象テキストなら再計算しない
# - 同じsource_pdfを再処理した場合、古いchunkは削除して入れ替える
#
# 入力:
#   Config/Chunks/all_chunks_with_organisms.jsonl
#
# 出力:
#   Config/Embeddings/all_chunks_embeddings__<model_slug>.jsonl
#   Config/Embeddings/embedding_manifest__<model_slug>.json
#   Config/embedding_manifest.json
#
# 実行:
#   python 04_embed_chunks.py




# =============================================================================
# VSCode実行用 設定
# =============================================================================
os.chdir(Path(__file__).resolve().parent)


# 03の出力を使う
INPUT_CHUNKS_JSONL = "Config/Chunks/all_chunks_with_organisms.jsonl"


# organism annotationなしで試したい場合だけ True
FALLBACK_TO_ALL_CHUNKS = True
FALLBACK_INPUT_CHUNKS_JSONL = "Config/Chunks/all_chunks.jsonl"


OUTPUT_DIR = "Config/Embeddings"


# PubMedBERT系 sentence-transformersモデル
# 変更すると出力ファイル名も変わる
MODEL_NAME = "NeuML/pubmedbert-base-embeddings"


# embedding対象フィールド
# context_text推奨。なければtextへフォールバック。
TEXT_FIELD = "context_text"


# M3 Ultraなら 32〜128程度で調整
BATCH_SIZE = 32


# "auto", "mps", "cuda", "cpu"
DEVICE = "auto"


# Trueなら既存embeddingがあっても再計算
FORCE_REEMBED = False


# cosine検索前提なら True 推奨
NORMALIZE_EMBEDDINGS = True




# =============================================================================
# 基本ユーティリティ
# =============================================================================
def now_utc_iso() -> str:
    return datetime.now(timezone.utc).isoformat()




def normalize_spaces(text: Any) -> str:
    text = str(text).replace("\u00ad", "")
    text = text.replace("\u200b", "")
    text = text.replace("\xa0", " ")
    text = re.sub(r"[ \t\r\n]+", " ", text)
    return text.strip()




def sha1_text(text: str) -> str:
    return hashlib.sha1(text.encode("utf-8")).hexdigest()




def safe_model_slug(model_name: str) -> str:
    slug = model_name.strip().replace("/", "__")
    slug = re.sub(r"[^A-Za-z0-9._-]+", "_", slug)
    slug = re.sub(r"_+", "_", slug)
    return slug.strip("_")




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




def write_jsonl_atomic(path: str | Path, rows: list[dict[str, Any]]) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")


    with open(tmp_path, "w", encoding="utf-8") as f:
        for row in rows:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")


    tmp_path.replace(path)




def write_json_atomic(path: str | Path, obj: dict[str, Any]) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")


    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=2)


    tmp_path.replace(path)




def choose_device(device: str) -> str | None:
    if device != "auto":
        return device


    try:
        import torch


        if torch.cuda.is_available():
            return "cuda"


        if hasattr(torch.backends, "mps") and torch.backends.mps.is_available():
            return "mps"


        return "cpu"


    except Exception:
        return None




def get_input_path() -> Path:
    primary = Path(INPUT_CHUNKS_JSONL)


    if primary.exists():
        return primary


    fallback = Path(FALLBACK_INPUT_CHUNKS_JSONL)


    if FALLBACK_TO_ALL_CHUNKS and fallback.exists():
        print(f"[warning] primary input not found. fallback to: {fallback}")
        return fallback


    raise FileNotFoundError(f"入力JSONLが見つかりません: {primary}")




def output_paths(model_name: str) -> tuple[Path, Path, Path]:
    model_slug = safe_model_slug(model_name)
    out_dir = Path(OUTPUT_DIR)


    out_jsonl = out_dir / f"all_chunks_embeddings__{model_slug}.jsonl"
    model_manifest = out_dir / f"embedding_manifest__{model_slug}.json"


    # 後続コードが参照しやすいように最新版manifestもConfig直下へ保存
    latest_manifest = Path("Config") / "embedding_manifest.json"


    return out_jsonl, model_manifest, latest_manifest




# =============================================================================
# 入力整形
# =============================================================================
def make_fallback_chunk_id(row: dict[str, Any]) -> str:
    source_pdf = str(row.get("source_pdf") or "unknown_source")
    order = str(row.get("order") or row.get("source_record_order") or "unknown_order")
    text = normalize_spaces(row.get("context_text") or row.get("text") or "")


    basis = f"{source_pdf}|{order}|{sha1_text(text)}"
    return "chunk_" + sha1_text(basis)[:24]




def ensure_required_fields(row: dict[str, Any]) -> dict[str, Any]:
    row = dict(row)


    if not row.get("chunk_id"):
        row["chunk_id"] = make_fallback_chunk_id(row)


    if not row.get("source_pdf"):
        source_json = row.get("source_json")


        if source_json:
            row["source_pdf"] = Path(str(source_json)).stem
        else:
            row["source_pdf"] = "unknown_source"


    return row




def get_embedding_text(row: dict[str, Any]) -> str:
    value = row.get(TEXT_FIELD)


    if not isinstance(value, str) or not value.strip():
        value = row.get("text")


    if not isinstance(value, str):
        return ""


    return normalize_spaces(value)




def prepare_input_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    prepared = []


    for row in rows:
        row = ensure_required_fields(row)


        embedding_text = get_embedding_text(row)


        if not embedding_text:
            print(f"[warning] empty embedding text: chunk_id={row.get('chunk_id')}")
            continue


        row["embedding_text_field"] = TEXT_FIELD
        row["embedding_input_sha1"] = sha1_text(embedding_text)


        prepared.append(row)


    return prepared




# =============================================================================
# 既存embeddingとのマージ
# =============================================================================
def load_existing_embeddings(path: Path) -> dict[str, dict[str, Any]]:
    if not path.exists():
        return {}


    rows = read_jsonl(path)


    out = {}


    for row in rows:
        chunk_id = row.get("chunk_id")


        if chunk_id:
            out[str(chunk_id)] = row


    return out




def needs_reembedding(
    existing_row: dict[str, Any] | None,
    *,
    model_name: str,
    embedding_input_sha1: str,
) -> bool:
    if FORCE_REEMBED:
        return True


    if existing_row is None:
        return True


    if existing_row.get("embedding_model") != model_name:
        return True


    if existing_row.get("embedding_input_sha1") != embedding_input_sha1:
        return True


    embedding = existing_row.get("embedding")
    if not isinstance(embedding, list) or not embedding:
        return True


    return False




def batched_indices(indices: list[int], batch_size: int):
    for i in range(0, len(indices), batch_size):
        yield indices[i:i + batch_size]




def infer_embedding_dim(rows: list[dict[str, Any]]) -> int | None:
    for row in rows:
        dim = row.get("embedding_dim")


        if dim:
            try:
                return int(dim)
            except Exception:
                pass


        emb = row.get("embedding")
        if isinstance(emb, list) and emb:
            return len(emb)


    return None




# =============================================================================
# main
# =============================================================================
def main() -> None:
    input_path = get_input_path()
    out_jsonl, out_manifest, latest_manifest = output_paths(MODEL_NAME)


    print("=== Settings ===")
    print(f"INPUT_CHUNKS_JSONL={input_path}")
    print(f"OUTPUT_JSONL={out_jsonl}")
    print(f"MODEL_NAME={MODEL_NAME}")
    print(f"TEXT_FIELD={TEXT_FIELD}")
    print(f"BATCH_SIZE={BATCH_SIZE}")
    print(f"DEVICE={DEVICE}")
    print(f"FORCE_REEMBED={FORCE_REEMBED}")
    print(f"NORMALIZE_EMBEDDINGS={NORMALIZE_EMBEDDINGS}")


    print("")
    print("=== Load chunks ===")
    raw_rows = read_jsonl(input_path)
    input_rows = prepare_input_rows(raw_rows)


    if not input_rows:
        raise ValueError("埋め込み対象のチャンクがありません。")


    processed_sources = {
        str(row.get("source_pdf"))
        for row in input_rows
        if row.get("source_pdf")
    }


    print(f"input_chunks={len(input_rows)}")
    print(f"processed_sources={len(processed_sources)}")


    print("")
    print("=== Load existing embeddings ===")
    existing_by_chunk_id = load_existing_embeddings(out_jsonl)
    print(f"existing_chunks={len(existing_by_chunk_id)}")


    # 今回入力されたsource_pdfの古いchunkは、後で新しいものに置き換える。
    kept_existing_rows = [
        row for row in existing_by_chunk_id.values()
        if row.get("source_pdf") not in processed_sources
    ]


    merged_by_chunk_id = {
        str(row["chunk_id"]): row
        for row in kept_existing_rows
        if row.get("chunk_id")
    }


    update_indices = []
    reused_count = 0


    for i, row in enumerate(input_rows):
        chunk_id = str(row["chunk_id"])
        existing_row = existing_by_chunk_id.get(chunk_id)


        if needs_reembedding(
            existing_row,
            model_name=MODEL_NAME,
            embedding_input_sha1=row["embedding_input_sha1"],
        ):
            update_indices.append(i)
        else:
            # embeddingは再利用し、それ以外のメタデータは今回入力を優先する。
            reused = dict(existing_row)


            for k, v in row.items():
                if k != "embedding":
                    reused[k] = v


            merged_by_chunk_id[chunk_id] = reused
            reused_count += 1


    print(f"chunks_to_embed={len(update_indices)}")
    print(f"chunks_reused={reused_count}")
    print(f"kept_existing_from_other_sources={len(kept_existing_rows)}")


    print("")
    print("=== Load embedding model ===")
    chosen_device = choose_device(DEVICE)
    print(f"device={chosen_device}")


    model = SentenceTransformer(MODEL_NAME, device=chosen_device)


    embedding_dim = None
    embedded_count = 0


    if update_indices:
        print("")
        print("=== Embed chunks ===")


        for batch in tqdm(
            list(batched_indices(update_indices, BATCH_SIZE)),
            desc="embedding batches",
        ):
            texts = [get_embedding_text(input_rows[i]) for i in batch]


            vectors = model.encode(
                texts,
                batch_size=BATCH_SIZE,
                show_progress_bar=False,
                convert_to_numpy=True,
                normalize_embeddings=NORMALIZE_EMBEDDINGS,
            )


            for row_index, vector in zip(batch, vectors):
                row = dict(input_rows[row_index])
                chunk_id = str(row["chunk_id"])


                vector = vector.astype("float32").tolist()
                embedding_dim = len(vector)


                row["embedding"] = vector
                row["embedding_model"] = MODEL_NAME
                row["embedding_model_slug"] = safe_model_slug(MODEL_NAME)
                row["embedding_dim"] = embedding_dim
                row["embedding_normalized"] = bool(NORMALIZE_EMBEDDINGS)
                row["embedding_created_at"] = now_utc_iso()


                merged_by_chunk_id[chunk_id] = row
                embedded_count += 1


    else:
        print("")
        print("=== No chunks need embedding update ===")


    merged_rows = sorted(
        merged_by_chunk_id.values(),
        key=lambda r: (
            str(r.get("source_pdf", "")),
            int(r.get("order", 0) or 0),
            str(r.get("chunk_id", "")),
        ),
    )


    if embedding_dim is None:
        embedding_dim = infer_embedding_dim(merged_rows)


    if embedding_dim is None:
        raise ValueError("embedding_dim を特定できませんでした。")


    print("")
    print("=== Save outputs ===")
    write_jsonl_atomic(out_jsonl, merged_rows)


    manifest = {
        "model_name": MODEL_NAME,
        "model_slug": safe_model_slug(MODEL_NAME),
        "embedding_dim": embedding_dim,
        "embedding_text_field": TEXT_FIELD,
        "embedding_normalized": bool(NORMALIZE_EMBEDDINGS),
        "input_chunks_jsonl": str(input_path),
        "output_jsonl": str(out_jsonl),
        "record_count": len(merged_rows),
        "input_chunk_count": len(input_rows),
        "processed_source_count": len(processed_sources),
        "processed_sources": sorted(processed_sources),
        "embedded_count": embedded_count,
        "reused_count": reused_count,
        "kept_existing_count": len(kept_existing_rows),
        "updated_at": now_utc_iso(),
    }


    write_json_atomic(out_manifest, manifest)
    write_json_atomic(latest_manifest, manifest)


    print(f"output_jsonl={out_jsonl}")
    print(f"model_manifest={out_manifest}")
    print(f"latest_manifest={latest_manifest}")
    print(f"record_count={len(merged_rows)}")
    print(f"embedded_count={embedded_count}")
    print(f"reused_count={reused_count}")
    print(f"embedding_dim={embedding_dim}")


    print("")
    print("=== Done ===")




if __name__ == "__main__":
    main()


