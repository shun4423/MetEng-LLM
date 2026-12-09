from __future__ import annotations


import hashlib
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import unquote


import fitz  # PyMuPDF




# スクリプトのある場所を作業ディレクトリにする
os.chdir(Path(__file__).resolve().parent)




# =============================================================================
# PDFメタデータ抽出 + Config内マスターJSONLへマージ更新
# =============================================================================
# 目的:
# - 新規PDFだけ処理する
# - DOI / DOI URL / PDF内部メタデータtitleを抽出する
# - 既存の Config/paper_metadata.jsonl に upsert する
# - source_pdf はファイル名のみ、拡張子なしにする
#
# 想定:
# - 新規PDFは PDFs_new/ に入れる
# - マスター出力は Config/paper_metadata.jsonl
# - Neo4j投入時は source_pdf または paper_id で本文JSONと結合する




DOI_RE = re.compile(
    r"(?:https?://(?:dx\.)?doi\.org/|doi\s*[:：]\s*)?"
    r"(10\.\d{4,9}/[-._;()/:A-Z0-9]+)",
    re.I,
)




BAD_TITLE_PATTERNS = [
    r"^Microsoft Word\b",
    r"\.docx?$",
    r"\.pdf$",
    r"^untitled$",
    r"^title$",
]




def now_utc_iso() -> str:
    return datetime.now(timezone.utc).isoformat()




def normalize_spaces(text: str) -> str:
    text = text.replace("\u00ad", "")  # soft hyphen
    text = text.replace("\u200b", "")
    text = text.replace("\xa0", " ")
    text = re.sub(r"[ \t\r\n]+", " ", text)
    return text.strip()




def sha1_file(path: Path) -> str:
    h = hashlib.sha1()


    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)


    return h.hexdigest()




def clean_doi(raw: str) -> str:
    doi = unquote(raw)
    doi = normalize_spaces(doi)
    doi = re.sub(r"^https?://(?:dx\.)?doi\.org/", "", doi, flags=re.I)
    doi = re.sub(r"^doi\s*[:：]\s*", "", doi, flags=re.I)


    # 文末の句読点だけ除去。DOI内部の記号は残す。
    doi = doi.rstrip(".,;:")


    # 余った閉じ括弧だけ除去。
    while doi.endswith(")") and doi.count("(") < doi.count(")"):
        doi = doi[:-1]


    return doi.lower()




def find_dois(text: str) -> list[str]:
    found = []
    seen = set()


    for m in DOI_RE.finditer(text):
        doi = clean_doi(m.group(1))


        if doi and doi not in seen:
            seen.add(doi)
            found.append(doi)


    return found




def clean_pdf_title(title: str) -> str:
    title = normalize_spaces(title)


    # よくある不要な前置き
    title = re.sub(r"^Microsoft Word\s*[-–—_:]\s*", "", title, flags=re.I)


    # 拡張子が紛れている場合
    title = re.sub(r"\.(docx?|pdf)$", "", title, flags=re.I)


    return normalize_spaces(title)




def is_bad_title(title: str, file_stem: str) -> bool:
    title = normalize_spaces(title)


    if not title:
        return True


    if len(title) < 8:
        return True


    if title.lower() == file_stem.lower():
        return True


    for pattern in BAD_TITLE_PATTERNS:
        if re.search(pattern, title, flags=re.I):
            return True


    return False




def read_pdf_metadata_and_front_text(
    pdf_path: Path,
    max_pages: int = 3,
) -> tuple[dict, str]:
    """
    PDF内部メタデータと先頭ページのテキストを読む。
    DOIは多くの場合、PDFメタデータまたは1〜3ページ目にある。
    """
    parts = []


    with fitz.open(pdf_path) as doc:
        pdf_meta = dict(doc.metadata or {})


        # PDF内部メタデータもDOI探索対象にする
        for value in pdf_meta.values():
            if value:
                parts.append(str(value))


        # 先頭ページ
        n_pages = min(max_pages, doc.page_count)
        for i in range(n_pages):
            parts.append(doc[i].get_text("text"))


    return pdf_meta, normalize_spaces("\n".join(parts))




def extract_title_from_pdf_metadata(
    pdf_meta: dict,
    file_stem: str,
) -> tuple[str, str]:
    raw_title = pdf_meta.get("title") or ""
    title = clean_pdf_title(str(raw_title))


    if not is_bad_title(title, file_stem):
        return title, "pdf_metadata"


    return "", "missing"




def make_paper_id(doi: str, file_sha1: str) -> tuple[str, str]:
    """
    DOIがある場合はDOI由来の安定ID。
    DOIがない場合はPDFファイルハッシュ由来。
    """
    if doi:
        basis = f"doi:{doi}"
        id_basis = "doi"
    else:
        basis = f"file_sha1:{file_sha1}"
        id_basis = "file_sha1"


    short_hash = hashlib.sha1(basis.encode("utf-8")).hexdigest()[:16]
    return f"paper_{short_hash}", id_basis




def extract_one_pdf_metadata(pdf_path: Path) -> dict:
    file_sha1 = sha1_file(pdf_path)


    pdf_meta, front_text = read_pdf_metadata_and_front_text(
        pdf_path=pdf_path,
        max_pages=3,
    )


    dois = find_dois(front_text)
    doi = dois[0] if dois else ""
    doi_url = f"https://doi.org/{doi}" if doi else ""


    paper_id, id_basis = make_paper_id(
        doi=doi,
        file_sha1=file_sha1,
    )


    title, title_source = extract_title_from_pdf_metadata(
        pdf_meta=pdf_meta,
        file_stem=pdf_path.stem,
    )


    return {
        # ファイル名のみ。拡張子なし。
        "source_pdf": pdf_path.stem,


        # 確認用。Neo4j結合キーには基本使わない。
        "file_name": pdf_path.name,


        # Neo4jのPaperノードID候補
        "paper_id": paper_id,
        "id_basis": id_basis,


        # タイトル。取れなければ空文字。
        "title": title,
        "title_source": title_source,


        # DifyのMarkdownリンク用
        "doi": doi,
        "doi_url": doi_url,
        "source_url": doi_url,


        # 再処理・重複確認用
        "file_sha1": file_sha1,
        "all_doi_candidates": dois,


        # PDF内部メタデータの原本
        "pdf_metadata_raw": {
            "title": pdf_meta.get("title", ""),
            "author": pdf_meta.get("author", ""),
            "subject": pdf_meta.get("subject", ""),
            "keywords": pdf_meta.get("keywords", ""),
            "creator": pdf_meta.get("creator", ""),
            "producer": pdf_meta.get("producer", ""),
            "creationDate": pdf_meta.get("creationDate", ""),
            "modDate": pdf_meta.get("modDate", ""),
        },


        "metadata_status": "doi_found" if doi else "doi_missing",
        "updated_at": now_utc_iso(),
    }




def load_existing_jsonl(path: Path) -> dict[str, dict]:
    """
    既存JSONLを読む。
    source_pdfをキーにして保持する。
    """
    rows = {}


    if not path.exists():
        return rows


    with path.open("r", encoding="utf-8") as f:
        for line_no, line in enumerate(f, start=1):
            line = line.strip()


            if not line:
                continue


            try:
                row = json.loads(line)
            except json.JSONDecodeError as e:
                print(f"JSONL読み込み警告: line {line_no} をスキップしました: {e}")
                continue


            key = row.get("source_pdf")


            if not key:
                print(f"JSONL読み込み警告: line {line_no} に source_pdf がありません")
                continue


            rows[key] = row


    return rows




def write_jsonl_atomic(path: Path, rows: list[dict]) -> None:
    """
    途中で失敗して既存ファイルが壊れにくいように、一時ファイルに書いてから置換する。
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")


    with tmp_path.open("w", encoding="utf-8") as f:
        for row in rows:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")


    tmp_path.replace(path)




def write_json_atomic(path: Path, obj: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")


    with tmp_path.open("w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=2)


    tmp_path.replace(path)




def process_new_pdfs_and_merge(
    input_dir: str = "PDFs_new",
    config_dir: str = "Config",
    recursive: bool = True,
) -> None:
    """
    新規PDFだけ処理して、Config内のマスターJSONLにマージ更新する。
    同じ source_pdf がある場合は、新しい結果で上書きする。
    """
    in_root = Path(input_dir)
    config_root = Path(config_dir)
    config_root.mkdir(parents=True, exist_ok=True)


    master_jsonl = config_root / "paper_metadata.jsonl"
    master_json = config_root / "paper_metadata.json"


    if not in_root.exists():
        raise FileNotFoundError(f"入力フォルダが見つかりません: {in_root}")


    pdf_paths = sorted(in_root.rglob("*.pdf") if recursive else in_root.glob("*.pdf"))


    if not pdf_paths:
        raise FileNotFoundError(f"PDFが見つかりませんでした: {in_root}")


    existing_rows = load_existing_jsonl(master_jsonl)


    added_count = 0
    updated_count = 0


    for pdf_path in pdf_paths:
        row = extract_one_pdf_metadata(pdf_path)
        key = row["source_pdf"]


        if key in existing_rows:
            updated_count += 1
        else:
            added_count += 1


        existing_rows[key] = row


        doi = row["doi"] if row["doi"] else "NO_DOI"
        title = row["title"] if row["title"] else "NO_TITLE"


        print(
            f"{key}: {row['metadata_status']} / "
            f"{doi} / title={title} / title_source={row['title_source']}"
        )


    # 再現性のため source_pdf 順に並べる
    merged_rows = sorted(
        existing_rows.values(),
        key=lambda x: str(x.get("source_pdf", "")),
    )


    summary = {
        "record_count": len(merged_rows),
        "added_count": added_count,
        "updated_count": updated_count,
        "doi_found_count": sum(r.get("metadata_status") == "doi_found" for r in merged_rows),
        "doi_missing_count": sum(r.get("metadata_status") == "doi_missing" for r in merged_rows),
        "title_found_count": sum(bool(r.get("title")) for r in merged_rows),
        "title_missing_count": sum(not bool(r.get("title")) for r in merged_rows),
        "updated_at": now_utc_iso(),
        "records": merged_rows,
    }


    write_jsonl_atomic(master_jsonl, merged_rows)
    write_json_atomic(master_json, summary)


    print("")
    print("完了")
    print(f"出力JSONL: {master_jsonl}")
    print(f"出力JSON : {master_json}")
    print(f"追加: {added_count}")
    print(f"更新: {updated_count}")
    print(f"合計: {len(merged_rows)}")




if __name__ == "__main__":
    process_new_pdfs_and_merge(
        input_dir="PDFs",
        config_dir="Config",
        recursive=True,
    )


