from __future__ import annotations


import csv
import json
import os
import re
import sqlite3
import tarfile
import urllib.request
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any




# =============================================================================
# 03: Chunk JSONL -> Organism dictionary -> organism_mentions
# =============================================================================
# 目的:
# - Config/Chunks/all_chunks.jsonl を読む
# - NCBI Taxonomy dumpを初回だけ取得し、ローカルSQLite DB化する
# - チャンク内の Genus species 形式の生物名候補を抽出する
# - NCBI TaxonomyでTaxID、正式名、同義名、系統情報を取得する
# - Corynebacterium glutamicum -> C. glutamicum / C glutamicum aliasを自動生成する
# - 各チャンクに organism_mentions を付与する
#
# 入力:
#   Config/Chunks/all_chunks.jsonl
#
# 出力:
#   Config/Organisms/organism_dictionary_auto.json
#   Config/Organisms/organism_dictionary_auto_review.csv
#   Config/Chunks/all_chunks_with_organisms.jsonl
#   Config/Organisms/organism_annotation_manifest.json
#
# 注意:
# - embeddingはここでは作らない
# - graph化もここではしない
# - role_hint は確定分類ではなく、LLM/Neo4jで使う補助情報




# =============================================================================
# VSCode実行用 設定
# =============================================================================
os.chdir(Path(__file__).resolve().parent)


INPUT_CHUNKS_JSONL = "Config/Chunks/all_chunks.jsonl"
OUTPUT_CHUNKS_JSONL = "Config/Chunks/all_chunks_with_organisms.jsonl"


ORGANISM_DIR = "Config/Organisms"
ORGANISM_DICTIONARY_JSON = "Config/Organisms/organism_dictionary_auto.json"
ORGANISM_REVIEW_CSV = "Config/Organisms/organism_dictionary_auto_review.csv"
ORGANISM_MANIFEST_JSON = "Config/Organisms/organism_annotation_manifest.json"


# 任意。手動で追加したい生物名があれば使う。
# なければ無視される。
ORGANISM_SEED_JSON = "Config/Organisms/organism_seed_terms.json"


# NCBI Taxonomy dump
TAXONOMY_CACHE_DIR = "Config/TaxonomyCache"
TAXDUMP_URL = "https://ftp.ncbi.nlm.nih.gov/pub/taxonomy/new_taxdump/new_taxdump.tar.gz"
TAXDUMP_TAR_GZ = "new_taxdump.tar.gz"
TAXONOMY_SQLITE = "ncbi_taxonomy.sqlite"


# Trueにすると既存SQLite DBがあってもNCBI dumpを取り直してDBを作り直す
FORCE_REFRESH_TAXONOMY_DB = False


# Trueにすると、出力が入力より新しければスキップする
SKIP_IF_OUTPUT_IS_FRESH = True


# Trueにすると、出力が新しくても再アノテーションする
FORCE_REANNOTATE = False


# 候補名の上限
MAX_CANDIDATE_NAMES = 1500


# 1 taxonあたりのNCBI由来alias数
MAX_ALIASES_PER_TAXON = 80


# aliasが多すぎると誤爆するので最終的なalias数を制限
MAX_ALIASES_TO_KEEP = 120


# 対象にしやすいrank
PREFERRED_RANKS = {
    "species",
    "subspecies",
    "strain",
    "serotype",
    "biotype",
    "isolate",
    "no rank",
}


# NCBI names.dmpからaliasとして採用するname class
ALLOWED_NAME_CLASSES = {
    "scientific name",
    "synonym",
    "equivalent name",
    "genbank synonym",
    "genbank common name",
    "common name",
    "includes",
    "type material",
}


# 明らかな非生物候補
STOP_CANDIDATES = {
    "Graph Rag",
    "Mass Spectrometry",
    "High Performance",
    "Liquid Chromatography",
    "Gas Chromatography",
    "Figure Supplement",
    "Supplementary Table",
    "Supplementary Figure",
    "Wild Type",
    "Real Time",
    "Reverse Transcription",
    "Polymerase Chain",
    "Metabolic Engineering",
    "Synthetic Biology",
    "Central Metabolism",
    "Metabolic Pathway",
    "Open Reading",
    "Reading Frame",
}




# =============================================================================
# 基本I/O
# =============================================================================
def now_utc_iso() -> str:
    return datetime.now(timezone.utc).isoformat()




def normalize_spaces(text: Any) -> str:
    text = str(text).replace("\u00ad", "")
    text = text.replace("\u200b", "")
    text = text.replace("\xa0", " ")
    text = re.sub(r"[ \t\r\n]+", " ", text)
    return text.strip()




def read_json(path: str | Path) -> Any:
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)




def write_json_atomic(path: str | Path, data: Any) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")


    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)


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




def file_is_fresh(output_path: str | Path, input_paths: list[str | Path]) -> bool:
    output_path = Path(output_path)


    if not output_path.exists():
        return False


    output_mtime = output_path.stat().st_mtime


    for p in input_paths:
        p = Path(p)


        if p.exists() and p.stat().st_mtime > output_mtime:
            return False


    return True




# =============================================================================
# NCBI Taxonomy dump -> SQLite
# =============================================================================
def cache_dir() -> Path:
    p = Path(TAXONOMY_CACHE_DIR)
    p.mkdir(parents=True, exist_ok=True)
    return p




def taxdump_tar_path() -> Path:
    return cache_dir() / TAXDUMP_TAR_GZ




def taxonomy_sqlite_path() -> Path:
    return cache_dir() / TAXONOMY_SQLITE




def is_taxonomy_db_ready(db_path: str | Path) -> bool:
    db_path = Path(db_path)


    if not db_path.exists():
        return False


    try:
        with sqlite3.connect(db_path) as con:
            cur = con.cursor()
            cur.execute("SELECT count(*) FROM names")
            names_count = cur.fetchone()[0]
            cur.execute("SELECT count(*) FROM nodes")
            nodes_count = cur.fetchone()[0]


        return names_count > 0 and nodes_count > 0


    except Exception:
        return False




def download_file(url: str, output_path: str | Path) -> None:
    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = output_path.with_suffix(output_path.suffix + ".tmp")


    print(f"[download] {url}")
    print(f"[download] -> {output_path}")


    with urllib.request.urlopen(url, timeout=180) as response:
        total = response.headers.get("Content-Length")
        total_size = int(total) if total else None


        downloaded = 0
        chunk_size = 1024 * 1024


        with open(tmp_path, "wb") as f:
            while True:
                chunk = response.read(chunk_size)


                if not chunk:
                    break


                f.write(chunk)
                downloaded += len(chunk)


                if total_size:
                    pct = downloaded / total_size * 100
                    print(
                        f"\r  {downloaded / 1024 / 1024:.1f} MB / "
                        f"{total_size / 1024 / 1024:.1f} MB ({pct:.1f}%)",
                        end="",
                    )
                else:
                    print(f"\r  {downloaded / 1024 / 1024:.1f} MB", end="")


    print()
    tmp_path.replace(output_path)




def extract_needed_taxdump_files(tar_path: str | Path, out_dir: str | Path) -> None:
    tar_path = Path(tar_path)
    out_dir = Path(out_dir)


    needed = {
        "names.dmp",
        "nodes.dmp",
        "rankedlineage.dmp",
        "merged.dmp",
    }


    print(f"[extract] {tar_path}")


    # Extract only regular files with expected flat names. Never extract links,
    # devices, or archive-supplied paths into the destination directory.
    out_dir.mkdir(parents=True, exist_ok=True)
    with tarfile.open(tar_path, "r:gz") as tar:
        extracted = set()
        for member in tar:
            if member.name not in needed:
                continue
            if not member.isfile():
                raise ValueError(f"Unsafe archive entry: {member.name}")
            if member.name in extracted:
                raise ValueError(f"Duplicate archive entry: {member.name}")
            extracted.add(member.name)
            stream = tar.extractfile(member)
            if stream is None:
                raise ValueError(f"Cannot read archive entry: {member.name}")
            target = out_dir / member.name
            with stream, target.open("wb") as destination:
                import shutil
                shutil.copyfileobj(stream, destination)


    for name in needed:
        path = out_dir / name
        if path.exists():
            print(f"  found: {name}")
        else:
            print(f"  missing: {name}")




def parse_dmp_line(line: str) -> list[str]:
    line = line.rstrip("\n")
    parts = line.split("\t|\t")


    if parts:
        parts[-1] = parts[-1].replace("\t|", "").strip()


    return [p.strip() for p in parts]




def create_taxonomy_sqlite_from_dump(cache: Path, db_path: Path) -> None:
    names_path = cache / "names.dmp"
    nodes_path = cache / "nodes.dmp"
    lineage_path = cache / "rankedlineage.dmp"
    merged_path = cache / "merged.dmp"


    if not names_path.exists() or not nodes_path.exists():
        raise FileNotFoundError(
            "names.dmp または nodes.dmp が見つかりません。"
            "Taxonomy dumpの展開に失敗しています。"
        )


    if db_path.exists():
        db_path.unlink()


    print(f"[sqlite] build: {db_path}")


    with sqlite3.connect(db_path) as con:
        cur = con.cursor()


        cur.execute("PRAGMA journal_mode = WAL")
        cur.execute("PRAGMA synchronous = NORMAL")
        cur.execute("PRAGMA temp_store = MEMORY")


        cur.execute(
            """
            CREATE TABLE names (
                tax_id INTEGER NOT NULL,
                name TEXT NOT NULL COLLATE NOCASE,
                unique_name TEXT,
                name_class TEXT
            )
            """
        )


        cur.execute(
            """
            CREATE TABLE nodes (
                tax_id INTEGER PRIMARY KEY,
                parent_tax_id INTEGER,
                rank TEXT
            )
            """
        )


        cur.execute(
            """
            CREATE TABLE rankedlineage (
                tax_id INTEGER PRIMARY KEY,
                tax_name TEXT,
                species TEXT,
                genus TEXT,
                family TEXT,
                order_name TEXT,
                class_name TEXT,
                phylum TEXT,
                kingdom TEXT,
                superkingdom TEXT
            )
            """
        )


        cur.execute(
            """
            CREATE TABLE merged (
                old_tax_id INTEGER PRIMARY KEY,
                new_tax_id INTEGER
            )
            """
        )


        print("[sqlite] import names.dmp")
        rows = []


        with open(names_path, "r", encoding="utf-8", errors="replace") as f:
            for i, line in enumerate(f, start=1):
                parts = parse_dmp_line(line)


                if len(parts) < 4:
                    continue


                try:
                    tax_id = int(parts[0])
                except Exception:
                    continue


                rows.append((tax_id, parts[1], parts[2], parts[3]))


                if len(rows) >= 100_000:
                    cur.executemany(
                        "INSERT INTO names (tax_id, name, unique_name, name_class) VALUES (?, ?, ?, ?)",
                        rows,
                    )
                    rows.clear()
                    print(f"  names: {i:,}")


        if rows:
            cur.executemany(
                "INSERT INTO names (tax_id, name, unique_name, name_class) VALUES (?, ?, ?, ?)",
                rows,
            )


        con.commit()


        print("[sqlite] import nodes.dmp")
        rows = []


        with open(nodes_path, "r", encoding="utf-8", errors="replace") as f:
            for i, line in enumerate(f, start=1):
                parts = parse_dmp_line(line)


                if len(parts) < 3:
                    continue


                try:
                    tax_id = int(parts[0])
                    parent_tax_id = int(parts[1])
                except Exception:
                    continue


                rank = parts[2]
                rows.append((tax_id, parent_tax_id, rank))


                if len(rows) >= 100_000:
                    cur.executemany(
                        "INSERT INTO nodes (tax_id, parent_tax_id, rank) VALUES (?, ?, ?)",
                        rows,
                    )
                    rows.clear()
                    print(f"  nodes: {i:,}")


        if rows:
            cur.executemany(
                "INSERT INTO nodes (tax_id, parent_tax_id, rank) VALUES (?, ?, ?)",
                rows,
            )


        con.commit()


        if lineage_path.exists():
            print("[sqlite] import rankedlineage.dmp")
            rows = []


            with open(lineage_path, "r", encoding="utf-8", errors="replace") as f:
                for i, line in enumerate(f, start=1):
                    parts = parse_dmp_line(line)


                    if len(parts) < 10:
                        continue


                    try:
                        tax_id = int(parts[0])
                    except Exception:
                        continue


                    rows.append(
                        (
                            tax_id,
                            parts[1],
                            parts[2],
                            parts[3],
                            parts[4],
                            parts[5],
                            parts[6],
                            parts[7],
                            parts[8],
                            parts[9],
                        )
                    )


                    if len(rows) >= 100_000:
                        cur.executemany(
                            """
                            INSERT OR REPLACE INTO rankedlineage
                            (tax_id, tax_name, species, genus, family, order_name,
                             class_name, phylum, kingdom, superkingdom)
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                            """,
                            rows,
                        )
                        rows.clear()
                        print(f"  rankedlineage: {i:,}")


            if rows:
                cur.executemany(
                    """
                    INSERT OR REPLACE INTO rankedlineage
                    (tax_id, tax_name, species, genus, family, order_name,
                     class_name, phylum, kingdom, superkingdom)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    rows,
                )


            con.commit()


        if merged_path.exists():
            print("[sqlite] import merged.dmp")
            rows = []


            with open(merged_path, "r", encoding="utf-8", errors="replace") as f:
                for line in f:
                    parts = parse_dmp_line(line)


                    if len(parts) < 2:
                        continue


                    try:
                        old_tax_id = int(parts[0])
                        new_tax_id = int(parts[1])
                    except Exception:
                        continue


                    rows.append((old_tax_id, new_tax_id))


            if rows:
                cur.executemany(
                    "INSERT OR REPLACE INTO merged (old_tax_id, new_tax_id) VALUES (?, ?)",
                    rows,
                )


            con.commit()


        print("[sqlite] create indexes")
        cur.execute("CREATE INDEX names_name_idx ON names (name COLLATE NOCASE)")
        cur.execute("CREATE INDEX names_tax_id_idx ON names (tax_id)")
        cur.execute("CREATE INDEX names_class_idx ON names (name_class)")
        cur.execute("CREATE INDEX nodes_rank_idx ON nodes (rank)")
        cur.execute("CREATE INDEX lineage_tax_name_idx ON rankedlineage (tax_name COLLATE NOCASE)")


        con.commit()


    print("[sqlite] done")




def ensure_taxonomy_sqlite() -> Path:
    cache = cache_dir()
    db_path = taxonomy_sqlite_path()


    if not FORCE_REFRESH_TAXONOMY_DB and is_taxonomy_db_ready(db_path):
        print(f"[taxonomy] existing SQLite DB found. skip download/build: {db_path}")
        return db_path


    tar_path = taxdump_tar_path()


    if FORCE_REFRESH_TAXONOMY_DB or not tar_path.exists():
        download_file(TAXDUMP_URL, tar_path)
    else:
        print(f"[taxonomy] existing dump found. skip download: {tar_path}")


    extract_needed_taxdump_files(tar_path, cache)
    create_taxonomy_sqlite_from_dump(cache, db_path)


    return db_path




# =============================================================================
# 生物名候補抽出
# =============================================================================
def row_text_for_detection(row: dict[str, Any]) -> str:
    parts = []


    for key in ["paper_title", "paper_keywords", "text", "context_text"]:
        value = row.get(key)


        if isinstance(value, str) and value.strip():
            parts.append(value)


        elif isinstance(value, list):
            parts.extend([str(x) for x in value if x])


    return "\n".join(parts)




def extract_candidate_binomials(text: str) -> list[str]:
    """
    Genus species 形式を抽出。
    例:
      Corynebacterium glutamicum
      Escherichia coli


    C. glutamicum のような略記は、正式名が辞書化された後にaliasとして生成する。
    """
    if not text:
        return []


    pattern = re.compile(r"\b([A-Z][a-z]{2,})\s+([a-z][a-z0-9_-]{2,})\b")
    candidates = []


    for m in pattern.finditer(text):
        name = f"{m.group(1)} {m.group(2)}"


        if name in STOP_CANDIDATES:
            continue


        candidates.append(name)


    return candidates




def load_seed_names() -> list[str]:
    path = Path(ORGANISM_SEED_JSON)


    if not path.exists():
        return []


    data = read_json(path)


    names = []


    if isinstance(data, list):
        for item in data:
            if isinstance(item, str):
                names.append(item)
            elif isinstance(item, dict):
                if item.get("enabled") is False:
                    continue
                name = item.get("name") or item.get("query") or item.get("canonical_name")
                if name:
                    names.append(str(name))


    return unique_keep_order(names)




def collect_candidate_names(rows: list[dict[str, Any]]) -> list[str]:
    counter = Counter()


    for name in load_seed_names():
        counter[name] += 10_000


    for row in rows:
        text = row_text_for_detection(row)


        for name in extract_candidate_binomials(text):
            counter[name] += 1


    ranked = sorted(counter.items(), key=lambda x: (-x[1], x[0].lower()))


    return [name for name, _count in ranked[:MAX_CANDIDATE_NAMES]]




# =============================================================================
# ローカルTaxonomy DB検索
# =============================================================================
def lookup_tax_id_by_name(con: sqlite3.Connection, name: str) -> int | None:
    cur = con.cursor()


    cur.execute(
        """
        SELECT n.tax_id, COALESCE(nodes.rank, '') AS rank, n.name_class
        FROM names AS n
        LEFT JOIN nodes ON nodes.tax_id = n.tax_id
        WHERE n.name = ?
        ORDER BY
          CASE WHEN n.name_class = 'scientific name' THEN 0 ELSE 1 END,
          CASE WHEN nodes.rank = 'species' THEN 0 ELSE 1 END,
          n.tax_id
        LIMIT 10
        """,
        (name,),
    )


    rows = cur.fetchall()


    if not rows:
        return None


    for tax_id, rank, _name_class in rows:
        if rank in PREFERRED_RANKS:
            return int(tax_id)


    return int(rows[0][0])




def get_scientific_name(con: sqlite3.Connection, tax_id: int) -> str | None:
    cur = con.cursor()


    cur.execute(
        """
        SELECT name
        FROM names
        WHERE tax_id = ?
          AND name_class = 'scientific name'
        LIMIT 1
        """,
        (tax_id,),
    )


    row = cur.fetchone()
    return row[0] if row else None




def get_rank(con: sqlite3.Connection, tax_id: int) -> str | None:
    cur = con.cursor()
    cur.execute("SELECT rank FROM nodes WHERE tax_id = ? LIMIT 1", (tax_id,))
    row = cur.fetchone()
    return row[0] if row else None




def get_aliases_from_names(con: sqlite3.Connection, tax_id: int) -> list[str]:
    cur = con.cursor()


    cur.execute(
        """
        SELECT name, name_class
        FROM names
        WHERE tax_id = ?
          AND name_class IN ({})
        ORDER BY
          CASE WHEN name_class = 'scientific name' THEN 0 ELSE 1 END,
          length(name),
          name
        """.format(",".join(["?"] * len(ALLOWED_NAME_CLASSES))),
        (tax_id, *sorted(ALLOWED_NAME_CLASSES)),
    )


    aliases = []


    for name, _name_class in cur.fetchall():
        if not isinstance(name, str):
            continue


        name = normalize_spaces(name)


        if not name:
            continue


        if len(name) > 120:
            continue


        if re.search(r"\b\d{4}\b", name):
            continue


        aliases.append(name)


        if len(aliases) >= MAX_ALIASES_PER_TAXON:
            break


    return unique_keep_order(aliases)




def get_lineage(con: sqlite3.Connection, tax_id: int) -> list[str]:
    cur = con.cursor()


    cur.execute(
        """
        SELECT superkingdom, kingdom, phylum, class_name, order_name, family, genus, species
        FROM rankedlineage
        WHERE tax_id = ?
        LIMIT 1
        """,
        (tax_id,),
    )


    row = cur.fetchone()


    if not row:
        return []


    return unique_keep_order([x for x in row if isinstance(x, str) and x.strip()])




def generate_abbreviations(scientific_name: str) -> list[str]:
    """
    Corynebacterium glutamicum -> C. glutamicum / C glutamicum
    Escherichia coli -> E. coli / E coli
    """
    parts = scientific_name.split()


    if len(parts) < 2:
        return []


    genus = parts[0]
    species = parts[1]


    if not re.match(r"^[A-Z][a-z]+$", genus):
        return []


    if not re.match(r"^[a-z][a-z0-9_-]+$", species):
        return []


    initial = genus[0]


    return [
        f"{initial}. {species}",
        f"{initial} {species}",
    ]




def build_aliases(canonical_name: str, db_aliases: list[str]) -> list[str]:
    aliases = []


    aliases.append(canonical_name)
    aliases.extend(generate_abbreviations(canonical_name))


    for name in db_aliases:
        aliases.append(name)


        if re.match(r"^[A-Z][a-z]+\s+[a-z][a-z0-9_-]+$", name):
            aliases.extend(generate_abbreviations(name))


    aliases = unique_keep_order(aliases)
    return aliases[:MAX_ALIASES_TO_KEEP]




def build_dictionary_from_local_taxonomy(
    db_path: str | Path,
    candidate_names: list[str],
) -> list[dict[str, Any]]:
    by_tax_id: dict[int, dict[str, Any]] = {}


    with sqlite3.connect(db_path) as con:
        for i, name in enumerate(candidate_names, start=1):
            tax_id = lookup_tax_id_by_name(con, name)


            if not tax_id:
                continue


            canonical_name = get_scientific_name(con, tax_id)


            if not canonical_name:
                continue


            rank = get_rank(con, tax_id)
            db_aliases = get_aliases_from_names(con, tax_id)
            lineage = get_lineage(con, tax_id)


            record = by_tax_id.get(tax_id)


            if record:
                record["query_names"] = unique_keep_order(record.get("query_names", []) + [name])
                continue


            aliases = build_aliases(canonical_name, db_aliases)


            by_tax_id[tax_id] = {
                "organism_id": f"taxonomy_{tax_id}",
                "tax_id": tax_id,
                "canonical_name": canonical_name,
                "rank": rank,
                "aliases": aliases,
                "query_names": unique_keep_order([name]),
                "lineage": lineage,
                "source": "NCBI Taxonomy local dump",
                "updated_at": now_utc_iso(),
            }


            if i % 100 == 0:
                print(f"[taxonomy lookup] {i}/{len(candidate_names)} candidates checked")


    dictionary = list(by_tax_id.values())
    dictionary.sort(key=lambda x: x["canonical_name"].lower())


    return dictionary




def write_organism_review_csv(dictionary: list[dict[str, Any]]) -> None:
    path = Path(ORGANISM_REVIEW_CSV)
    path.parent.mkdir(parents=True, exist_ok=True)


    fieldnames = [
        "organism_id",
        "tax_id",
        "canonical_name",
        "rank",
        "aliases",
        "query_names",
        "lineage",
        "source",
        "updated_at",
    ]


    with open(path, "w", encoding="utf-8-sig", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()


        for row in dictionary:
            out = dict(row)


            for key in ["aliases", "query_names", "lineage"]:
                value = out.get(key, [])
                if isinstance(value, list):
                    out[key] = " | ".join(str(x) for x in value)
                else:
                    out[key] = str(value)


            writer.writerow({k: out.get(k, "") for k in fieldnames})




# =============================================================================
# チャンクへの organism_mentions 付与
# =============================================================================
def sentence_spans(text: str) -> list[tuple[int, int, str]]:
    if not text:
        return []


    spans = []
    start = 0


    # 過剰に分けすぎない簡易文分割
    pattern = re.compile(r"(?<=[.!?。！？])\s+(?=[A-Z0-9])")


    for m in pattern.finditer(text):
        end = m.start()
        sentence = text[start:end].strip()


        if sentence:
            leading = len(text[start:end]) - len(text[start:end].lstrip())
            trailing = len(text[start:end].rstrip())
            spans.append((start + leading, start + trailing, sentence))


        start = m.end()


    sentence = text[start:].strip()


    if sentence:
        leading = len(text[start:]) - len(text[start:].lstrip())
        spans.append((start + leading, len(text), sentence))


    return spans




def sentence_index_for_char(
    spans: list[tuple[int, int, str]],
    char_start: int,
) -> int | None:
    for i, (s, e, _sentence) in enumerate(spans):
        if s <= char_start < e:
            return i


    return None




def sentence_text_for_index(
    spans: list[tuple[int, int, str]],
    index: int | None,
) -> str:
    if index is None:
        return ""


    if 0 <= index < len(spans):
        return spans[index][2]


    return ""




def guess_role_hint(sentence: str, matched_text: str) -> str:
    """
    確定分類ではなく、LLMや後段処理へのヒント。
    """
    s = sentence.lower()
    m = matched_text.lower()


    if not s:
        return "uncertain"


    comparison_markers = [
        "compared with",
        "compared to",
        "in comparison",
        "whereas",
        "while",
        "unlike",
        "than",
        "contrast",
        "contrary",
    ]


    if any(x in s for x in comparison_markers):
        return "comparison_or_contrast"


    source_markers = [
        "derived from",
        "originated from",
        "isolated from",
        "cloned from",
        "from " + m,
    ]


    if any(x in s for x in source_markers):
        return "source_organism"


    engineering_markers = [
        "in " + m,
        "using " + m,
        "host",
        "strain",
        "overexpress",
        "expressed",
        "deleted",
        "knockout",
        "engineered",
        "produced",
        "production",
        "fermentation",
        "biosynthesis",
        "pathway",
    ]


    if any(x in s for x in engineering_markers):
        return "reported_or_engineered_host"


    return "mentioned"




def alias_regex(alias: str) -> re.Pattern:
    alias = normalize_spaces(alias)
    escaped = re.escape(alias)
    escaped = escaped.replace(r"\ ", r"\s+")


    # C. glutamicum のようなピリオド入りも拾える
    pattern = rf"(?<![A-Za-z0-9]){escaped}(?![A-Za-z0-9])"
    return re.compile(pattern, flags=re.I)




def build_alias_index(dictionary: list[dict[str, Any]]) -> list[dict[str, Any]]:
    alias_rows = []


    for organism in dictionary:
        tax_id = organism.get("tax_id")
        organism_id = organism.get("organism_id")
        canonical_name = organism.get("canonical_name")
        aliases = organism.get("aliases", [])


        if not tax_id or not organism_id or not canonical_name:
            continue


        if not isinstance(aliases, list):
            aliases = []


        for alias in aliases:
            if not isinstance(alias, str):
                continue


            alias = normalize_spaces(alias)


            if not alias:
                continue


            # 1語だけのaliasは誤爆しやすい
            if " " not in alias and "." not in alias:
                continue


            if len(alias) < 5:
                continue


            is_abbreviation = bool(re.match(r"^[A-Z]\.?\s+[a-z]", alias))


            alias_rows.append(
                {
                    "tax_id": int(tax_id),
                    "organism_id": organism_id,
                    "canonical_name": canonical_name,
                    "alias": alias,
                    "is_abbreviation": is_abbreviation,
                    "pattern": alias_regex(alias),
                }
            )


    # 長いaliasを優先
    alias_rows.sort(key=lambda x: len(x["alias"]), reverse=True)
    return alias_rows




def find_organism_mentions_in_text(
    text: str,
    alias_index: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    if not text:
        return []


    spans = sentence_spans(text)
    mentions = []
    seen = set()


    for item in alias_index:
        pattern = item["pattern"]


        for m in pattern.finditer(text):
            key = (item["tax_id"], m.start(), m.end())


            if key in seen:
                continue


            seen.add(key)


            sentence_index = sentence_index_for_char(spans, m.start())
            sentence_text = sentence_text_for_index(spans, sentence_index)


            confidence = 0.85 if item["is_abbreviation"] else 0.95


            mentions.append(
                {
                    "organism_id": item["organism_id"],
                    "tax_id": item["tax_id"],
                    "canonical_name": item["canonical_name"],
                    "matched_text": m.group(0),
                    "matched_alias": item["alias"],
                    "sentence_index": sentence_index,
                    "char_start": m.start(),
                    "char_end": m.end(),
                    "role_hint": guess_role_hint(sentence_text, m.group(0)),
                    "confidence": confidence,
                    "is_abbreviation": item["is_abbreviation"],
                }
            )


    # 同じ範囲に正式名と短いaliasが重複した場合、長い方を優先
    mentions.sort(key=lambda x: (x["char_start"], -(x["char_end"] - x["char_start"])))


    filtered = []
    occupied = []


    for item in mentions:
        s = item["char_start"]
        e = item["char_end"]


        overlap = False


        for os_, oe_ in occupied:
            if not (e <= os_ or oe_ <= s):
                overlap = True
                break


        if overlap:
            continue


        filtered.append(item)
        occupied.append((s, e))


    filtered.sort(key=lambda x: (x["char_start"], x["char_end"], x["tax_id"]))
    return filtered




def merge_mentions(
    existing: list[dict[str, Any]],
    generated: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    out = []
    seen = set()


    for item in (existing or []) + (generated or []):
        if not isinstance(item, dict):
            continue


        key = (
            item.get("organism_id"),
            item.get("matched_text"),
            item.get("char_start"),
            item.get("char_end"),
        )


        if key in seen:
            continue


        seen.add(key)
        out.append(item)


    return out




def annotate_rows_with_organisms(
    rows: list[dict[str, Any]],
    dictionary: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    alias_index = build_alias_index(dictionary)


    print(f"[annotate] organisms in dictionary: {len(dictionary)}")
    print(f"[annotate] alias patterns: {len(alias_index)}")


    annotated = []


    for i, row in enumerate(rows, start=1):
        text = row.get("context_text") or row.get("text") or ""


        if not isinstance(text, str):
            text = ""


        generated = find_organism_mentions_in_text(text, alias_index)
        existing = row.get("organism_mentions", [])


        if not isinstance(existing, list):
            existing = []


        row = dict(row)
        row["organism_mentions"] = merge_mentions(existing, generated)
        row["organism_annotation_source"] = "NCBI Taxonomy local dump"
        row["organism_annotated_at"] = now_utc_iso()


        annotated.append(row)


        if i % 1000 == 0:
            print(f"[annotate] {i}/{len(rows)} rows")


    return annotated




def count_mentions(rows: list[dict[str, Any]]) -> int:
    total = 0


    for row in rows:
        mentions = row.get("organism_mentions", [])


        if isinstance(mentions, list):
            total += len(mentions)


    return total




# =============================================================================
# main
# =============================================================================
def main() -> None:
    Path(ORGANISM_DIR).mkdir(parents=True, exist_ok=True)
    Path(TAXONOMY_CACHE_DIR).mkdir(parents=True, exist_ok=True)
    Path("Config/Chunks").mkdir(parents=True, exist_ok=True)


    input_path = Path(INPUT_CHUNKS_JSONL)
    output_path = Path(OUTPUT_CHUNKS_JSONL)
    dictionary_path = Path(ORGANISM_DICTIONARY_JSON)
    manifest_path = Path(ORGANISM_MANIFEST_JSON)


    print("=== Settings ===")
    print(f"INPUT_CHUNKS_JSONL={input_path}")
    print(f"OUTPUT_CHUNKS_JSONL={output_path}")
    print(f"ORGANISM_DICTIONARY_JSON={dictionary_path}")
    print(f"TAXONOMY_CACHE_DIR={TAXONOMY_CACHE_DIR}")
    print(f"FORCE_REFRESH_TAXONOMY_DB={FORCE_REFRESH_TAXONOMY_DB}")
    print(f"FORCE_REANNOTATE={FORCE_REANNOTATE}")


    if not input_path.exists():
        raise FileNotFoundError(f"入力JSONLが見つかりません: {input_path}")


    print("")
    print("=== Ensure local NCBI Taxonomy SQLite DB ===")
    db_path = ensure_taxonomy_sqlite()


    if (
        SKIP_IF_OUTPUT_IS_FRESH
        and not FORCE_REANNOTATE
        and file_is_fresh(output_path, [input_path, db_path])
        and file_is_fresh(dictionary_path, [input_path, db_path])
    ):
        print("[skip] organism annotation outputs are fresh.")
        print(f"  {dictionary_path}")
        print(f"  {output_path}")
        print("=== Done ===")
        return


    print("")
    print("=== Load chunks ===")
    rows = read_jsonl(input_path)
    print(f"rows={len(rows)}")


    if not rows:
        raise ValueError("入力JSONLに行がありません。")


    print("")
    print("=== Collect organism name candidates from chunks ===")
    candidate_names = collect_candidate_names(rows)
    print(f"candidate_names={len(candidate_names)}")


    print("")
    print("=== Build organism dictionary from local taxonomy DB ===")
    dictionary = build_dictionary_from_local_taxonomy(db_path, candidate_names)
    print(f"organisms={len(dictionary)}")


    write_json_atomic(dictionary_path, dictionary)
    write_organism_review_csv(dictionary)


    print(f"saved: {dictionary_path}")
    print(f"saved: {ORGANISM_REVIEW_CSV}")


    print("")
    print("=== Annotate chunks with organism mentions ===")
    annotated_rows = annotate_rows_with_organisms(rows, dictionary)
    mention_count = count_mentions(annotated_rows)
    print(f"organism_mentions={mention_count}")


    write_jsonl_atomic(output_path, annotated_rows)
    print(f"saved: {output_path}")


    source_pdf_count = len({
        str(r.get("source_pdf"))
        for r in annotated_rows
        if r.get("source_pdf")
    })


    manifest = {
        "input_chunks_jsonl": str(input_path),
        "output_chunks_jsonl": str(output_path),
        "organism_dictionary_json": str(dictionary_path),
        "organism_review_csv": ORGANISM_REVIEW_CSV,
        "taxonomy_sqlite": str(db_path),
        "record_count": len(annotated_rows),
        "source_pdf_count": source_pdf_count,
        "candidate_name_count": len(candidate_names),
        "organism_count": len(dictionary),
        "organism_mention_count": mention_count,
        "updated_at": now_utc_iso(),
    }


    write_json_atomic(manifest_path, manifest)
    print(f"manifest={manifest_path}")


    print("")
    print("=== Done ===")




if __name__ == "__main__":
    main()


