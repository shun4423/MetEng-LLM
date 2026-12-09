# MetEng-LLM
Supplementary materials 

# Database RAG preparation pipeline

Six Python scripts extract PDF contents and metadata, assemble annotated chunks,
generate embeddings, and import graph/vector data into Neo4j.

## Requirements

- Python environment compatible with the listed dependencies (specific versions not integration-tested).
- An accessible Neo4j instance supporting the vector-index syntax used by `05_import_neo4j.py`.
- Sufficient disk space and RAM for PDF conversion, taxonomy caches, and embedding models.
- Internet access may be needed for model downloads and PubChem, ChEBI and NCBI taxonomy resources.

```bash
python -m venv .venv
source .venv/bin/activate     # Windows: .venv\Scripts\activate
python -m pip install -r requirements.txt
```

## Run order

Place PDFs in `PDFs/` and execute from this repository directory:

```bash
python 01a_rag_extractor.py
python 01b_metadata_extract.py
python 02_JSON_to_chunks.py
python 03a_annotation_organism.py
python 04_embed_chunks.py
```

The scripts create intermediate files in `PDFs_json/` and `Config/` (see each
script's constants and comments). `01b_metadata_extract.py` currently uses
`PDFs/` as its input when invoked directly; although its function also supports
`PDFs_new/`, this is not the default entry-point behavior.

## Import to Neo4j

Set connection parameters in your shell; replace the example password with a
real credential. `.env.example` is a reference only; the scripts do **not**
automatically load an `.env` file.

```bash
export NEO4J_URI=bolt://localhost:7687
export NEO4J_USER=neo4j
export NEO4J_PASSWORD='YOUR_REAL_PASSWORD'
export NEO4J_DATABASE=neo4j
python 05_import_neo4j.py
```

Do **not** use a shared or production database without first reviewing the
Cypher statements and testing against a disposable database. The import uses
upserts and may modify existing nodes/relationships with matching identifiers.

### Destructive operations (opt-in)

All three operations are disabled unless explicitly enabled:

- `NEO4J_RESET_DATABASE=true` deletes **all** nodes and relationships in the target database, not only this pipeline's content. It additionally requires `NEO4J_CONFIRM_RESET=DELETE:<database>`.
- `NEO4J_SYNC_DELETE_MISSING_CHUNKS=true` deletes chunks absent from the current input; it additionally requires `NEO4J_CONFIRM_SYNC_DELETE=DELETE_MISSING:<database>`.
- `NEO4J_RECREATE_VECTOR_INDEX=true` drops and recreates the configured vector index; it additionally requires `NEO4J_CONFIRM_RECREATE_INDEX=RECREATE_INDEX:<database>`.

Back up the target database and verify its name before enabling any of these.