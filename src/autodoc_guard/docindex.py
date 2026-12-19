"""Searchable index of validated inspection documents. Incremental: only documents not indexed yet are embedded."""
from . import config as C, store as S


def build(spark):
    spark.sql(f"""MERGE INTO {S.T('gold_document_index')} t USING (
        SELECT r.report_id, r.work_order_id, r.source_path, r.content_hash, b.payload AS document_text,
               CAST(ai_query('{C.EMBED_MODEL}', b.payload) AS ARRAY<FLOAT>) AS embedding, '{C.EMBED_MODEL}' AS model,
               current_timestamp() AS indexed_ts
        FROM {S.T('silver_reports')} r JOIN {S.T('bronze_raw')} b
          ON b.source_path = r.source_path AND b.content_hash = r.content_hash
        LEFT ANTI JOIN {S.T('gold_document_index')} x ON x.report_id = r.report_id) s
        ON t.report_id = s.report_id WHEN NOT MATCHED THEN INSERT *""")
    return spark.table(S.T("gold_document_index")).count()


def search(spark, question, k=5):
    """Documents closest in meaning to the question, with their source file and current risk band."""
    return spark.sql(f"""WITH q AS (SELECT CAST(ai_query('{C.EMBED_MODEL}', :q) AS ARRAY<FLOAT>) AS v),
        s AS (SELECT d.*, aggregate(zip_with(d.embedding, q.v, (a, b) -> double(a) * b), 0D, (x, y) -> x + y) /
              sqrt(aggregate(d.embedding, 0D, (x, y) -> x + double(y) * y) * aggregate(q.v, 0D, (x, y) -> x + double(y) * y)) AS sim
              FROM {S.T('gold_document_index')} d CROSS JOIN q)
        SELECT s.report_id, s.work_order_id, round(s.sim, 3) AS similarity, g.risk_band, s.document_text, s.source_path
        FROM s LEFT JOIN {S.T('gold_risk_scores')} g USING (work_order_id) ORDER BY s.sim DESC LIMIT {int(k)}""", args={"q": question})
