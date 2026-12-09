"""Tests du chargement bronze (lecture brute des CSV Olist, contrôle du schéma, métadonnées)."""

from pathlib import Path

import pytest

import olist_to_bronze as bronze

ROOT = Path(__file__).resolve().parents[1]


def test_clean_header_removes_bom_and_carriage_return():
    assert bronze.clean_header("\ufeffproduct_category_name") == "product_category_name"
    assert bronze.clean_header("review_answer_timestamp\r") == "review_answer_timestamp"


def test_check_columns_rejects_unexpected_schema():
    expected = ("a", "b")
    bronze.check_columns(["a", "b"], expected, "t")
    with pytest.raises(ValueError, match="manquantes=\\['b'\\]"):
        bronze.check_columns(["a", "c"], expected, "t")


def test_raw_read_keeps_text_multiline_bom_and_crlf(spark, tmp_path):
    raw_dir = tmp_path / "date=2026-12-07"
    raw_dir.mkdir()
    # Avis : fins de ligne Windows et commentaire sur plusieurs lignes avec guillemets doublés.
    (raw_dir / "olist_order_reviews_dataset.csv").write_bytes(
        b'"review_id","order_id","review_score","review_comment_title","review_comment_message",'
        b'"review_creation_date","review_answer_timestamp"\r\n'
        b'"r1","o1","5","","Tr\xc3\xa8s bien\r\nlivr\xc3\xa9 \xc3\xa0 temps ""super""","2018-01-18 00:00:00",'
        b'"2018-01-18 21:46:59"\r\n'
        b'"r2","o2","1","","","2018-03-10 00:00:00","2018-03-11 03:05:13"\r\n'
    )
    # Traduction : BOM UTF-8 en tête de fichier, champs sans guillemets.
    (raw_dir / "product_category_name_translation.csv").write_bytes(
        b"\xef\xbb\xbfproduct_category_name,product_category_name_english\r\nbeleza_saude,health_beauty\r\n"
    )

    reviews = bronze.prepare_bronze(spark, "olist_order_reviews", str(raw_dir), "2026-12-07")
    rows = {r.review_id: r for r in reviews.collect()}
    assert len(rows) == 2
    assert rows["r1"].review_comment_message.startswith("Très bien")
    assert '"super"' in rows["r1"].review_comment_message
    assert rows["r1"].review_answer_timestamp == "2018-01-18 21:46:59"  # \r supprimé
    assert dict(reviews.dtypes)["review_score"] == "string"  # aucun typage en bronze
    assert dict(reviews.dtypes)["_ingest_date"] == "date"
    assert str(rows["r2"]._ingest_date) == "2026-12-07"
    assert rows["r2"].origine == "reel"

    translation = bronze.prepare_bronze(spark, "product_category_translation", str(raw_dir), "2026-12-07")
    assert translation.columns[:2] == ["product_category_name", "product_category_name_english"]
    assert translation.first().product_category_name_english == "health_beauty"


def test_synthetic_rows_are_tagged(spark, tmp_path):
    raw_dir = tmp_path / "date=2026-12-07"
    raw_dir.mkdir()
    (raw_dir / "olist_sellers_dataset.csv").write_text(
        "seller_id,seller_zip_code_prefix,seller_city,seller_state\ns1,01000,sao paulo,SP\n", encoding="utf-8")
    df = bronze.prepare_bronze(spark, "olist_sellers", str(raw_dir), "2026-12-07", "synthetique")
    assert df.columns[-4:] == list(bronze.METADATA_COLUMNS)  # même ordre que la table
    assert df.first().origine == "synthetique"


def test_schema_evolution_adds_only_missing_columns():
    old_table = ["seller_id", "_ingest_date", "_source_file", "_ingested_at"]
    assert bronze.missing_metadata_columns(old_table) == ["origine"]
    assert bronze.missing_metadata_columns(old_table + ["origine"]) == []


def test_sql_ddl_file_matches_the_job():
    ddl_file = (ROOT / "sql/ddl/01_bronze_olist.sql").read_text(encoding="utf-8")
    for source in bronze.SOURCES.values():
        for spec, table in source.items():
            assert bronze.bronze_ddl(spec, table=table) in ddl_file
