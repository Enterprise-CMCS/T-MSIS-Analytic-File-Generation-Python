"""
Unit tests for RX_Metadata quantity precision.

These tests verify that the truncation of RX_QTY_ACTL and RX_QTY_ALOWD was removed for MDA-3463,
and that they now cast to DECIMAL(18,9) in RX_Metadata.line_columns to match
the T-MSIS source format.

The Metadata tests use PyTest and do not require a local SparkSession or
Java runtime. The PySpark tests apply the line_columns expression to small
values and check that every value keeps exactly 9 digits after the decimal.
"""

from decimal import Decimal

import pytest

from taf.RX.RX_Metadata import RX_Metadata


qty_columns = ["RX_QTY_ACTL", "RX_QTY_ALOWD"]


def test_qty_columns_cast_to_decimal_18_9():
    for column in qty_columns:
        assert f"CAST({column} AS DECIMAL(18,9)) AS {column}" in RX_Metadata.line_columns


"""****Negative tests to ensure that the old truncation logic was removed****
The old code multiplied by 1000, used FLOOR/CEIL and cast to DECIMAL(12,3)"""

def test_truncation_logic_is_removed():
    for column in qty_columns:
        for expression in RX_Metadata.line_columns:
            if expression.upper().endswith(f"AS {column}"):
                assert "FLOOR" not in expression.upper()
                assert "CEIL" not in expression.upper()
                assert "* 1000" not in expression
                assert "DECIMAL(12,3)" not in expression.upper()


"""****PySpark tests to ensure that small values are not truncated****
Each input value and the exact output expected with 9 digits after the decimal"""

small_values = {
    "0.0005": "0.000500000",
    "0.0001": "0.000100000",
    "0.000000001": "0.000000001",
    "0.123456789": "0.123456789",
    "-0.0005": "-0.000500000",
    "12.5": "12.500000000",
    "999999999.999999999": "999999999.999999999",
}


@pytest.fixture(scope="module")
def spark():
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    session = SparkSession.getActiveSession()
    if session is None:
        try:
            session = SparkSession.builder.master("local[1]").appName("taf-qty-tests").getOrCreate()
        except Exception as error:
            pytest.skip(f"SparkSession not available: {error}")
    return session


def test_small_values_keep_9_digits(spark):
    for column in qty_columns:
        expression = f"CAST({column} AS DECIMAL(18,9)) AS {column}"
        assert expression in RX_Metadata.line_columns

        source = spark.createDataFrame(
            [(Decimal(value),) for value in small_values], f"{column} decimal(18,9)"
        )
        result = source.selectExpr(expression)

        assert result.schema[column].dataType.simpleString() == "decimal(18,9)"

        output = [format(row[column], "f") for row in result.collect()]
        assert output == list(small_values.values())


def test_old_logic_truncated_small_values(spark):
    column = qty_columns[0]
    old_expression = (
        f"CAST(CASE WHEN {column} >= 0 THEN FLOOR({column} * 1000)/1000 "
        f"ELSE CEIL({column} * 1000)/1000 END AS DECIMAL(12,3)) AS {column}"
    )
    source = spark.createDataFrame([(Decimal("0.0005"),)], f"{column} decimal(18,9)")

    assert format(source.selectExpr(old_expression).collect()[0][column], "f") == "0.000"
