"""Check that streaming has a Gold reference to read at startup."""


def require_gold_reference(spark, settings):
    table = settings.gold_card_averages_table
    if not spark.catalog.tableExists(table):
        raise RuntimeError(f"Gold reference {table} is missing. Initialize Iceberg and bootstrap Gold.")
    reference = spark.read.table(table)
    if reference.isEmpty():
        raise RuntimeError(f"Gold reference {table} is empty. Bootstrap Gold before starting streaming.")
    return reference
