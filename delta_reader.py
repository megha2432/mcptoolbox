from spark_session import get_spark

DELTA_ROOT_PATH = "gs://ireland-all-eu-datascience-adhoc-internal-zeotap-com/observability_delta2"

def load_org(org_id: str):
    spark = get_spark()

    return (
        spark.read
        .format("delta")
        .load(DELTA_ROOT_PATH)
        .where(f"orgId = '{org_id}'")
    )
