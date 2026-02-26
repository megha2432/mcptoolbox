import traceback
from fastapi import FastAPI, Query, HTTPException
from fastapi.concurrency import run_in_threadpool
from pyspark.sql.functions import col

from delta_reader import load_org

app = FastAPI()


@app.get("/health")
def health():
    return {"ok": True}


def spark_recent_events(org_id: str, limit: int):
    df = load_org(org_id)

    rows = (
        df.select("orgId", "serviceName", "eventType", "timestamp")
          .orderBy(col("timestamp").desc())
          .limit(limit)
          .collect()
    )

    return [
        {
            "orgId": r["orgId"],
            "serviceName": r["serviceName"],
            "eventType": r["eventType"],
            "timestamp": str(r["timestamp"]),
        }
        for r in rows
    ]


@app.get("/recent_events")
async def get_recent_events(
    org_id: str = Query(...),
    limit: int = Query(10, le=100),
):
    try:
        events = await run_in_threadpool(spark_recent_events, org_id, limit)
        return {
            "org_id": org_id,
            "count": len(events),
            "events": events,
        }

    except Exception as e:
        traceback.print_exc()
        raise HTTPException(status_code=500, detail=str(e))
