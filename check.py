"""Print a readable summary of what the pipeline loaded into the warehouse.

Usage (after running the pipeline):   python check.py [optional_path_to_warehouse.duckdb]
"""
import sys

import duckdb

db = sys.argv[1] if len(sys.argv) > 1 else "warehouse.duckdb"
try:
    con = duckdb.connect(db, read_only=True)
except duckdb.IOException:
    sys.exit(f"Could not open {db}. Run the pipeline first (run_demo.bat).")


def show(title: str, sql: str) -> None:
    cur = con.execute(sql)
    cols = [d[0] for d in cur.description]
    print(f"\n=== {title} ===")
    print(" | ".join(cols))
    for row in cur.fetchall():
        print(" | ".join(str(v) for v in row))


show("Rows loaded per firmware version (normalised to one format)",
     "SELECT schema_version, count(*) AS rows, round(avg(temperature_c), 2) AS avg_temp_c, "
     "round(avg(humidity_pct), 1) AS avg_humidity FROM telemetry GROUP BY 1 ORDER BY 1")
show("Rejected messages (dead_letter) by reason",
     "SELECT reason, count(*) AS messages FROM dead_letter GROUP BY 1 ORDER BY 2 DESC")
show("Schema drift detected",
     "SELECT schema_version, inferred, added_fields, missing_fields, sum(message_count) AS messages "
     "FROM schema_drift_log GROUP BY ALL ORDER BY 5 DESC")
show("Sample enriched rows",
     "SELECT device_id, event_time, temperature_c, temperature_f, humidity_pct, region, schema_version, extras "
     "FROM telemetry ORDER BY event_time LIMIT 5")
show("Totals", "SELECT (SELECT count(*) FROM telemetry) AS clean_rows, "
               "(SELECT count(*) FROM dead_letter) AS rejected_rows")
