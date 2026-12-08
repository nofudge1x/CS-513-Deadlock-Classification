# Course : CS 513- Data Mining & Machine Learning
# First Name : David, Lewis, Stephen
# Last Name : Kim, Goldenberg, D'Agostino
# purpose : check if data is cleaned
import duckdb, pathlib

# Same folder logic as the download script (relative to this file, not your terminal's folder)
FOLDER = pathlib.Path(__file__).resolve().parent / "ranked_games_cleaned"
pattern = (FOLDER / "chunk_*.parquet").as_posix()

con = duckdb.connect()
con.execute(f"CREATE VIEW g AS SELECT *, filename FROM read_parquet('{pattern}', filename=true)")

print("Check 1: matches that appear in more than one chunk (expect 0)")
con.sql("""
    SELECT count(*) AS matches_in_multiple_chunks FROM (
        SELECT match_id FROM g GROUP BY match_id HAVING count(DISTINCT filename) > 1)
""").show()

print("Check 2: season split (after filtering, expect only rank_interval 2)")
con.sql("""
    SELECT rank_interval, count(DISTINCT match_id) AS matches,
           min(start_time) AS first_start, max(start_time) AS last_start
    FROM g GROUP BY ALL ORDER BY 1
""").show()

print("Check 3: cleaning rules held (expect 0, 0, 600 or more)")
con.sql("""
    SELECT count(*) FILTER (WHERE abandon_match_time_s > 0) AS abandon_rows,
           count(*) FILTER (WHERE not_scored) AS unscored_rows,
           min(duration_s) AS min_duration_s
    FROM g
""").show()

print("Check 4: matches without exactly 12 rows (expect 0)")
con.sql("""
    SELECT count(*) AS matches_not_12_rows FROM (
        SELECT match_id FROM g GROUP BY match_id HAVING count(*) <> 12)
""").show()