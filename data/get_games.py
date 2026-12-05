# pip install duckdb requests
import duckdb, requests, pathlib, datetime as dt

manifest = requests.get("https://data.deadlock-api.com/v1/manifest.json").json()
base = manifest["public_url"]
START_TS, END_TS = 1793865540, 1795713600      # start inclusive, end exclusive (unix seconds)
TEST_ONE_CHUNK = False                          # set False for the full run
OUT = pathlib.Path(__file__).resolve().parent / "ranked_games"
OUT.mkdir(exist_ok=True)
mp = manifest["tables"]["match_player"]
gen = mp.get("generation", 0)

def urls(table: str) -> list[str]:
    t = manifest["tables"][table]
    gen = t.get("generation", 0)
    return [f"{base}/{f['key']}" for f in t["files"]
            if t["policy"] == "snapshot" or f.get("generation", 0) == gen]

con = duckdb.connect()
con.execute("INSTALL httpfs; LOAD httpfs;")

# ---- ranked extraction for a unix-time window ----

def overlaps(f):
    a, b = f.get("min_start_time"), f.get("max_start_time")
    return a is None or b is None or (b >= START_TS and a < END_TS)   # keep files with no range info

files = [f for f in mp["files"] if f.get("generation", 0) == gen and overlaps(f)]
print(f"{len(files)} files, {sum(f['bytes'] for f in files)/1e9:.1f} GB, kinds: {sorted({f['kind'] for f in files})}", flush=True)
if input("Enter 'y' to continue, or a different string to cancel`").strip().lower() != "y":
    raise SystemExit
urls_win = [f"{base}/{f['key']}" for f in files]

COLS = """match_id, start_time, created_at, duration_s, match_mode, game_mode, winning_team,
  match_outcome, not_scored, average_badge, rank_interval, game_mode_version,
  "objectives.team_objective", "objectives.team", "objectives.destroyed_time_s",
  "objectives.first_damage_time_s", "mid_boss.team_killed", "mid_boss.team_claimed",
  "mid_boss.destroyed_time_s", account_id, player_slot, team, hero_id, assigned_lane,
  party, abandon_match_time_s, won, "death_details.game_time_s",
  "death_details.killer_player_slot", "death_details.death_pos", "death_details.death_duration_s",
  "items.game_time_s", "items.item_id", "items.upgrade_id", "items.sold_time_s", "items.flags",
  "stats.time_stamp_s", "stats.net_worth", "stats.kills", "stats.deaths", "stats.assists",
  "stats.level", "stats.max_health", "stats.weapon_power", "stats.tech_power",
  "stats.gold_treasure", "stats.player_damage" """

con.execute("SET TimeZone='UTC'")
lo = START_TS
while lo < END_TS:
    hi = min(lo + 86400, END_TS)
    final = OUT / f"chunk_{lo}_{hi}.parquet"
    if not final.exists():
        tmp = final.with_suffix(".tmp")
        con.execute(f"""
          COPY (SELECT {COLS} FROM read_parquet({urls_win!r}, union_by_name = true)
                WHERE start_time >= to_timestamp({lo}) AND start_time < to_timestamp({hi})
                  AND match_mode = 'Ranked'
                QUALIFY row_number() OVER (PARTITION BY match_id, account_id ORDER BY created_at DESC) = 1)
          TO '{tmp}' (FORMAT parquet, COMPRESSION zstd)""")
        tmp.replace(final)
    print("done", dt.datetime.fromtimestamp(lo, dt.timezone.utc), flush=True)
    if TEST_ONE_CHUNK:
        break
    lo = hi