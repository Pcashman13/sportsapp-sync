"""
refresh_stale_videos.py — keep stored YouTube details under 30 days old
========================================================================
YouTube's API rules expect video details we store (titles, thumbnails,
view counts) to be refreshed or removed after about 30 days. The nightly
fetch only touches videos from the last 2 days, so older ones went stale.

Each run:
  1. Takes the videos in player_videos not refreshed in 25+ days, oldest
     first (up to --limit videos).
  2. Asks YouTube about them, 50 per call (1 quota unit per call).
  3. Still public and embeddable → title, thumbnail, view count and
     last_updated are refreshed.
     Gone, private or no longer embeddable → removed from player_videos,
     so dead clips stop showing in the app.
     A call that fails (network, quota) changes nothing.
  4. Daily recap clips older than 30 days are removed (each recap keeps a
     frozen copy of a clip's details). --keep-recaps skips this.

Quota: the default --limit 3000 is at most 60 units a night. All ~46,000
videos come round about every 25–30 days. The first catch-up run:
    python3 refresh_stale_videos.py --limit 45000     (~900 units)

Uses the same YOUTUBE_API_KEY environment variable and db_connect as
fetch_youtube_videos.py. Nothing is printed about the key.

Usage:
    .venv/bin/python refresh_stale_videos.py              # nightly
    .venv/bin/python refresh_stale_videos.py --dry-run    # report only
"""

import argparse
import logging
import os
import sys
import time

import requests
from db_connect import get_conn

API = "https://www.googleapis.com/youtube/v3/videos"
STALE_DAYS = 25
RECAP_DAYS = 30

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s",
                    datefmt="%Y-%m-%d %H:%M:%S")
log = logging.getLogger("refresh_stale_videos")


def ask_youtube(key, ids):
    """{video_id: item} for the ids YouTube still knows, or None if the
    call failed, or 'QUOTA' when the daily quota is used up."""
    try:
        r = requests.get(API, params={"id": ",".join(ids), "part": "snippet,statistics,status",
                                      "maxResults": 50, "key": key}, timeout=20)
    except Exception as e:
        log.warning("  request error: %s", type(e).__name__)
        return None
    if r.status_code == 403:
        try:
            reason = r.json().get("error", {}).get("errors", [{}])[0].get("reason", "")
        except Exception:
            reason = ""
        if "quota" in reason.lower():
            return "QUOTA"
        log.warning("  403: %s", reason)
        return None
    if r.status_code != 200:
        log.warning("  HTTP %s", r.status_code)
        return None
    return {it["id"]: it for it in r.json().get("items", [])}


def best_thumb(snippet):
    t = snippet.get("thumbnails", {})
    return (t.get("maxres") or t.get("high") or t.get("medium") or t.get("default") or {}).get("url")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=3000, help="most videos to check this run")
    ap.add_argument("--dry-run", action="store_true", help="ask YouTube, change nothing")
    ap.add_argument("--keep-recaps", action="store_true", help="don't trim old recap clips")
    a = ap.parse_args()

    key = os.environ.get("YOUTUBE_API_KEY", "")
    if not key:
        print("Set the YOUTUBE_API_KEY environment variable before running.")
        sys.exit(1)

    conn = get_conn()
    c = conn.cursor()
    c.execute("""
        SELECT video_id FROM player_videos
        GROUP BY video_id
        HAVING MAX(last_updated) < NOW() - make_interval(days => %s)
        ORDER BY MAX(last_updated)
        LIMIT %s
    """, (STALE_DAYS, a.limit))
    ids = [r[0] for r in c.fetchall()]
    log.info("Stale videos to check: %d (not refreshed in %d+ days)%s",
             len(ids), STALE_DAYS, "  [DRY RUN]" if a.dry_run else "")

    calls = refreshed = removed = failed = 0
    for i in range(0, len(ids), 50):
        batch = ids[i:i + 50]
        found = ask_youtube(key, batch)
        calls += 1
        if found == "QUOTA":
            log.warning("  quota used up — stopping; the rest wait for the next run")
            break
        if found is None:
            failed += len(batch)
            continue
        gone = []
        for vid in batch:
            it = found.get(vid)
            status = (it or {}).get("status", {})
            if (it is None or status.get("privacyStatus") != "public"
                    or status.get("embeddable") is False):
                gone.append(vid)
                continue
            sn = it.get("snippet", {})
            views = int(it.get("statistics", {}).get("viewCount", 0) or 0)
            if not a.dry_run:
                c.execute("""
                    UPDATE player_videos
                    SET title = %s, thumbnail_url = COALESCE(%s, thumbnail_url),
                        view_count = %s, last_updated = NOW()
                    WHERE video_id = %s
                """, (sn.get("title", ""), best_thumb(sn), views, vid))
            refreshed += 1
        if gone and not a.dry_run:
            c.execute("DELETE FROM player_videos WHERE video_id = ANY(%s)", (gone,))
        removed += len(gone)
        if not a.dry_run:
            conn.commit()
        if calls % 50 == 0:
            log.info("  … %d checked, %d refreshed, %d removed", i + len(batch), refreshed, removed)
        time.sleep(0.1)

    recaps = 0
    if not a.keep_recaps:
        try:
            if a.dry_run:
                c.execute("SELECT count(*) FROM daily_recap_shorts WHERE recap_day < CURRENT_DATE - %s",
                          (RECAP_DAYS,))
                recaps = c.fetchone()[0]
            else:
                c.execute("DELETE FROM daily_recap_shorts WHERE recap_day < CURRENT_DATE - %s",
                          (RECAP_DAYS,))
                recaps = c.rowcount
                conn.commit()
        except Exception as e:
            conn.rollback()
            log.warning("  recap trim skipped: %s", type(e).__name__)

    conn.close()
    log.info("Done. YouTube calls (quota units): %d · refreshed: %d · removed (gone/private/"
             "not embeddable): %d · left for next run after errors: %d · old recap clips %s: %d",
             calls, refreshed, removed, failed, "to trim" if a.dry_run else "trimmed", recaps)


if __name__ == "__main__":
    main()
