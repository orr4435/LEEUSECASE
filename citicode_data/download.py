"""
CitiCode — One-time data downloader
Downloads Parcels + Cartegraph Tasks from Sarasota County ArcGIS
Output: parcels.json, tasks.json  (~500MB total)
Run: python download.py
"""

import asyncio
import aiohttp
import json
import time
import sys
from pathlib import Path

# ── Config ────────────────────────────────────────────────
PAGE_SIZE   = 2000
CONCURRENCY = 10          # parallel requests (safe for public ArcGIS)
OUT_DIR     = Path(__file__).parent

ENDPOINTS = {
    "tasks": {
        "url": "https://services3.arcgis.com/icrWMv7eBkctFu1f/arcgis/rest/services/Cartegraph_Work_Task_Coley_Point_View/FeatureServer/0/query",
        "fields": "TASKID,Activity,Status,Street,City,LocationDescription,ActualStartDate,ActualStopDate,"
                  "TotalCost,LaborCost,MaterialCost,EquipmentCost,LaborHours,"
                  "Latitude,Longitude,AssetID,AssetType,Department,Priority,WorkOrder,Notes",
        "geometry": "false",
        "out":  OUT_DIR / "tasks.json",
    },
    "parcels": {
        "url": "https://services3.arcgis.com/icrWMv7eBkctFu1f/arcgis/rest/services/ParcelHosted/FeatureServer/0/query",
        "fields": "OBJECTID,ACCOUNT,FULLADDRESS,ZONING,JUST,ASSD,GRND_AREA,LIVING,YRBL,STCD,MUNICIPALITY,LastUpdate",
        "geometry": "true",   # need polygons for map display
        "out":  OUT_DIR / "parcels.geojson",
    },
}

# ── Helpers ───────────────────────────────────────────────
def build_params(endpoint, offset):
    p = {
        "where":             "1=1",
        "outFields":         endpoint["fields"],
        "returnGeometry":    endpoint["geometry"],
        "resultOffset":      offset,
        "resultRecordCount": PAGE_SIZE,
        "f":                 "geojson" if endpoint["geometry"] == "true" else "json",
    }
    return p

async def fetch_page(session, sem, url, params, name, page_num):
    async with sem:
        for attempt in range(3):
            try:
                async with session.get(url, params=params, timeout=aiohttp.ClientTimeout(total=30)) as r:
                    if r.status != 200:
                        raise Exception(f"HTTP {r.status}")
                    return await r.json(content_type=None)
            except Exception as e:
                if attempt == 2:
                    print(f"\n  ⚠  {name} page {page_num} failed: {e}")
                    return None
                await asyncio.sleep(1 * (attempt + 1))

async def download(name, endpoint):
    url = endpoint["url"]
    out = endpoint["out"]
    is_geo = endpoint["geometry"] == "true"

    print(f"\n▶  {name}")
    print(f"   Counting records…", end="", flush=True)

    async with aiohttp.ClientSession() as session:
        # Get total count
        r = await session.get(url, params={"where": "1=1", "returnCountOnly": "true", "f": "json"},
                              timeout=aiohttp.ClientTimeout(total=15))
        count_data = await r.json(content_type=None)
        total = count_data.get("count", 0)
        pages = (total + PAGE_SIZE - 1) // PAGE_SIZE
        print(f" {total:,} records → {pages} pages")

        # Build all page tasks
        sem = asyncio.Semaphore(CONCURRENCY)
        tasks = []
        for page in range(pages):
            params = build_params(endpoint, page * PAGE_SIZE)
            tasks.append(fetch_page(session, sem, url, params, name, page + 1))

        # Run with progress
        results = []
        done = 0
        t0 = time.time()
        for coro in asyncio.as_completed(tasks):
            data = await coro
            if data:
                results.append(data)
            done += 1
            pct = done / pages * 100
            elapsed = time.time() - t0
            eta = (elapsed / done) * (pages - done) if done else 0
            print(f"\r   {pct:5.1f}%  {done}/{pages} pages  ETA {eta:.0f}s   ", end="", flush=True)

        print(f"\r   ✓ Done in {time.time()-t0:.1f}s" + " " * 30)

    # Merge and save
    print(f"   Merging and writing {out.name}…", end="", flush=True)
    if is_geo:
        features = []
        for page_data in results:
            features.extend(page_data.get("features", []))
        output = {"type": "FeatureCollection", "features": features}
        out.write_text(json.dumps(output, separators=(",", ":")), encoding="utf-8")
        print(f" {len(features):,} features, {out.stat().st_size/1e6:.1f} MB")
    else:
        records = []
        for page_data in results:
            for f in page_data.get("features", []):
                records.append(f.get("attributes", f))
        out.write_text(json.dumps(records, separators=(",", ":")), encoding="utf-8")
        print(f" {len(records):,} records, {out.stat().st_size/1e6:.1f} MB")

# ── Main ──────────────────────────────────────────────────
async def main():
    print("=" * 50)
    print("  CitiCode — Sarasota County Data Downloader")
    print("=" * 50)
    t_start = time.time()

    # Download tasks first (no geometry = faster)
    await download("tasks", ENDPOINTS["tasks"])
    # Then parcels (has geometry = heavier)
    await download("parcels", ENDPOINTS["parcels"])

    total_time = time.time() - t_start
    print(f"\n✅  All done in {total_time/60:.1f} minutes")
    print(f"   Files saved to: {OUT_DIR}")
    sizes = {k: (OUT_DIR / (ENDPOINTS[k]["out"].name)).stat().st_size / 1e6
             for k in ENDPOINTS if (OUT_DIR / ENDPOINTS[k]["out"].name).exists()}
    for k, s in sizes.items():
        print(f"   {ENDPOINTS[k]['out'].name}: {s:.1f} MB")

if __name__ == "__main__":
    # Check Python version
    if sys.version_info < (3, 8):
        sys.exit("Python 3.8+ required")
    try:
        import aiohttp
    except ImportError:
        sys.exit("Run: pip install aiohttp")
    asyncio.run(main())
