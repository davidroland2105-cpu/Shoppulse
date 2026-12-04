"""ShopPulse - anomaly alerts.

Rule: a COMPLETE minute is anomalous when its number of purchases deviates
from the hourly baseline by at least `sigma` standard deviations.
    z = (orders - avg) / std
    z <= -sigma  ->  DROP   (e.g. broken checkout)
    z >=  sigma  ->  SPIKE  (e.g. a product suddenly becomes popular)

Baseline file (CSV, one row per hour of the day, UTC):
    hour,avg_purchases_per_min,std_purchases_per_min
For now speed/baseline_mock.csv is a MOCK; Andreea's real table replaces it.

Redis keys written:
    alerts:feed           sorted set, score = minute epoch, member = readable text (last 50)
    alerts:active_count   number of alerts in the last 15 minutes of data
    alerts:last_checked   epoch of the last minute that was evaluated
"""
import csv
from datetime import datetime, timezone

# A minute counts as complete only when it is this far behind the newest minute:
# 60 s (its own length) + 120 s (the Spark watermark).
COMPLETE_DELAY = 180
ACTIVE_WINDOW = 15 * 60
FEED_SIZE = 50


def load_baseline(path):
    """Return {hour: (avg, std)} for the 24 hours of the day."""
    baseline = {}
    with open(path, newline="") as f:
        for row in csv.DictReader(f):
            baseline[int(row["hour"])] = (float(row["avg_purchases_per_min"]),
                                          float(row["std_purchases_per_min"]))
    if sorted(baseline) != list(range(24)):
        raise ValueError(f"baseline {path} must contain hours 0..23")
    return baseline


def check_alerts(r, latest_minute, baseline, sigma=3.0):
    """Evaluate every complete minute not evaluated yet. Returns the new alerts."""
    cutoff = latest_minute - COMPLETE_DELAY

    last = r.get("alerts:last_checked")
    if last is None:
        first = r.zrange("kpi:minutes", 0, 0)
        if not first:
            return []
        nxt = int(first[0])
    else:
        nxt = int(last) + 60

    new_alerts = []
    checked = None
    while nxt <= cutoff:
        h = r.hgetall(f"kpi:min:{nxt}")
        orders = int(h.get("orders", 0))          # a minute with no data = 0 purchases
        avg, std = baseline[(nxt // 3600) % 24]
        if std > 0:
            z = (orders - avg) / std
            if abs(z) >= sigma:
                kind = "DROP" if z < 0 else "SPIKE"
                when = datetime.fromtimestamp(nxt, timezone.utc).strftime("%Y-%m-%d %H:%M")
                text = (f"{when} UTC | {kind} | purchases {orders} "
                        f"(expected {avg:.0f} +/- {std:.0f}, z={z:.1f})")
                r.zadd("alerts:feed", {text: nxt})
                new_alerts.append(text)
        checked = nxt
        nxt += 60

    if checked is not None:
        r.set("alerts:last_checked", checked)
    r.zremrangebyrank("alerts:feed", 0, -(FEED_SIZE + 1))      # keep the last 50
    r.set("alerts:active_count",
          r.zcount("alerts:feed", latest_minute - ACTIVE_WINDOW, "+inf"))
    return new_alerts
