"""Generate one day of synthetic TowerSense data, with deliberate errors."""
import argparse
import csv
import json
import random
from datetime import date, datetime, timedelta
from pathlib import Path

# (province, city, suburb)
PLACES = [
    ("Gauteng", "Johannesburg", "Soweto"),
    ("Gauteng", "Johannesburg", "Sandton"),
    ("Gauteng", "Pretoria", "Hatfield"),
    ("Western Cape", "Cape Town", "Khayelitsha"),
    ("Western Cape", "Cape Town", "Bellville"),
    ("KwaZulu-Natal", "Durban", "Umlazi"),
    ("Eastern Cape", "Gqeberha", "Summerstrand"),
    ("Limpopo", "Polokwane", "Seshego"),
]

COMPLAINTS = [
    "Calls keep dropping in {suburb} since this morning",
    "My data is very slow around {suburb}",
    "No signal at all in {suburb}, please fix it",
    "I was charged twice for my data bundle",
    "How do I change my plan?",
]


def write_csv(path, header, rows):
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(header)
        writer.writerows(rows)


def make_towers(count):
    rng = random.Random(1)  # fixed seed: towers are the same in every batch
    return [
        [f"T{i:04d}", *rng.choice(PLACES), rng.choice(["3G", "4G", "5G"])]
        for i in range(1, count + 1)
    ]


def make_subscribers(count):
    rng = random.Random(2)  # fixed seed: subscribers are the same in every batch
    provinces = sorted({p[0] for p in PLACES})
    return [
        [f"S{i:06d}", rng.choice(provinces), rng.choice(["prepaid", "contract"]),
         date(2020, 1, 1) + timedelta(days=rng.randrange(2000))]
        for i in range(1, count + 1)
    ]


def make_session(rng, number, batch_date, subscribers, towers, bad_towers):
    tower_id = rng.choice(towers)[0]
    bad = tower_id in bad_towers
    start = datetime.combine(batch_date, datetime.min.time()) + timedelta(
        seconds=rng.randrange(86400))
    return [
        f"{batch_date:%Y%m%d}-{number:07d}",
        rng.choice(subscribers)[0],
        tower_id,
        start.isoformat(sep=" "),
        rng.randint(1, 3600),
        round(rng.expovariate(1 / 25), 2),
        rng.randint(-120, -100) if bad else rng.randint(-100, -60),
        int(rng.random() < (0.30 if bad else 0.02)),
    ]


def plant_errors(rng, sessions):
    """Damage about 2% of rows and return the exact number of each error."""
    n = len(sessions) // 200  # 0.5% per error type
    picked = rng.sample(range(len(sessions)), n * 4)
    negative, unknown, missing, copied = (picked[i * n:(i + 1) * n] for i in range(4))
    for i in negative:
        sessions[i][4] = -sessions[i][4]
    for i in unknown:
        sessions[i][2] = "T9999"
    for i in missing:
        sessions[i][6] = ""
    sessions.extend([list(sessions[i]) for i in copied])
    rng.shuffle(sessions)
    return {"negative_duration": n, "unknown_tower": n,
            "missing_signal": n, "duplicate_rows": n}


def make_complaints(rng, count, batch_date, sessions, towers, bad_towers):
    suburbs = {t[0]: t[3] for t in towers}
    valid = [s for s in sessions if s[2] in suburbs]
    troubled = [s for s in valid if s[2] in bad_towers]
    rows = []
    for i in range(1, count + 1):
        # 60% of complaints come from people who used a faulty tower
        from_bad = rng.random() < 0.6
        session = rng.choice(troubled if from_bad else valid)
        text = rng.choice(COMPLAINTS[:3] if from_bad else COMPLAINTS)
        created = datetime.fromisoformat(session[3]) + timedelta(
            minutes=rng.randint(5, 180))
        rows.append([f"C{batch_date:%Y%m%d}-{i:05d}", session[1],
                     created.isoformat(sep=" "),
                     text.format(suburb=suburbs[session[2]])])
    return rows


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch-date", type=date.fromisoformat, required=True)
    parser.add_argument("--sessions", type=int, default=1_000_000)
    parser.add_argument("--out", default="data/raw")
    args = parser.parse_args()

    # Same date gives the same data, so reruns are repeatable
    rng = random.Random(args.batch_date.toordinal())
    out = Path(args.out) / f"batch_date={args.batch_date}"
    out.mkdir(parents=True, exist_ok=True)

    towers = make_towers(500)
    subscribers = make_subscribers(50_000)
    bad_towers = {t[0] for t in rng.sample(towers, 10)}
    sessions = [
        make_session(rng, i, args.batch_date, subscribers, towers, bad_towers)
        for i in range(1, args.sessions + 1)
    ]
    errors = plant_errors(rng, sessions)
    complaints = make_complaints(rng, 2000, args.batch_date, sessions, towers, bad_towers)

    write_csv(out / "towers.csv",
              ["tower_id", "province", "city", "suburb", "technology"], towers)
    write_csv(out / "subscribers.csv",
              ["subscriber_id", "province", "plan_type", "signup_date"], subscribers)
    write_csv(out / "sessions.csv",
              ["session_id", "subscriber_id", "tower_id", "start_time",
               "duration_seconds", "data_mb", "signal_dbm", "dropped"], sessions)
    write_csv(out / "complaints.csv",
              ["complaint_id", "subscriber_id", "created_at", "complaint_text"], complaints)

    # The answer key, used later to test cleaning and anomaly detection
    truth = {"session_rows": len(sessions), "errors": errors,
             "bad_towers": sorted(bad_towers)}
    (out / "truth.json").write_text(json.dumps(truth, indent=2))
    print(f"Wrote {len(sessions):,} session rows to {out}")


if __name__ == "__main__":
    main()