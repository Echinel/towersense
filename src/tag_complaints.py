"""Tag one batch of complaints with category, sentiment and urgency."""
import argparse
from pathlib import Path

import pandas as pd
from transformers import pipeline

MODEL = "MoritzLaurer/deberta-v3-base-zeroshot-v2.0"

# Description shown to the model -> value we store
CATEGORY = {
    "dropped phone calls": "dropped_calls",
    "slow mobile internet": "slow_data",
    "no network signal": "no_signal",
    "charges, billing or payments": "billing",
    "account or plan changes": "account",
}
SENTIMENT = {"unhappy or frustrated": "negative",
             "neutral or simply asking": "neutral"}
URGENCY = {"an urgent loss of service": "high",
           "a problem that can wait a few days": "medium",
           "a routine question": "low"}


def classify(model, texts, labels):
    results = model(texts, list(labels), multi_label=False,
                    hypothesis_template="This customer message is about {}.")
    return ([labels[r["labels"][0]] for r in results],
            [round(r["scores"][0], 3) for r in results])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch-date", required=True)
    batch = f"batch_date={parser.parse_args().batch_date}"

    df = pd.read_parquet(f"data/silver/complaints/{batch}")
    model = pipeline("zero-shot-classification", model=MODEL)

    # Measure accuracy on hand-labelled messages the generator never wrote
    test = pd.read_csv("tests/complaint_labels.csv")
    predicted, _ = classify(model, test.complaint_text.tolist(), CATEGORY)
    accuracy = (test.category == predicted).mean()
    print(f"Category accuracy on {len(test)} labelled examples: {accuracy:.0%}")

    # Classify each distinct message once, then join back to all complaints
    unique = df[["complaint_text"]].drop_duplicates()
    texts = unique.complaint_text.tolist()
    unique["category"], unique["category_score"] = classify(model, texts, CATEGORY)
    unique["sentiment"], _ = classify(model, texts, SENTIMENT)
    unique["urgency"], _ = classify(model, texts, URGENCY)

    tagged = df.merge(unique, on="complaint_text", how="left", validate="many_to_one")
    tagged["model_name"] = MODEL
    tagged["tagged_at"] = pd.Timestamp.now(tz="UTC")
    if len(tagged) != len(df) or tagged[["category", "sentiment", "urgency"]].isna().any().any():
        raise SystemExit("DATA QUALITY FAILED: some complaints are not tagged")

    out = Path(f"data/gold/complaints_tagged/{batch}")
    out.mkdir(parents=True, exist_ok=True)
    tagged.to_parquet(out / "part-000.parquet", index=False)  # same name: reruns replace
    print(f"Tagged {len(tagged):,} complaints ({len(unique)} distinct messages)")
    print(tagged.category.value_counts().to_string())


if __name__ == "__main__":
    main()