"""
Merges patterns from the Kaggle "Chatbots: Intent Recognition Dataset"
(https://www.kaggle.com/datasets/elvinagammed/chatbots-intent-recognition-dataset)
into your project's intents.json, WITHOUT touching your existing responses.

HOW TO USE:
1. Download the dataset from the Kaggle link above (you'll need a free
   Kaggle account). It downloads as a JSON file, commonly named
   "Intent.json".
2. Place that downloaded file in your project root as: kaggle_intent.json
3. Run:  python merge_kaggle_dataset.py
4. It updates intents.json in place (a backup is saved automatically
   as intents.backup.json before any changes).
5. Then re-run: python train_live_intent.py  to retrain on the bigger set.

WHY IT'S SAFE: this script only ADDS extra example patterns to your
existing tags (greeting, thanks, bye). It never adds new tags or new
responses, so your bot's actual replies don't change — only the model
gets more examples to learn each tag's language style from.
"""
import json
import shutil
from pathlib import Path

ROOT = Path(__file__).resolve().parent
YOUR_INTENTS_PATH = ROOT / "intents.json"
KAGGLE_FILE_PATH = ROOT / "kaggle_intent.json"
BACKUP_PATH = ROOT / "intents.backup.json"

# Maps the Kaggle dataset's tag names -> your project's tag names.
# Only tags relevant to your bot are included. Kaggle tags not listed
# here (e.g. "Swearing", "Jokes", "TimeQuery") are intentionally skipped
# since they don't apply to a grocery ordering bot.
KAGGLE_TAG_TO_YOUR_TAG = {
    "greeting": "greeting",
    "courtesygreeting": "greeting",
    "thanks": "thanks",
    "goodbye": "bye",
    "courtesygoodbye": "bye",
}


def load_json(path):
    with path.open("r", encoding="utf-8") as fp:
        return json.load(fp)


def save_json(path, data):
    with path.open("w", encoding="utf-8") as fp:
        json.dump(data, fp, indent=2, ensure_ascii=False)


def main():
    if not KAGGLE_FILE_PATH.exists():
        raise FileNotFoundError(
            f"Could not find {KAGGLE_FILE_PATH}. Download the dataset from Kaggle "
            "and save it as kaggle_intent.json in the project root first."
        )

    your_data = load_json(YOUR_INTENTS_PATH)
    kaggle_data = load_json(KAGGLE_FILE_PATH)

    # Back up your current file before changing anything
    shutil.copy(YOUR_INTENTS_PATH, BACKUP_PATH)
    print(f"Backed up your current intents.json to {BACKUP_PATH.name}")

    # Build a lookup: your_tag -> the intent dict in your_data
    your_intents_by_tag = {intent["tag"]: intent for intent in your_data["intents"]}

    added_counts = {}
    for kaggle_intent in kaggle_data.get("intents", []):
        kaggle_tag_raw = str(kaggle_intent.get("tag", "")).strip().lower()
        target_tag = KAGGLE_TAG_TO_YOUR_TAG.get(kaggle_tag_raw)
        if not target_tag or target_tag not in your_intents_by_tag:
            continue  # not a tag we care about for this bot

        target_intent = your_intents_by_tag[target_tag]
        existing_patterns = {p.strip().lower() for p in target_intent["patterns"]}

        new_patterns = kaggle_intent.get("patterns", [])
        added = 0
        for pattern in new_patterns:
            cleaned = pattern.strip()
            if cleaned and cleaned.lower() not in existing_patterns:
                target_intent["patterns"].append(cleaned)
                existing_patterns.add(cleaned.lower())
                added += 1

        added_counts[target_tag] = added_counts.get(target_tag, 0) + added

    save_json(YOUR_INTENTS_PATH, your_data)

    print("\nMerge complete. New patterns added per tag:")
    for tag, count in added_counts.items():
        print(f"  {tag}: +{count} patterns")
    if not added_counts:
        print("  (no new patterns were added — check that kaggle_intent.json has the expected tags)")

    total = sum(len(intent["patterns"]) for intent in your_data["intents"])
    print(f"\nTotal patterns in intents.json now: {total}")
    print("Next step: run `python train_live_intent.py` to retrain on the larger dataset.")


if __name__ == "__main__":
    main()