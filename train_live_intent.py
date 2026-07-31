"""
Trains the LIVE chat fallback intent model using TF-IDF + Logistic
Regression, on intents.json's tag taxonomy so predictions line up with
real replies.

Run this from the project root:
    python train_live_intent.py

It saves ml/models/live_intent_model.pkl, which model.py loads at startup.
"""
import json
import pickle
from pathlib import Path

from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score, classification_report
from sklearn.model_selection import StratifiedKFold, cross_val_predict, cross_val_score
from sklearn.pipeline import Pipeline

from ml.text_utils import custom_preprocessor

ROOT = Path(__file__).resolve().parent
INTENTS_PATH = ROOT / "intents.json"
MODEL_DIR = ROOT / "ml" / "models"


def load_data():
    with INTENTS_PATH.open("r", encoding="utf-8") as fp:
        data = json.load(fp)

    sentences, labels = [], []
    for intent in data["intents"]:
        for pattern in intent["patterns"]:
            sentences.append(pattern)
            labels.append(intent["tag"])
    return sentences, labels


def build_pipeline():
    return Pipeline(
        steps=[
            (
                "tfidf",
                TfidfVectorizer(
                    preprocessor=custom_preprocessor,
                    ngram_range=(1, 2),
                    min_df=1,
                ),
            ),
            (
                "clf",
                LogisticRegression(
                    max_iter=2000,
                    class_weight="balanced",
                    random_state=42,
                ),
            ),
        ]
    )


def main():
    MODEL_DIR.mkdir(parents=True, exist_ok=True)
    sentences, labels = load_data()

    n_classes = len(set(labels))
    n_samples = len(sentences)
    print(f"Loaded {n_samples} training examples across {n_classes} tags.")

    min_class_count = min(labels.count(l) for l in set(labels))
    n_splits = min(5, min_class_count)

    metrics = {"num_samples": n_samples, "num_classes": n_classes}

    if n_splits >= 2:
        cv = StratifiedKFold(n_splits=n_splits, shuffle=True, random_state=42)

        # HONEST evaluation: predictions here are always made by a model
        # that did NOT see that particular example during training
        # (out-of-fold predictions), unlike calling .predict() on the
        # training set directly, which would just replay memorized answers.
        oof_preds = cross_val_predict(build_pipeline(), sentences, labels, cv=cv)
        oof_accuracy = accuracy_score(labels, oof_preds)

        cv_scores = cross_val_score(build_pipeline(), sentences, labels, cv=cv, scoring="f1_weighted")

        print(f"\nOut-of-fold accuracy (realistic estimate): {oof_accuracy:.4f}")
        print(f"{n_splits}-Fold CV F1 (mean): {cv_scores.mean():.4f}")
        print(f"{n_splits}-Fold CV F1 (std): {cv_scores.std():.4f}")
        print("\nClassification Report (out-of-fold predictions — NOT memorized):\n")
        print(classification_report(labels, oof_preds, digits=4, zero_division=0))

        metrics["oof_accuracy"] = float(oof_accuracy)
        metrics["cv_f1_weighted_mean"] = float(cv_scores.mean())
        metrics["cv_f1_weighted_std"] = float(cv_scores.std())
    else:
        print("Not enough examples per tag for cross-validation yet — add more patterns to intents.json.")

    # Now fit the FINAL model on all data (this is fine and normal —
    # for the model you actually ship, you want it trained on everything
    # you have. It's only unfair to *evaluate* on data it was trained on,
    # not to *train* on all your data before shipping.)
    final_model = build_pipeline()
    final_model.fit(sentences, labels)

    with (MODEL_DIR / "live_intent_model.pkl").open("wb") as fp:
        pickle.dump(final_model, fp)
    with (MODEL_DIR / "live_intent_metrics.json").open("w", encoding="utf-8") as fp:
        json.dump(metrics, fp, indent=2)

    print(f"\nSaved model to: {MODEL_DIR / 'live_intent_model.pkl'}")
    print(f"Saved metrics to: {MODEL_DIR / 'live_intent_metrics.json'}")
    print("\n(Note: the saved model is trained on ALL your data for best real-world")
    print(" performance. The metrics above are from cross-validation, which is the")
    print(" only honest way to estimate how it performs on messages it hasn't seen.)")


if __name__ == "__main__":
    main()