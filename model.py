"""
Fallback intent responder used by app.py's chat endpoint for messages
that don't match a structured action (add item, checkout, etc.).

Loads the pre-trained, cross-validated Logistic Regression model
(ml/models/live_intent_model.pkl, produced by train_live_intent.py).
Falls back to training a quick Naive Bayes model live, ONLY if the
trained pickle is missing, so the app never breaks even on a fresh
checkout before the model has been trained.
"""
import json
import pickle
import random
from pathlib import Path

ROOT = Path(__file__).resolve().parent
INTENTS_PATH = ROOT / "intents.json"
LIVE_MODEL_PATH = ROOT / "ml" / "models" / "live_intent_model.pkl"

with open(INTENTS_PATH, encoding="utf-8") as file:
    data = json.load(file)

_model = None
_using_fallback_nb = False

if LIVE_MODEL_PATH.exists():
    try:
        with open(LIVE_MODEL_PATH, "rb") as fp:
            _model = pickle.load(fp)
    except Exception:
        _model = None

if _model is None:
    # Safety net: train a quick Naive Bayes model on the spot so the
    # app still works even if train_live_intent.py hasn't been run yet.
    from sklearn.feature_extraction.text import TfidfVectorizer
    from sklearn.naive_bayes import MultinomialNB

    _using_fallback_nb = True
    sentences, labels = [], []
    for intent in data["intents"]:
        for pattern in intent["patterns"]:
            sentences.append(pattern)
            labels.append(intent["tag"])

    _vectorizer = TfidfVectorizer()
    _X = _vectorizer.fit_transform(sentences)
    _nb_model = MultinomialNB()
    _nb_model.fit(_X, labels)


def chatbot_response(msg):
    if _using_fallback_nb:
        X_test = _vectorizer.transform([msg])
        tag = _nb_model.predict(X_test)[0]
    else:
        tag = _model.predict([msg])[0]

    for intent in data["intents"]:
        if intent["tag"] == tag:
            return random.choice(intent["responses"])

    return "Sorry I didn't understand."