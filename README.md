🛒 Fresh Grocery Assistant

An intelligent, full-stack grocery ordering chatbot built for a Grocery Shop/Mall. It helps customers browse products, build a cart, and check out through natural language conversation — with family shopping lists, recipe-based cart building, and an ML-driven budget optimizer — while giving store owners a secure admin panel to manage the catalog and orders.

🔗 Live Demo: [grocery-chatbot-rxd7.onrender.com](https://grocery-chatbot-rxd7.onrender.com/)

📌 Overview

Fresh Grocery Assistant is a complete grocery automation system. Customers interact with a conversational chat interface to browse categories, add items using natural language (including Hindi/Hinglish), and place orders for delivery or pickup. Store owners get a secure dashboard to manage products, categories, and view incoming orders and ML-ready usage data.

✨ Features

Conversational Ordering — Browse categories, add/remove products using natural language, and checkout smoothly

Multilingual & Typo-Tolerant — Understands English, Hindi, and Hinglish (e.g. "aloo", "doodh"), with fuzzy matching (difflib) for typos and misspelled product names

Dynamic Cart Engine — Real-time subtotal, delivery fee, and unit-based quantity handling with unit conversion (kg/g, litre/ml, etc.)

Business Rules Engine — Minimum order value for delivery, flat delivery fee, and free delivery above a set threshold

Family Shopping Lists — Create/join a family group with an invite code, maintain a shared list, and add the whole list to cart in one step, with duplicate-purchase hints based on recent activity

Recipe-Based Cart Building — Say "making pasta" and the bot builds a cart from a recipe's ingredient list, with dietary-preference filtering

Budget Optimizer — ML-driven endpoint that, given a budget and optional preferred category, predicts how much of each product to buy and greedily allocates spend to maximize utility, with a rule-based fallback if the model is unavailable

Admin Management — Secure admin login, order dashboard, full catalog CRUD (category/product, including deactivation), and cancellation stats

Order History & Scheduling — Order history, cancellation, and pickup time scheduling with lead-time validation

Push Notifications — Web push reminders (pickup-soon and late-pickup) via Service Worker, running on a background polling thread

Data Intelligence — Event logging plus exportable, ML-ready CSV/JSON datasets (orders, cancellations, recommendations, demand, NLP intents) for further model training


🧠 How It Works

The chatbot follows a session-based state machine — every user has a tracked conversation state (e.g. waiting_for_method, waiting_for_address, waiting_for_pickup_time, pending_add, language) that drives the conversation flow and ensures no order is placed without valid details.

Core ordering flow:

START → Greet Customer → Show Categories → Select Category
     → Show Items & Prices → Select Item → Ask Quantity
     → Calculate Item Price → Add More Items?
     → Show Order Summary → Confirm → Delivery or Pickup?
     → Show Receipt & Order ID → END

Text understanding pipeline (every incoming message):

Raw message → lowercase + whitespace cleanup → word-to-number
normalization ("half" → 0.5) → Hinglish → English term mapping
→ fuzzy product match (difflib) → structured intent handling

Requests that don't match a structured action (add item, checkout, cancel, etc.) fall back to a lightweight intent classifier trained on intents.json (TF-IDF + Multinomial Naive Bayes, in model.py) that returns a matching canned response.

🛠️ Tech Stack

Layer	Technology

Backend	Flask — route-driven business logic and per-user workflow states

Chat Fallback NLP	TF-IDF Vectorizer + Multinomial Naive Bayes (scikit-learn), trained live from intents.json

ML Experimentation Pipeline (ml/)	Separate, more rigorous intent-classification pipeline (TF-IDF + Logistic Regression) and a content-based recommender, trained and evaluated with train/test split + 5-fold cross-validation

Budget Optimizer	Ridge Regression (scikit-learn) trained on synthetic budget/spend data, wired live into the /budget/optimize endpoint with a rule-based fallback
Text Normalization & Matching	Custom Python (regex + string ops) for Hinglish mapping and unit parsing; difflib.get_close_matches for fuzzy product matching

Database	SQLite (optionally Turso/libSQL) — normalized tables for users, orders, order_items, products, categories, event_logs, push_subscriptions, family_groups, family_members, family_list_items

Frontend	HTML, CSS, JavaScript (chat UI + admin catalog panel)

Security	Hashed passwords (Werkzeug), admin session auth, HttpOnly/SameSite session cookies

Notifications	Service Worker + Web Push (VAPID), background reminder thread

Deployment	Gunicorn + Render, with environment-based secret management


Note: nltk appears in requirements.txt but isn't currently used in the live code path — all text normalization is done with plain Python/regex.


# 📂  Grocery Chatbot — Project Structure

```plaintext
grocery_chatbot/
├── app.py                  # Main Flask app — routes, state machine, business logic
├── model.py                # Lightweight fallback intent model (TF-IDF + Naive Bayes)
├── intents.json            # Training patterns/responses for the fallback model
├── orders.json             # Order records (legacy/local storage)
├── wsgi.py                 # WSGI entry point for deployment
├── render.yaml             # Render deployment configuration
├── render-build.sh         # Render build script
├── runtime.txt             # Python runtime version
├── requirements.txt        # Python dependencies
├── smoke_test.ps1          # Smoke test script
│
├── data/                   # Datasets
│   ├── products.csv
│   └── training_data.json
│
├── ml/                     # Training/evaluation pipeline
│   ├── generate_training_data.py
│   ├── train_intent.py     # TF-IDF + Logistic Regression intent model (with CV metrics)
│   ├── train_recommender.py# Content-based recommender
│   ├── train_budget.py     # Ridge regression budget model (used live by app.py)
│   ├── train_all.py
│   └── models/             # Saved model artifacts (regression.pkl, etc.)
│
├── static/                 # CSS, JS, and other static assets
├── templates/              # HTML templates (chat UI + admin panel)
│
├── ML_SYSTEM_README.md     # Docs for ML training/evaluation pipeline
└── .gitignore              # Git ignore rules
```

🚀 Getting Started
bash
# Clone the repository
git clone https://github.com/Sneha-Jayprakash-Dubey/grocery_chatbot.git
cd grocery_chatbot

# Install dependencies
pip install -r requirements.txt

# Run the application
python app.py

The app will be available at http://localhost:5000 (or your configured PORT).

To retrain the ML models used for evaluation/experimentation:

bash
python ml/train_all.py

📸 Screenshots

<img width="2075" height="680" alt="image" src="https://github.com/user-attachments/assets/78400d45-38d4-4608-8130-c791450e5461" />
<img width="2135" height="777" alt="image" src="https://github.com/user-attachments/assets/82041945-b7d0-4cca-8ee5-05dcb684351b" />
<img width="1885" height="781" alt="image" src="https://github.com/user-attachments/assets/80fb3416-2106-44c0-b22b-28b7db42ea61" />
<img width="2135" height="782" alt="image" src="https://github.com/user-attachments/assets/90536d04-245f-4e98-a32e-13bae3fdbb5e" />

👩‍💻 Author

Sneha Dubey 
