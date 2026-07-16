import os
import uuid
import logging
import threading
import time
import requests  # Added to allow the backend to self-ping and prevent idling
from datetime import datetime, timedelta
from flask import Flask, request, jsonify
from flask_cors import CORS
from google import genai
from google.genai import types
from openai import OpenAI
from pymongo import MongoClient
from pymongo.errors import ConnectionFailure, PyMongoError

# --- ENTERPRISE LOGGING CONFIGURATION ---
logging.basicConfig(
    level=logging.INFO,
    format='[%(asctime)s] %(levelname)s in %(module)s (Thread-%(thread)d): %(message)s'
)
logger = logging.getLogger("studylab_core")

app = Flask(__name__)
CORS(app, resources={r"/api/*": {"origins": "*"}})

# --- ENV SECRET EXTRACTOR MATRIX ---
GEMINI_KEY = os.environ.get("GEMINI_API_KEY", "YOUR_GEMINI_KEY_FALLBACK")
OPENAI_KEY = os.environ.get("OPENAI_API_KEY", "YOUR_OPENAI_KEY_FALLBACK")
MONGO_URI = os.environ.get("MONGO_URI", "mongodb+srv://fallback_uri_if_local")
SELF_URL = os.environ.get("SELF_URL", "http://127.0.0.1:5000") # The public URL of this container backend

# Initialize AI Client Engines
gemini_client = genai.Client(api_key=GEMINI_KEY)
openai_client = OpenAI(api_key=OPENAI_KEY)

# --- THREAD-SAFE DATABASE CONNECTION POOL ---
try:
    db_client = MongoClient(MONGO_URI, maxPoolSize=50, minPoolSize=10, serverSelectionTimeoutMS=5000)
    db = db_client.get_database("studylab_db")
    chats_collection = db.get_collection("chat_sessions")
    system_state_collection = db.get_collection("system_state") # Collections for cluster timers
    db_client.admin.command('ping')
    logger.info("🔥 100% Stateless Cloud Database connection layer initialized successfully!")
except (ConnectionFailure, PyMongoError) as e:
    logger.critical(f"❌ Critical Core Database connection failure: {str(e)}")
    raise e


# --- 10-MINUTE ACTIVE DOCK KEEP-ALIVE SYSTEM ---

def trigger_activity_window():
    """Call this function whenever the user makes an API request to reset the 10-minute countdown."""
    try:
        expiration_time = datetime.utcnow() + timedelta(minutes=10)
        system_state_collection.update_one(
            {"key": "keep_alive_timer"},
            {"$set": {"expires_at": expiration_time}},
            upsert=True
        )
        logger.info(f"⏳ App activity window extended. Server locked active until: {expiration_time} UTC")
    except Exception as e:
        logger.error(f"Failed to update activity window token: {str(e)}")

def keep_alive_background_loop():
    """Background worker loop that self-pings the health route to simulate active network traffic."""
    logger.info("🚀 Keep-alive background monitor worker thread spawned successfully.")
    while True:
        try:
            state = system_state_collection.find_one({"key": "keep_alive_timer"})
            if state and "expires_at" in state:
                if datetime.utcnow() < state["expires_at"]:
                    # We are within the 10-minute active buffer -> self ping the health path
                    health_url = f"{SELF_URL.rstrip('/')}/api/health"
                    logger.info(f"📡 App is active. Self-pinging heartbeats to: {health_url}")
                    requests.get(health_url, timeout=5)
                else:
                    logger.info("💤 10 minutes of inactivity reached. Keep-alive sleep standby enabled.")
        except Exception as e:
            logger.error(f"Keep-alive network ping worker exception: {str(e)}")
        
        # Check every 30 seconds to intercept idling cleanups before cloud platform triggers them
        time.sleep(30)

# Fire up the loop thread separately so it never blocks normal app server execution
keep_alive_thread = threading.Thread(target=keep_alive_background_loop, daemon=True)
keep_alive_thread.start()


# --- MULTI-THREADING ASYNC AI WORKERS ---

def fetch_gemini_raw(contents, system_instruction, results_dict):
    try:
        response = gemini_client.models.generate_content(
            model='gemini-2.5-flash',
            contents=contents,
            config=types.GenerateContentConfig(
                system_instruction=system_instruction + "\nProvide your complete individual technical analysis.",
                temperature=0.7
            )
        )
        results_dict['gemini_raw'] = response.text
    except Exception as e:
        logger.error(f"Gemini Sub-Engine Pipeline exception caught: {str(e)}")
        results_dict['gemini_raw'] = f"Gemini Sub-Engine Pipeline error: {str(e)}"

def fetch_chatgpt_raw(contents, system_instruction, results_dict):
    try:
        openai_messages = [{"role": "system", "content": system_instruction}]
        for content in contents:
            role = "user" if content.role == "user" else "assistant"
            openai_messages.append({"role": role, "content": content.parts[0].text})

        response = openai_client.chat.completions.create(
            model="gpt-4o-mini",
            messages=openai_messages,
            temperature=0.7
        )
        results_dict['chatgpt_raw'] = response.choices[0].message.content
    except Exception as e:
        logger.error(f"ChatGPT Sub-Engine Pipeline exception caught: {str(e)}")
        results_dict['chatgpt_raw'] = f"ChatGPT Sub-Engine Pipeline error: {str(e)}"


# --- INFRASTRUCTURE AUTOMATION HEALTH ENDPOINTS ---

@app.route('/api/health', methods=['GET'])
def health_check():
    status = {"status": "healthy", "database": "connected"}
    try:
        db_client.admin.command('ping')
    except Exception as e:
        status["status"] = "unhealthy"
        status["database"] = f"disconnected: {str(e)}"
        return jsonify(status), 500
    return jsonify(status), 200


# --- REFACTORED STATELESS SESSION ROUTING ENDPOINTS ---

@app.route('/api/chats', methods=['GET'])
def get_all_chats():
    trigger_activity_window()  # User checked messages -> Reset the 10-minute timer
    try:
        cursor = chats_collection.find({}, {"_id": 0})
        return jsonify(list(cursor)), 200
    except PyMongoError as e:
        logger.error(f"Database query error during record extraction: {str(e)}")
        return jsonify({"error": "Failed to pull session indexes from database"}), 500


@app.route('/api/chats', methods=['POST'])
def create_chat():
    trigger_activity_window()  # User started a new chat session -> Reset the 10-minute timer
    try:
        new_id = str(uuid.uuid4())
        new_chat = {
            "id": new_id,
            "title": "New Chat Session 🎉",
            "messages": []
        }
        chats_collection.insert_one(new_chat)
        new_chat.pop("_id", None)
        return jsonify(new_chat), 201
    except PyMongoError as e:
        logger.error(f"Database write execution error during session generation: {str(e)}")
        return jsonify({"error": "Failed to initialize secure cloud session tracking data"}), 500


@app.route('/api/chats/<chat_id>', methods=['DELETE'])
def delete_chat(chat_id):
    trigger_activity_window()
    try:
        result = chats_collection.delete_one({"id": chat_id})
        if result.deleted_count > 0:
            return jsonify({"status": "success"}), 200
        return jsonify({"error": "Target session identifier not found"}), 404
    except PyMongoError as e:
        logger.error(f"Database write execution error during document purge step: {str(e)}")
        return jsonify({"error": "Failed to clear document record target"}), 500


@app.route('/api/chat/message', methods=['POST'])
def handle_message():
    trigger_activity_window()  # User sent a message -> Keep app awake for 10 more minutes
    data = request.json
    if not data:
        return jsonify({"error": "Missing request body"}), 400

    chat_id = data.get('chat_id')
    user_text = data.get('text')
    mode_name = data.get('mode_name')

    if not chat_id or not user_text:
        return jsonify({"error": "Missing chat_id or text fields"}), 400

    try:
        current_chat = chats_collection.find_one({"id": chat_id})
        if not current_chat:
            return jsonify({"error": "Chat session not found in persistent datastore"}), 404

        chats_collection.update_one(
            {"id": chat_id},
            {"$push": {"messages": {"sender": "user", "text": user_text}}}
        )

        current_chat = chats_collection.find_one({"id": chat_id})
        msg_count = len(current_chat.get("messages", []))

        if msg_count <= 2:
            new_title = "📚 " + (user_text[:20] + "..." if len(user_text) > 20 else user_text)
            chats_collection.update_one({"id": chat_id}, {"$set": {"title": new_title}})

        gemini_contents = []
        for msg in current_chat.get("messages", []):
            role = "user" if msg["sender"] == "user" else "model"
            gemini_contents.append(
                types.Content(
                    role=role,
                    parts=[types.Part.from_text(text=msg["text"])]
                )
            )

        base_instruction = (
            "You are Study Lab AI, an incredibly friendly, enthusiastic, and brilliant peer-tutor. "
            "Talk to the user like a supportive friend who makes complex concepts fun and easy to understand. "
            "Use encouraging words, positive energy, and relevant emojis throughout your explanation! 🌟\n\n"
            "CRITICAL FORMATTING LAW: Never reply with messy, giant blocks of text. "
            "Always structure your output like a beautifully formatted blog post or study article. "
            "Use bold headers, clean horizontal lines, clear bullet points, or structured step-by-step numbers "
            "so the content is incredibly easy to read and glance through."
        )

        if mode_name == 'Summary':
            base_instruction += "\nFocus on building a beautiful, highly-structured Chapter Summary Article using bold subheadings and key takeaways."
        elif mode_name == 'Quiz':
            base_instruction += "\nDesign a friendly, engaging 3-question mini quiz. Keep the formatting spaced out and highly readable."
        elif mode_name == 'PDF Study':
            base_instruction += "\nAct as a textbook breakdown specialist. Break down complex text into clear definitions and helpful visual metaphors."
        elif mode_name == 'Video Finder':
            base_instruction += "\nCreate a beautifully organized roadmap structure outlining the best visual learning queries to look up on YouTube."

        thread_outputs = {}
        t1 = threading.Thread(target=fetch_gemini_raw, args=(gemini_contents, base_instruction, thread_outputs))
        t2 = threading.Thread(target=fetch_chatgpt_raw, args=(gemini_contents, base_instruction, thread_outputs))
        
        t1.start()
        t2.start()
        t1.join()
        t2.join()

        raw_gemini_data = thread_outputs.get('gemini_raw', '')
        raw_chatgpt_data = thread_outputs.get('chatgpt_raw', '')

        aggregation_instruction = (
            f"{base_instruction}\n\n"
            "SYSTEM AUTOMATION LAW:\n"
            "You have been provided responses from two AI data engines below.\n"
            "Synthesize them completely. Extract the most accurate definitions, discard duplicates, "
            "correct any flaws, and output ONE unified, ultimate Study Lab article answer.\n"
            "Make sure it fits the chosen formatting criteria perfectly.\n\n"
            f"--- AI RESOURCE NODE 1 (GEMINI) ---\n{raw_gemini_data}\n\n"
            f"--- AI RESOURCE NODE 2 (CHATGPT) ---\n{raw_chatgpt_data}\n\n"
            f"--- USER QUERY INTERACTION ---\n{user_text}"
        )

        final_synthesis = gemini_client.models.generate_content(
            model='gemini-2.5-flash',
            contents=gemini_contents,
            config=types.GenerateContentConfig(
                system_instruction=aggregation_instruction,
                temperature=0.75
            )
        )
        ai_reply = final_synthesis.text

    except PyMongoError as db_err:
        logger.error(f"Stateless session operations interrupted by datastore exception: {str(db_err)}")
        ai_reply = "⚠️ **System Sync Delay:** Unable to process request due to a secure database transaction timeout. Please retry shortly."
    except Exception as e:
        logger.error(f"Aggregation pipeline engine critical failure: {str(e)}")
        ai_reply = f"⚠️ **Oh no, my friend! Something went wrong behind the scenes:** {str(e)}"

    try:
        chats_collection.update_one(
            {"id": chat_id},
            {"$push": {"messages": {"sender": "ai", "text": ai_reply}}}
        )
    except PyMongoError as append_err:
        logger.error(f"Failed to record target transaction tracking parameters into active data record fields: {str(append_err)}")

    return jsonify({"ai_message": ai_reply}), 200


if __name__ == '__main__':
    bind_port = int(os.environ.get("PORT", 5000))
    app.run(host='0.0.0.0', port=bind_port, debug=False)