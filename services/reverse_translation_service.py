import pika
import json
import os
import requests
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

COLAB_URL = "https://e30b53d26402.ngrok-free.app"  # Your actual ngrok URL

class ReverseTranslationService:
    def __init__(self):
        self.rabbitmq_host = os.getenv("RABBITMQ_HOST", "localhost")
    
    def connect(self):
        connection = pika.BlockingConnection(
            pika.ConnectionParameters(host=self.rabbitmq_host)
        )
        channel = connection.channel()
        
        channel.queue_declare(queue='reverse_translation_queue', durable=True)
        channel.queue_declare(queue='tts_input_queue', durable=True)
        
        return connection, channel
    
    def call_colab_translate(self, text, source_lang, target_lang):
        """Call Colab Translation API"""
        try:
            response = requests.post(
                f"{COLAB_URL}/api/translate",
                json={
                    "text": text,
                    "source_lang": source_lang,
                    "target_lang": target_lang
                },
                timeout=500,
                verify=False
            )
            return response.json()
        except Exception as e:
            logger.error(f"Colab Translation API error: {e}")
            return None
    
    def process_message(self, ch, method, properties, body):
        try:
            data = json.loads(body)
            session_id = data["session_id"]
            text = data["text"]
            
            logger.info(f"🔁 Calling Colab Reverse Translation for session: {session_id}")
            
            # Call Colab API
            result = self.call_colab_translate(text, "en", "sw")
            
            if result and result.get("status") == "success":
                translated_back = result["translated_text"]
                
                message = {
                    "session_id": session_id,
                    "text": translated_back
                }
                
                ch.basic_publish(
                    exchange="",
                    routing_key="tts_input_queue",
                    body=json.dumps(message),
                    properties=pika.BasicProperties(delivery_mode=2)
                )
                
                logger.info(f"✅ Colab Reverse Translation completed: {translated_back}")
            else:
                logger.error(f"❌ Colab Reverse Translation failed for session: {session_id}")
                
        except Exception as e:
            logger.error(f"❌ Reverse translation error: {e}")
    
    def start(self):
        connection, channel = self.connect()
        
        channel.basic_consume(
            queue='reverse_translation_queue',
            on_message_callback=self.process_message,
            auto_ack=True
        )
        
        logger.info("🚀 Reverse Translation Service started. Waiting for messages...")
        channel.start_consuming()

if __name__ == "__main__":
    service = ReverseTranslationService()
    service.start()