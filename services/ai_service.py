import pika
import json
import os
import requests
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

COLAB_URL = "https://e30b53d26402.ngrok-free.app"  # Your actual ngrok URL

class AIService:
    def __init__(self):
        self.rabbitmq_host = os.getenv("RABBITMQ_HOST", "localhost")
    
    def connect(self):
        connection = pika.BlockingConnection(
            pika.ConnectionParameters(host=self.rabbitmq_host)
        )
        channel = connection.channel()
        
        channel.queue_declare(queue='ai_input_queue', durable=True)
        channel.queue_declare(queue='reverse_translation_queue', durable=True)
        
        return connection, channel
    
    def call_colab_ai(self, text):
        """Call Colab AI API"""
        try:
            response = requests.post(
                f"{COLAB_URL}/api/ai",
                json={"text": text},
                timeout=500,
                verify=False
            )
            return response.json()
        except Exception as e:
            logger.error(f"Colab AI API error: {e}")
            return None
    
    def process_message(self, ch, method, properties, body):
        try:
            data = json.loads(body)
            session_id = data["session_id"]
            text = data["text"]
            
            logger.info(f"🤖 Calling Colab AI for session: {session_id}")
            
            # Call Colab API
            result = self.call_colab_ai(text)
            
            if result and result.get("status") == "success":
                ai_response = result["response"]
                
                message = {
                    "session_id": session_id,
                    "text": ai_response
                }
                
                ch.basic_publish(
                    exchange="",
                    routing_key="reverse_translation_queue",
                    body=json.dumps(message),
                    properties=pika.BasicProperties(delivery_mode=2)
                )
                
                logger.info(f"✅ Colab AI response: {ai_response}")
            else:
                logger.error(f"❌ Colab AI failed for session: {session_id}")
                
        except Exception as e:
            logger.error(f"❌ AI error: {e}")
    
    def start(self):
        connection, channel = self.connect()
        
        channel.basic_consume(
            queue='ai_input_queue',
            on_message_callback=self.process_message,
            auto_ack=True
        )
        
        logger.info("🚀 AI Service started. Waiting for messages...")
        channel.start_consuming()

if __name__ == "__main__":
    service = AIService()
    service.start()