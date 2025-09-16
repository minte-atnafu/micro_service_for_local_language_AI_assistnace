import pika
import json
import base64
import os
import requests
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

COLAB_URL = "https://e30b53d26402.ngrok-free.app"  # Your actual ngrok URL

class TTSService:
    def __init__(self):
        self.rabbitmq_host = os.getenv("RABBITMQ_HOST", "localhost")
    
    def connect(self):
        connection = pika.BlockingConnection(
            pika.ConnectionParameters(host=self.rabbitmq_host)
        )
        channel = connection.channel()
        
        channel.queue_declare(queue='tts_input_queue', durable=True)
        channel.queue_declare(queue='final_output_queue', durable=True)
        
        return connection, channel
    
    def call_colab_tts(self, text):
        """Call Colab TTS API"""
        try:
            response = requests.post(
                f"{COLAB_URL}/api/tts",
                json={"text": text},
                timeout=500
            )
            return response.json()
        except Exception as e:
            logger.error(f"Colab TTS API error: {e}")
            return None
    
    def process_message(self, ch, method, properties, body):
        try:
            data = json.loads(body)
            session_id = data["session_id"]
            text = data["text"]
            
            logger.info(f"🔊 Calling Colab TTS for session: {session_id}")
            
            # Call Colab API
            result = self.call_colab_tts(text)
            
            if result and result.get("status") == "success":
                audio_base64 = result["audio"]
                
                message = {
                    "session_id": session_id,
                    "audio": audio_base64,
                    "text": text,
                    "status": "completed"
                }
                
                ch.basic_publish(
                    exchange="",
                    routing_key="final_output_queue",
                    body=json.dumps(message),
                    properties=pika.BasicProperties(delivery_mode=2)
                )
                
                logger.info(f"✅ Colab TTS completed for session: {session_id}")
            else:
                logger.error(f"❌ Colab TTS failed for session: {session_id}")
            
        except Exception as e:
            logger.error(f"❌ TTS error: {e}")
    
    def start(self):
        connection, channel = self.connect()
        
        channel.basic_consume(
            queue='tts_input_queue',
            on_message_callback=self.process_message,
            auto_ack=True
        )
        
        logger.info("🚀 TTS Service started. Waiting for messages...")
        channel.start_consuming()

if __name__ == "__main__":
    service = TTSService()
    service.start()