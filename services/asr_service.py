import pika
import json
import base64
import os
import requests
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

COLAB_URL = "https://e30b53d26402.ngrok-free.app"  # Your actual ngrok URL  # From Colab output  # Replace with your Colab URL

class ASRService:
    def __init__(self):
        self.rabbitmq_host = os.getenv("RABBITMQ_HOST", "localhost")
    
    def connect(self):
        connection = pika.BlockingConnection(
            pika.ConnectionParameters(host=self.rabbitmq_host)
        )
        channel = connection.channel()
        
        channel.queue_declare(queue='asr_input_queue', durable=True)
        channel.queue_declare(queue='translation_input_queue', durable=True)
        
        return connection, channel
    
    def call_colab_asr(self, audio_base64):
        """Call Colab ASR API"""
        try:
            response = requests.post(
              f"{COLAB_URL}/api/asr",
              json={"audio": audio_base64},
              timeout=500,
              verify=False
            )
            return response.json()
        except Exception as e:
            logger.error(f"Colab ASR API error: {e}")
            return None
    
    def process_message(self, ch, method, properties, body):
        try:
            data = json.loads(body)
            session_id = data["session_id"]
            audio_base64 = data["audio"]
            
            logger.info(f"🎤 Calling Colab ASR for session: {session_id}")
            
            # Call Colab API
            result = self.call_colab_asr(audio_base64)
            
            if result and result.get("status") == "success":
                transcribed_text = result["text"]
                
                message = {
                    "session_id": session_id,
                    "text": transcribed_text
                }
                
                ch.basic_publish(
                    exchange="",
                    routing_key="translation_input_queue",
                    body=json.dumps(message),
                    properties=pika.BasicProperties(delivery_mode=2)
                )
                
                logger.info(f"✅ Colab ASR completed: {transcribed_text}")
            else:
                logger.error(f"❌ Colab ASR failed for session: {session_id}")
        except Exception as e:
            logger.error(f"❌ ASR processing error: {e}")
    
    def start(self):
        connection, channel = self.connect()
        
        channel.basic_consume(
            queue='asr_input_queue',
            on_message_callback=self.process_message,
            auto_ack=True
        )
        
        logger.info("🚀 ASR Service started. Waiting for messages...")
        channel.start_consuming()

if __name__ == "__main__":
    service = ASRService()
    service.start()