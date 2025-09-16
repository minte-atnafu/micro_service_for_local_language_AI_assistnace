import pika
import json
import base64
import uuid
import gradio as gr
import os
import logging
import threading
import time

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class AIClient:
    def __init__(self):
        self.rabbitmq_host = os.getenv("RABBITMQ_HOST", "localhost")
        self.connection = pika.BlockingConnection(
            pika.ConnectionParameters(host=self.rabbitmq_host)
        )
        self.channel = self.connection.channel()
        
        self.channel.queue_declare(queue='asr_input_queue', durable=True)
        self.channel.queue_declare(queue='final_output_queue', durable=True)
        
        self.pending_sessions = {}
        
        # Start consumer in background thread
        self.consumer_thread = threading.Thread(target=self.start_consumer, daemon=True)
        self.consumer_thread.start()
    
    def start_consumer(self):
        def callback(ch, method, properties, body):
            try:
                data = json.loads(body)
                session_id = data["session_id"]
                audio_base64 = data["audio"]
                text = data["text"]
                
                # Save audio to file
                audio_data = base64.b64decode(audio_base64)
                output_path = f"/tmp/output_{session_id}.wav"
                
                with open(output_path, "wb") as f:
                    f.write(audio_data)
                
                self.pending_sessions[session_id] = {
                    "audio_path": output_path,
                    "text": text,
                    "status": "completed"
                }
                
                logger.info(f"✅ Received response for session: {session_id}")
                
            except Exception as e:
                logger.error(f"❌ Error processing response: {e}")
        
        self.channel.basic_consume(
            queue='final_output_queue',
            on_message_callback=callback,
            auto_ack=True
        )
        
        logger.info("👂 Client listening for responses...")
        self.channel.start_consuming()
    
    def send_audio(self, audio_file_path):
        try:
            with open(audio_file_path, "rb") as f:
                audio_data = base64.b64encode(f.read()).decode('utf-8')
            
            session_id = str(uuid.uuid4())
            
            message = {
                "session_id": session_id,
                "audio": audio_data
            }
            
            self.channel.basic_publish(
                exchange="",
                routing_key="asr_input_queue",
                body=json.dumps(message),
                properties=pika.BasicProperties(delivery_mode=2)
            )
            
            self.pending_sessions[session_id] = {"status": "processing"}
            logger.info(f"📤 Sent audio to Colab pipeline: {session_id}")
            return session_id
            
        except Exception as e:
            logger.error(f"❌ Failed to send audio: {e}")
            raise
    
    def get_response(self, session_id, timeout=30):
        start_time = time.time()
        while time.time() - start_time < timeout:
            if session_id in self.pending_sessions:
                response = self.pending_sessions[session_id]
                if response["status"] == "completed":
                    return response
            time.sleep(0.1)
        return None

def create_gradio_interface():
    client = AIClient()
    
    def process_audio(audio_file):
        if audio_file is None:
            return "Please upload an audio file", None
        
        try:
            session_id = client.send_audio(audio_file)
            
            # Wait for response from Colab
            for i in range(120):
                response = client.get_response(session_id)
                if response and response["status"] == "completed":
                    return response["text"], response["audio_path"]
                time.sleep(1)
            
            return "Timeout - please try again", None
            
        except Exception as e:
            return f"Error: {str(e)}", None
    
    iface = gr.Interface(
        fn=process_audio,
        inputs=gr.Audio(type="filepath", label="🎤 Upload Swahili Audio"),
        outputs=[
            gr.Textbox(label="📝 AI Response"),
            gr.Audio(label="🔊 Speech Output")
        ],
        title="🇪🇹 Swahili AI Assistant (Powered by Colab)",
        description="Upload audio in Swahili → Colab processes it → Get AI response!",
        allow_flagging="never"
    )
    
    return iface

if __name__ == "__main__":
    iface = create_gradio_interface()
    iface.launch(server_name="0.0.0.0", server_port=7860)