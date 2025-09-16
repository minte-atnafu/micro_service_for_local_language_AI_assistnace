# test_audio_upload.py
import requests
import base64
import json

COLAB_URL = "https://8dae2b6dc47e.ngrok-free.app"

def test_audio_upload():
    # Create a simple test audio
    import numpy as np
    import soundfile as sf
    import io
    
    # Generate simple tone
    sample_rate = 16000
    duration = 2.0
    t = np.linspace(0, duration, int(sample_rate * duration), False)
    audio = 0.5 * np.sin(2 * np.pi * 440 * t)
    
    # Save to bytes
    audio_bytes = io.BytesIO()
    sf.write(audio_bytes, audio, sample_rate, format='WAV')
    audio_base64 = base64.b64encode(audio_bytes.getvalue()).decode('utf-8')
    
    # Test debug endpoint
    response = requests.post(
        f"{COLAB_URL}/api/debug/audio",
        json={"audio": audio_base64},
        timeout=30
    )
    
    print(f"Debug test: {response.status_code}")
    print(f"Response: {response.json()}")
    
    return response.status_code == 200

if __name__ == "__main__":
    if test_audio_upload():
        print("✅ Audio upload test successful!")
    else:
        print("❌ Audio upload test failed")