import pika
import time
import requests

def start_consuming(storage):
    connection = pika.BlockingConnection(pika.ConnectionParameters(host='localhost'))
    channel = connection.channel()
    channel.queue_declare(queue='weather_queue', durable=True)

    def callback(ch, method, properties, body):
        city = body.decode()
        print(f" [x] Received request: Fetching weather for {city}...")
        
        API_KEY = "093af051feff04d11156ba72df8ee338"
        url = f"http://api.openweathermap.org/data/2.5/weather?q={city}&appid={API_KEY}&units=metric&lang=en"
        
        try:
            response = requests.get(url)
            data = response.json()

            if response.status_code == 200:
                temp = data['main']['temp']
                description = data['weather'][0]['description']
                storage[city] = f"Weather in {city}: {temp}°C, {description}."
            elif response.status_code == 401:
                storage[city] = "Error: API Key is not yet active. Please wait up to 2 hours."
            else:
                storage[city] = f"Error: City '{city}' not found (Code: {response.status_code})."
        
        except Exception as e:
            storage[city] = f"Connection Error: {str(e)}"
        
        print(f" [v] Completed processing for {city}.")
        # Acknowledge the message
        ch.basic_ack(delivery_tag=method.delivery_tag)

    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue='weather_queue', on_message_callback=callback)

    print(' [*] Consumer is running. To exit press CTRL+C')
    channel.start_consuming()