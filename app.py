from flask import Flask, request, jsonify
import pika
import threading
import consumer

app = Flask(__name__)

weather_results = {}

@app.route('/weather/request', methods=['POST'])
def weather_request():
    data = request.get_json()
    city = data.get('city')
    
    if not city:
        return jsonify({"error": "City name is required"}), 400

    connection = pika.BlockingConnection(pika.ConnectionParameters(host='localhost'))
    channel = connection.channel()
    channel.queue_declare(queue='weather_queue', durable=True)
    
    channel.basic_publish(
        exchange='',
        routing_key='weather_queue',
        body=city.encode(),
        properties=pika.BasicProperties(delivery_mode=2) # Persistent message
    )
    connection.close()
    
    return jsonify({"message": f"Request for {city} accepted and is being processed"}), 202

@app.route('/weather/result', methods=['GET'], strict_slashes=False)
def get_result():
    city = request.args.get('city')
    if not city:
        return jsonify({"error": "Missing 'city' parameter in query string"}), 400
        
    result = weather_results.get(city)
    
    if result:
        return jsonify({
            "city": city,
            "status": "completed",
            "data": result
        }), 200
    else:
        return jsonify({
            "city": city,
            "status": "pending",
            "message": "Data is either still processing or the city was never requested"
        }), 404

def run_consumer_wrapper(storage):
    consumer.start_consuming(storage)

if __name__ == '__main__':
    # Start the consumer in a background thread
    t = threading.Thread(target=run_consumer_wrapper, args=(weather_results,))
    t.daemon = True
    t.start()

    print("--- Weather System Server Started ---")
    app.run(port=8080)