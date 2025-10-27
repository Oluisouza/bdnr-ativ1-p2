import os
import pika
import json
import time

MQ_HOST = os.getenv("MQ_HOST", "localhost")

def process_message(ch, method, properties, body):
    try:
        message = json.loads(body.decode('utf-8'))
        print(f"Received message from {message['name']}: {message['text']}")
        ch.basic_ack(delivery_tag=method.delivery_tag)
    except json.JSONDecodeError:
        print(f"Error decoding message: {body}")
    except Exception as e:
        print(f"An error occurred while processing message: {str(e)}")

def main():
    print("Connecting to RabbitMQ...")
    for _ in range(10):
        try:
            connection = pika.BlockingConnection(pika.ConnectionParameters(host=MQ_HOST))
            channel = connection.channel()
            print("Connected to RabbitMQ.")
            break
        except pika.exceptions.AMQPConnectionError:
            print("Connection failed, retrying in 5 seconds...")
            time.sleep(5)
    else:
        print("Could not connect to RabbitMQ service. Exiting.")
        return
    
    channel.queue_declare(queue='mensagens_queue', durable=True)

    channel.basic_consume(queue='mensagens_queue', on_message_callback=process_message)

    print('Waiting for messages. To exit press CTRL+C')

    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        print("Stopping consumer...")
        channel.close()

if __name__ == "__main__":
    main()