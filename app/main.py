import os
import pika
import json
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

MQ_HOST = os.getenv("MQ_HOST", "localhost")

app = FastAPI(title="API Produtora")

class Message(BaseModel):
    name: str
    text: str

@app.post("/enviar", status_code=202)
def send_message(message: Message):
    try:
        connection = pika.BlockingConnection(pika.ConnectionParameters(host=MQ_HOST))
        channel = connection.channel()
        
        channel.queue_declare(queue='mensagens_queue', durable=True)

        message_body = json.dumps(message.dict())

        channel.basic_publish(
            exchange='',
            routing_key='mensagens_queue',
            body=message_body,
            properties=pika.BasicProperties(
                delivery_mode=2,
            ))
        
        connection.close()
        return {"status": "success", "detail": "Message sent to the queue."}
    
    except pika.exceptions.AMQPConnectionError:
        raise HTTPException(status_code=503, detail="Could not connect to RabbitMQ service.")
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"An error occurred: {str(e)}")
    