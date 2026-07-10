import json
import time
import pika

def escutar_requisicoes_tempo(bully_obj, broker_host):
    while True:
        try:
            conn = pika.BlockingConnection(pika.ConnectionParameters(host=broker_host))
            ch = conn.channel()
            ch.exchange_declare(exchange='exchange_tempo', exchange_type='topic')
            
            queue_name = f"fila_servidor_tempo_{bully_obj.node_id}"
            ch.queue_declare(queue=queue_name, exclusive=True)
            ch.queue_bind(exchange='exchange_tempo', queue=queue_name, routing_key="tempo.requisicao")

            def callback(ch, method, properties, body):
                dados = json.loads(body)
                sensor_id = dados["sensor_id"]

                if bully_obj.lider_id == bully_obj.node_id:
                    t_servidor = time.time()
                    resposta = {"t_servidor": t_servidor}
                    
                    ch.basic_publish(
                        exchange='exchange_tempo',
                        routing_key=f"tempo.resposta.{sensor_id}",
                        body=json.dumps(resposta)
                    )

            ch.basic_consume(queue=queue_name, on_message_callback=callback, auto_ack=True)
            ch.start_consuming()
        except:
            time.sleep(2)