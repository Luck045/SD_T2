import os
import time
import random
import json
import threading
import pika
from relogio_logico import LamportClock
from sincronia_fisica import PhysicalClock, iniciar_sincronizacao_cristian

SENSOR_ID = os.getenv("SENSOR_ID", "A")
BROKER_HOST = os.getenv("BROKER_HOST", "rabbitmq-broker")

def conectar_broker():
    """Tenta conectar ao RabbitMQ tratando instabilidades e quedas de rede."""
    while True:
        try:
            print(f"[SENSOR_{SENSOR_ID}] Tentando conectar ao Broker em {BROKER_HOST}...")
            credentials = pika.PlainCredentials('guest', 'guest')
            connection = pika.BlockingConnection(
                pika.ConnectionParameters(
                    host=BROKER_HOST, 
                    credentials=credentials,
                    heartbeat=60,          # Evita que o broker feche a conexão por inatividade
                    blocked_connection_timeout=30
                )
            )
            channel = connection.channel()
            channel.exchange_declare(exchange='exchange_trafego', exchange_type='topic')
            print(f"[SENSOR_{SENSOR_ID}] Conectado com sucesso ao Broker!")
            return connection, channel
        except (pika.exceptions.AMQPConnectionError, ConnectionRefusedError):
            print(f"[SENSOR_{SENSOR_ID}] Erro: Broker indisponível ou rede oscilando. Reconectando em 5 segundos...")
            time.sleep(5)

def main():
    print(f"=== INICIANDO NÓ SENSOR [{SENSOR_ID}] ===")

    relogio_logico = LamportClock()
    relogio_fisico = PhysicalClock()

    # Dispara a Thread de sincronização física de tempo (Algoritmo de Cristian)
    thread_tempo = threading.Thread(
        target=iniciar_sincronizacao_cristian, 
        args=(SENSOR_ID, BROKER_HOST, relogio_fisico),
        daemon=True
    )
    thread_tempo.start()

    connection, channel = conectar_broker()

    while True:
        try:
            # Simula a leitura física do fluxo de tráfego de veículos (evento aleatório)
            fluxo_veiculos = random.randint(5, 45)
            
            # Incrementa o relógio lógico antes de transmitir o evento (Regra causal de Lamport)
            timestamp_logico = relogio_logico.increment()
            timestamp_fisico = relogio_fisico.get_time()

            payload = {
                "sensor_id": SENSOR_ID,
                "fluxo_veiculos": fluxo_veiculos,
                "timestamp_logico": timestamp_logico,
                "timestamp_fisico": timestamp_fisico
            }

            routing_key = f"trafego.sensor.{SENSOR_ID}"
            channel.basic_publish(
                exchange='exchange_trafego',
                routing_key=routing_key,
                body=json.dumps(payload),
                properties=pika.BasicProperties(
                    delivery_mode=2 
                )
            )
            
            print(f"[ENVIO] Key: {routing_key} | Carros: {fluxo_veiculos} | Lógico: {timestamp_logico} | Físico: {timestamp_fisico:.4f}")

            time.sleep(random.uniform(2.0, 5.0))

        except (pika.exceptions.AMQPConnectionError, pika.exceptions.AMQPChannelError) as e:
            print(f"\n[ALERTA DE FALHA] Conexão perdida durante o envio: {e}")
            # Força a reconexão se o script de caos agir cortando os pacotes
            connection, channel = conectar_broker()
        except Exception as e:
            print(f"[ERRO CRÍTICO]: {e}")
            time.sleep(2)

if __name__ == "__main__":
    main()