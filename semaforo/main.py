import os
import time
import json
import threading
import pika
from persistencia import StateManager
from buffer_ordenacao import CausalBuffer
from eleicao_bully import BullyElection
from servidor_tempo import escutar_requisicoes_tempo

NODE_ID = int(os.getenv("NODE_ID", "1"))
TOTAL_NODES = int(os.getenv("TOTAL_NODES", "4"))
BROKER_HOST = os.getenv("BROKER_HOST", "rabbitmq-broker")

total_veiculos_processados = 0
relogio_logico_interno = 0

state_manager = StateManager(NODE_ID)

def processar_dados_trafego(msg):
    """Executado apenas quando a mensagem sai do CausalBuffer reordenada."""
    global total_veiculos_processados, relogio_logico_interno
    
    # Atualiza o Relógio de Lamport local (Regra de consistência do Van Steen)
    relogio_logico_interno = max(relogio_logico_interno, msg["timestamp_logico"]) + 1
    total_veiculos_processados += msg["fluxo_veiculos"]
    
    print(f"🚦 [SEMÁFORO_{NODE_ID} - PROCESSADO] Sensor: {msg['sensor_id']} | "
          f"Carros adicionados: {msg['fluxo_veiculos']} | Total Geral: {total_veiculos_processados} | "
          f"Lamport Msg: {msg['timestamp_logico']} -> Lamport Nó: {relogio_logico_interno}")
    
    state_manager.salvar_estado(total_veiculos_processados, relogio_logico_interno)


def escutar_broker_coordenacao(bully):
    """Thread dedicada para escutar batimentos e mensagens de eleição dos outros semáforos."""
    while True:
        try:
            conn = pika.BlockingConnection(pika.ConnectionParameters(host=BROKER_HOST))
            ch = conn.channel()
            ch.exchange_declare(exchange='exchange_coordenacao', exchange_type='topic')
            
            queue_name = f"fila_coordenacao_{NODE_ID}"
            ch.queue_declare(queue=queue_name, exclusive=True)
            
            ch.queue_bind(exchange='exchange_coordenacao', queue=queue_name, routing_key="coordenacao.heartbeat.*")
            ch.queue_bind(exchange='exchange_coordenacao', queue=queue_name, routing_key=f"coordenacao.eleicao.{NODE_ID}")
            ch.queue_bind(exchange='exchange_coordenacao', queue=queue_name, routing_key="coordenacao.coordenador")

            def callback(ch, method, properties, body):
                dados = json.loads(body)
                routing_key = method.routing_key
                
                if "heartbeat" in routing_key:
                    bully.atualizar_heartbeat(dados["remetente"])
                    if dados["sou_lider"]:
                        with bully.lock:
                            if bully.estado == "NORMAL":
                                bully.lider_id = dados["remetente"]
                                
                elif "eleicao" in routing_key:
                    print(f"📩 [SEMÁFORO_{NODE_ID}] Recebi requisição de ELEIÇÃO do nó {dados['remetente']}. Respondendo OK.")
                    bully.atualizar_heartbeat(NODE_ID) 
                    threading.Thread(target=bully.iniciar_eleicao, daemon=True).start()
                    
                elif "coordenador" in routing_key:
                    with bully.lock:
                        bully.lider_id = dados["lider"]
                        bully.estado = "NORMAL"
                    print(f"📢 [SEMÁFORO_{NODE_ID}] Novo Coordenador oficial reconhecido: Nó {dados['lider']}")

            ch.basic_consume(queue=queue_name, on_message_callback=callback, auto_ack=True)
            ch.start_consuming()
        except:
            time.sleep(2)

def main():
    global total_veiculos_processados, relogio_logico_interno
    print(f"=== INICIANDO NÓ SEMÁFORO [{NODE_ID}] ===")
    
    estado_anterior = state_manager.recuperar_estado()
    total_veiculos_processados = estado_anterior["total_veiculos_processados"]
    relogio_logico_interno = estado_anterior["ultimo_relogio_logico"]

    quorum_env = os.getenv("QUORUM_MINIMO")
    if quorum_env:
        try:
            quorum_val = int(quorum_env)
        except ValueError:
            quorum_val = None
    else:
        quorum_val = None

    bully = BullyElection(NODE_ID, TOTAL_NODES, BROKER_HOST, quorum_minimo=quorum_val)
    causal_buffer = CausalBuffer(processar_callback=processar_dados_trafego)

    threading.Thread(target=causal_buffer.processar_mensagens_prontas, daemon=True).start()
    threading.Thread(target=escutar_broker_coordenacao, args=(bully,), daemon=True).start()
    threading.Thread(target=bully.emitir_heartbeats, daemon=True).start()
    threading.Thread(target=bully.checar_quorum_e_liderança, daemon=True).start()
    threading.Thread(target=escutar_requisicoes_tempo, args=(bully, BROKER_HOST), daemon=True).start()

    while True:
        try:
            conn = pika.BlockingConnection(pika.ConnectionParameters(host=BROKER_HOST))
            ch = conn.channel()
            ch.exchange_declare(exchange='exchange_trafego', exchange_type='topic')
            
            queue_name = f"fila_trafego_semaforo_{NODE_ID}"
            ch.queue_declare(queue=queue_name, durable=True)
            ch.queue_bind(exchange='exchange_trafego', queue=queue_name, routing_key="trafego.sensor.*")

            def callback_trafego(ch, method, properties, body):
                # Se o Semáforo estiver isolado em Modo de Segurança devido à partição de rede, ele não deve processar telemetrias urbanas por falta de consistência global
                if bully.estado == "MODO_SEGURANCA":
                    return 
                
                msg = json.loads(body)
                causal_buffer.adicionar_mensagem(msg)
                ch.basic_ack(delivery_tag=method.delivery_tag)

            ch.basic_consume(queue=queue_name, on_message_callback=callback_trafego, auto_ack=False)
            ch.start_consuming()
        except Exception:
            time.sleep(2)

if __name__ == "__main__":
    main()