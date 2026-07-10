import time
import json
import threading
import pika

class PhysicalClock:
    def __init__(self):
        self.offset = 0.0
        self.lock = threading.Lock()

    def get_time(self):
        """Retorna o tempo físico local ajustado com o offset calculado."""
        with self.lock:
            return time.time() + self.offset

    def update_offset(self, new_offset):
        with self.lock:
            self.offset = new_offset


def iniciar_sincronizacao_cristian(sensor_id, broker_host, physical_clock_obj):
    """Executa em loop em uma Thread separada, sincronizando o relógio a cada 10 segundos."""
    while True:
        time.sleep(10)
        try:
            credentials = pika.PlainCredentials('guest', 'guest')
            connection = pika.BlockingConnection(pika.ConnectionParameters(host=broker_host, credentials=credentials))
            channel = connection.channel()

            channel.exchange_declare(exchange='exchange_tempo', exchange_type='topic')

            queue_name = f"fila_tempo_resposta_{sensor_id}"
            channel.queue_declare(queue=queue_name, exclusive=True)
            channel.queue_bind(exchange='exchange_tempo', queue=queue_name, routing_key=f"tempo.resposta.{sensor_id}")

            t0 = time.time() + physical_clock_obj.offset
            
            payload = {
                "sensor_id": sensor_id,
                "t0": t0
            }

            channel.basic_publish(
                exchange='exchange_tempo',
                routing_key='tempo.requisicao',
                body=json.dumps(payload)
            )
            print(f"[RELOGIO FISICO] Requisição de tempo enviada. T0 = {t0:.4f}")

            # Aguarda a resposta com um timeout dinâmico (basic_get) para não travar a thread
            # Tenta ler a resposta por até 5 segundos
            resposta_corpo = None
            for _ in range(50): 
                method_frame, header_frame, body = channel.basic_get(queue=queue_name, auto_ack=True)
                if method_frame:
                    resposta_corpo = body
                    break
                time.sleep(0.1)

            if resposta_corpo:
                # Registra T1: Tempo físico local na chegada da resposta
                t1 = time.time() + physical_clock_obj.offset
                dados = json.loads(resposta_corpo)
                t_servidor = dados["t_servidor"]

                # Cálculo de Cristian: RTT (Ida e Volta) e Novo Tempo Estimado
                rtt = t1 - t0
                tempo_estimado_servidor = t_servidor + (rtt / 2)
                
                # Calcula o desvio (offset) em relação ao tempo real do sistema do contêiner
                novo_offset = tempo_estimado_servidor - (time.time())
                physical_clock_obj.update_offset(novo_offset)

                print(f"[RELOGIO FISICO] Sincronizado! RTT: {rtt:.4f}s | Novo Offset: {novo_offset:.4f}s")
            else:
                print("[RELOGIO FISICO] Aviso: Servidor de tempo (Líder) não respondeu dentro do timeout.")

            connection.close()

        except Exception as e:
            print(f"[RELOGIO FISICO] Erro na sincronização de tempo: {e}. Tentando novamente no próximo ciclo.")