import os
import time
import json
import threading
import pika

class BullyElection:
    def __init__(self, node_id, total_nodes, broker_host, quorum_minimo=None):
        self.node_id = node_id
        self.total_nodes = total_nodes
        self.broker_host = broker_host
        # Allow overriding quorum for testing via constructor or env var
        env_quorum = os.getenv("QUORUM_MINIMO")
        if quorum_minimo is not None:
            self.quorum_minimo = int(quorum_minimo)
        elif env_quorum is not None:
            try:
                self.quorum_minimo = int(env_quorum)
            except ValueError:
                self.quorum_minimo = (total_nodes // 2) + 1
        else:
            self.quorum_minimo = (total_nodes // 2) + 1 # Quórum absoluto = 3 para 4 nós
        
        self.estado = "NORMAL"
        self.lider_id = None
        self.lock = threading.Lock()

        self.nos_ativos = {}
        self.start_time = time.time()

    def atualizar_heartbeat(self, id_remetente):
        with self.lock:
            if id_remetente != self.node_id:
                self.nos_ativos[id_remetente] = time.time()

    def checar_quorum_e_liderança(self):
        """Roda periodicamente para validar falhas do líder e divisões de rede."""
        while True:
            time.sleep(2)
            agora = time.time()
            
            with self.lock:
                # Remove nós que não enviam heartbeat há mais de 4 segundos
                self.nos_ativos = {id_no: t for id_no, t in self.nos_ativos.items() if (agora - t) < 4.0}

                total_na_particao = len(self.nos_ativos) + 1
                
                # Evita falso-positivo logo na inicialização: aguarda janela de estabilidade
                if (agora - self.start_time) < 5.0:
                    # ainda estamos no período de inicialização; não declarar partição
                    continue

                if total_na_particao < self.quorum_minimo:
                    if self.estado != "MODO_SEGURANCA":
                        print(f"🚨 [SEMÁFORO_{self.node_id}] ERRO: Partição detectada ({total_na_particao}/{self.quorum_minimo} nós). Entrando em MODO SEGURANCA!")
                        self.estado = "MODO_SEGURANCA"
                        self.lider_id = None
                    continue
                
                if self.estado == "MODO_SEGURANCA" and total_na_particao >= self.quorum_minimo:
                    self.estado = "NORMAL"
                    threading.Thread(target=self.iniciar_eleicao, daemon=True).start()
                    continue

                if self.lider_id != self.node_id and self.lider_id not in self.nos_ativos and self.estado == "NORMAL":
                    print(f"🕵️‍♂️ [SEMÁFORO_{self.node_id}] Líder {self.lider_id} caiu ou ficou isolado. Iniciando Eleição...")
                    threading.Thread(target=self.iniciar_eleicao, daemon=True).start()

    def iniciar_eleicao(self):
        with self.lock:
            if self.estado == "MODO_SEGURANCA": return
            self.estado = "ELEICAO"
            print(f"🗳️ [SEMÁFORO_{self.node_id}] Enviando proposta de eleição para IDs maiores...")

        respondeu_maior = False
        try:
            creds = pika.PlainCredentials('guest', 'guest')
            conn = pika.BlockingConnection(pika.ConnectionParameters(host=self.broker_host, credentials=creds))
            ch = conn.channel()
            ch.exchange_declare(exchange='exchange_coordenacao', exchange_type='topic')
            
            payload = {"remetente": self.node_id}

            for maior_id in range(self.node_id + 1, self.total_nodes + 1):
                ch.basic_publish(
                    exchange='exchange_coordenacao',
                    routing_key=f"coordenacao.eleicao.{maior_id}",
                    body=json.dumps(payload)
                )
            
            # Aguarda uma janela de 1.5s para ver se algum nó maior assume a eleição
            time.sleep(1.5)
            
            with self.lock:
                for maior_id in range(self.node_id + 1, self.total_nodes + 1):
                    if maior_id in self.nos_ativos:
                        respondeu_maior = True
            
            if not respondeu_maior and self.estado == "ELEICAO":
                self.proclamar_liderança(ch)
                
            conn.close()
        except Exception as e:
            with self.lock:
                self.estado = "NORMAL"
                self.lider_id = None
            print(f"[BULLY] Erro ao transmitir mensagens de eleição: {e}. Nova tentativa ocorrerá quando o quorum for reavaliado.")

    def proclamar_liderança(self, channel):
        with self.lock:
            self.estado = "NORMAL"
            self.lider_id = self.node_id
            print(f"👑 [SEMÁFORO_{self.node_id}] Eu ganhei a eleição! Sou o novo líder único do quórum.")
        
        payload = {"lider": self.node_id}
        channel.basic_publish(
            exchange='exchange_coordenacao',
            routing_key="coordenacao.coordenador",
            body=json.dumps(payload)
        )

    def emitir_heartbeats(self):
        """Thread que roda continuamente publicando a presença do nó."""
        while True:
            time.sleep(1.0)
            try:
                creds = pika.PlainCredentials('guest', 'guest')
                conn = pika.BlockingConnection(pika.ConnectionParameters(host=self.broker_host, credentials=creds))
                ch = conn.channel()
                ch.exchange_declare(exchange='exchange_coordenacao', exchange_type='topic')
                
                payload = {"remetente": self.node_id, "sou_lider": (self.lider_id == self.node_id)}
                ch.basic_publish(
                    exchange='exchange_coordenacao',
                    routing_key=f"coordenacao.heartbeat.{self.node_id}",
                    body=json.dumps(payload)
                )
                conn.close()
            except:
                pass