import threading
import time


class CausalBuffer:
    def __init__(self, processar_callback):
        self.buffer = []
        self.lock = threading.Lock()
        self.processar_callback = processar_callback
        self.janela_espera = 4.0

    def adicionar_mensagem(self, msg):
        with self.lock:
            self.buffer.append({"msg": msg, "tempo_chegada": time.time()})
            self.buffer.sort(key=lambda x: x["msg"]["timestamp_logico"])

    def processar_mensagens_prontas(self):
        while True:
            time.sleep(0.5)
            with self.lock:
                agora = time.time()
                mensagens_para_processar = []

                while self.buffer and (agora - self.buffer[0]["tempo_chegada"]) >= self.janela_espera:
                    item = self.buffer.pop(0)
                    mensagens_para_processar.append(item["msg"])

                for msg in mensagens_para_processar:
                    self.processar_callback(msg)
