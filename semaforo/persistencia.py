import json
import os

class StateManager:
    def __init__(self, node_id):
        self.node_id = node_id
        self.filepath = f"/app/data/semaforo_{node_id}_state.json"

    def salvar_estado(self, total_veiculos, relogio_logico):
        estado = {
            "node_id": self.node_id,
            "total_veiculos_processados": total_veiculos,
            "ultimo_relogio_logico": relogio_logico
        }
        temp_file = self.filepath + ".tmp"
        try:
            with open(temp_file, "w") as f:
                json.dump(estado, f)
            os.replace(temp_file, self.filepath)
        except Exception as e:
            print(f"[PERSISTÊNCIA] Erro ao salvar checkpoint: {e}")

    def recuperar_estado(self):
        if os.path.exists(self.filepath):
            try:
                with open(self.filepath, "r") as f:
                    estado = json.load(f)
                print(f"[PERSISTÊNCIA] Estado recuperado com sucesso: {estado}")
                return estado
            except Exception as e:
                print(f"[PERSISTÊNCIA] Arquivo de checkpoint corrompido: {e}")
        print("[PERSISTÊNCIA] Nenhum estado anterior encontrado. Iniciando do zero.")
        return {"total_veiculos_processados": 0, "ultimo_relogio_logico": 0}