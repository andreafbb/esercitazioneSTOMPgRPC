import server_pb2
from threading import Thread

class DispatcherThread(Thread):
    
    def __init__(self, data, stub, conn):
        super().__init__()
        self.data = data
        self.stub = stub
        self.conn = conn
        
    def run(self): 
        richiesta, id_articolo, prodotto = self.data.split("-")
        
        id_articolo = int(id_articolo)
        
        if richiesta == "deposita":
            result = self.stub.deposita(server_pb2.msg(id_articolo=id_articolo, prodotto=prodotto))
        elif richiesta == "preleva":
            result = self.stub.preleva(server_pb2.msg(id_articolo=id_articolo, prodotto=prodotto))
        elif richiesta == "svuota":
            result = self.stub.svuota(server_pb2.msg(id_articolo=id_articolo, prodotto=prodotto))
        else:
            print(f"[DISPATCHER] Richiesta non valida: {richiesta}")
            return
        
        self.conn.send(destination="/queue/risposte", body = result.response)

