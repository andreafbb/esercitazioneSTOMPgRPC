import grpc
from concurrent import futures
import server_pb2
import server_pb2_grpc
from queue import Queue

QUEUE_SIZE = 5

class Server(server_pb2_grpc.ServerServicer):
    #Implementiamo ora il server con le chiamate RPC
    #In request abbiamo gli operandi del tipo msg
    #Restituiremo poi al dispatcher i risultati
    
    def __init__(self):
        super().__init__()
        self.laptop = Queue(QUEUE_SIZE)
        self.smartphone = Queue(QUEUE_SIZE)
        
    #Depositiamo il prodotto con id
    def deposita(self, request, context):
        
        if request.prodotto == "laptop":
            self.laptop.put(request.id_articolo)
            
        elif request.prodotto == "smartphone":
            self.smartphone.put(request.id_articolo)
        
        else:
            print("[SERVER] Errore prodotto non esistente")
        return server_pb2.result(
            response = 'depositato'
        )
    
    #Preleviamo l'id del primo prodotto disponibile dalle code
    def preleva(self, request, context):
        
        id_articolo = request.id_articolo
        
        if request.prodotto == "laptop":
            id_articolo = self.laptop.get()
            
        elif request.prodotto == "smartphone":
            id_articolo = self.smartphone.get()
        
        else:
            print("[SERVER] Errore prodotto non esistente")
        return server_pb2.result(
            response = str(id_articolo)
        )
    
    #Svuotiamo entrambe le code di prodotti
    def svuota(self, request, context):
        self.svuota_coda(self.laptop)
        self.svuota_coda(self.smartphone)
        return server_pb2.result(
            response = 'svuotata'
        )
    
    #Funzione che svuota la coda in input
    def svuota_coda(self, queue: Queue):
        while not queue.empty():
            queue.get_nowait()

IP = 'localhost' 
PORT = 50051   

if __name__ == "__main__":
    
    #Startiamo il server gRPC 
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    server_pb2_grpc.add_ServerServicer_to_server(
        Server(),
        server
    )
    
    server.add_insecure_port("[::]:"+ str(PORT))
    server.start()
    print(f"[SERVER] Magazzino avviato sulla porta: {PORT}")
    server.wait_for_termination()