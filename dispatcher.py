import server_pb2_grpc
import grpc
import stomp
import sys
from time import sleep
from dispatcherthread import DispatcherThread


class DispatcherListener(stomp.ConnectionListener):
    #Il body sarà del tipo "richiesta-id-prodotto"
    def __init__(self, stub, conn):
        super().__init__()
        self.stub = stub
        self.conn = conn
    
    def on_message(self, frame):
        print(f"[DISPATCHER] Ricevuta richiesta {frame.body} dal client")
        self.dispatch(frame.body)
    
    def dispatch(self, data):
        p = DispatcherThread(data, self.stub,  self.conn)
        p.start()

    
IP = 'localhost'
PORT = 50051

if __name__ == "__main__":
    
    conn = stomp.Connection([('127.0.0.1', 61613)])
    stub = server_pb2_grpc.ServerStub(grpc.insecure_channel(f"{IP}:{PORT}"))
    conn.set_listener("dispatcher-listener", DispatcherListener(stub, conn))
    conn.connect(wait=True)
    destination = "/queue/richieste"
    conn.subscribe(destination=destination, id = 1, ack='auto')
    
    try:
        while True:
            sleep(5)
    except KeyboardInterrupt:
        print("[DISPATCHER] Dispatcher terminato")
    finally:
        conn.unsubscribe(id=1)
        conn.disconnect()