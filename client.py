import stomp
from time import sleep
from random import randint, choice

prodotti = ["laptop", "smartphone"]

class ClientListener(stomp.ConnectionListener):
    def __init__(self, conn):
        super().__init__()
        self.conn = conn
    
    def on_message(self, frame):
        '''
        ERRORE: manca un separatore (es. ": ") tra "risposta" e {frame.body} nella f-string.
        Deve essere: f"[CLIENT] Ricevuto messaggio di risposta: {frame.body}"
        '''
        print(f"[CLIENT] Ricevuto messaggio di risposta: {frame.body}")
        self.conn.ack(frame.headers['message-id'], 1)
        

def client():
    conn = stomp.Connection([('127.0.0.1', 61613)])
    '''
    ERRORE: ClientListener() viene istanziato senza argomenti, ma il costruttore
    richiede obbligatoriamente il parametro "conn".
    Deve essere: ClientListener(conn)
    In mancanza di ciò, viene lanciato TypeError a runtime.
    '''
    conn.set_listener("clien-listener", ClientListener(conn))
    conn.connect(wait=True)
    
    for i in range(10):
        prodotto = choice(prodotti)
        id_articolo = randint(1,100)
        conn.send(destination="/queue/richieste", body=f"deposita-{id_articolo}-{prodotto}")
    
    for i in range(5):
        prodotto = choice(prodotti)
        conn.send(destination="/queue/richieste", body=f"preleva-{0}-{prodotto}")
    
    conn.send(destination="/queue/richieste", body=f"svuota-{0}-{None}")
    
    #qui ci mettiamo in ascolto per eventuali risposte del Dispatcher
    conn.subscribe(destination="/queue/risposte", id=1, ack='client')
    print("[CLIENT] In ascolto per ricezione risposte")
    
    try:
        while True:
            sleep(5)
    except KeyboardInterrupt:
        print("[CLIENT] Client terminato")
    finally:
        conn.unsubscribe(id=1)
        conn.disconnect()
        
if __name__ == "__main__":
    client()