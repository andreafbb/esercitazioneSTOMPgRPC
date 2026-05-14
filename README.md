# esercitazioneSTOMPgRPC — Magazzino con STOMP + gRPC

## Descrizione dell'esercizio

L'esercizio richiede di implementare un sistema di gestione magazzino che integra **due tecnologie middleware** nello stesso sistema:

- **STOMP** su broker **ActiveMQ** per la comunicazione asincrona tra Client e Dispatcher
- **gRPC** per la comunicazione sincrona e tipizzata tra Dispatcher e Server

Il sistema gestisce operazioni di deposito (`deposita`), prelievo (`preleva`) e svuotamento (`svuota`) su code di prodotti (`laptop` e `smartphone`). Il Client invia richieste al broker STOMP senza attendere risposta immediata (fire-and-forget verso `/queue/richieste`). Il Dispatcher riceve le richieste dal broker, avvia un thread per ognuna, chiama il Server via gRPC e invia la risposta su `/queue/risposte`. Il Client è in ascolto su `/queue/risposte` per ricevere le risposte in modo asincrono.

---

## Architettura e workflow

```
client.py
  │
  │  SEND (body: "deposita-{id}-{prodotto}")   × 10
  │  SEND (body: "preleva-{0}-{prodotto}")     × 5
  │  SEND (body: "svuota-{0}-{None}")          × 1
  ▼
/queue/richieste ──────────────────────▶ dispatcher.py (DispatcherListener)
                                                │
                                                │  on_message(frame)
                                                │  dispatch(frame.body)
                                                │  ──▶ DispatcherThread(data, stub, conn)
                                                │
                                         DispatcherThread
                                                │  parsa "richiesta-id-prodotto"
                                                │  chiama gRPC stub:
                                                │    stub.deposita(msg)
                                                │    stub.preleva(msg)
                                                │    stub.svuota(msg)
                                                ▼
                                         server.py (gRPC Server)
                                                │  gestisce la Queue interna
                                                │  restituisce result
                                                ▼
                                         DispatcherThread
                                                │  invia result.response
                                                │  su /queue/risposte via conn.send()
                                                ▼
/queue/risposte ◀──────────────────────────────────────────
  │
  ▼
client.py (ClientListener)
  │  on_message(frame)
  │  stampa frame.body
  │  chiama conn.ack(frame)
```

---

## File del progetto

### `server.proto`

Definisce il contratto gRPC del server magazzino. Contiene:

- **Servizio `Server`** con tre RPC unarie:
  ```protobuf
  rpc deposita(msg) returns (result) {}
  rpc preleva(msg)  returns (result) {}
  rpc svuota(msg)   returns (result) {}
  ```

- **Messaggio `msg`** (richiesta):
  - `id_articolo` (int32): ID dell'articolo da depositare o prelevare
  - `prodotto` (string): tipo di prodotto (`"laptop"` o `"smartphone"`)

- **Messaggio `result`** (risposta):
  - `response` (string): risposta generica come stringa, perché il tipo cambia a seconda dell'operazione:
    - `deposita` → `"depositato"`
    - `preleva` → ID dell'articolo prelevato (come stringa)
    - `svuota` → `"svuotata"`

---

### `server.py`

Implementa il server gRPC che gestisce le code interne dei prodotti.

**Costante `QUEUE_SIZE = 5`:** dimensione massima di ogni coda.

**Classe `Server`:** eredita da `server_pb2_grpc.ServerServicer`. Nel costruttore crea due code `multiprocessing.Queue`:
- `self.laptop = Queue(QUEUE_SIZE)` — coda per i laptop (max 5 posti)
- `self.smartphone = Queue(QUEUE_SIZE)` — coda per gli smartphone (max 5 posti)

**`deposita(request, context)`:**
- In base a `request.prodotto` inserisce `request.id_articolo` nella coda corrispondente con `queue.put(id_articolo)`
- Restituisce `result(response="depositato")`
- Se il prodotto è sconosciuto, stampa un errore

**`preleva(request, context)`:**
- In base a `request.prodotto` estrae il primo elemento dalla coda con `queue.get()`
- Restituisce `result(response=str(id_articolo))` (l'ID estratto come stringa)
- `queue.get()` è **bloccante**: se la coda è vuota, il thread gRPC aspetta finché non arriva un articolo

**`svuota(request, context)`:**
- Svuota entrambe le code chiamando `svuota_coda(self.laptop)` e `svuota_coda(self.smartphone)`
- `svuota_coda`: loop su `queue.get_nowait()` finché la coda è non vuota
- Restituisce `result(response="svuotata")`

**Avvio:** server gRPC su `localhost:50051` con `ThreadPoolExecutor(max_workers=10)`.

---

### `dispatcher.py`

Ponte tra STOMP e gRPC. Ascolta le richieste sulla coda STOMP e le instrada al server gRPC.

**Classe `DispatcherListener`:** estende `stomp.ConnectionListener`.
- **Costruttore `__init__(stub, conn)`:** riceve lo stub gRPC e la connessione STOMP
- **`on_message(frame)`:** riceve ogni frame dalla coda STOMP, stampa il body, chiama `dispatch(frame.body)`
- **`dispatch(data)`:** crea e avvia un `DispatcherThread(data, stub, conn)` per gestire la richiesta in parallelo

**Avvio del Dispatcher:**
- Crea una connessione STOMP verso `127.0.0.1:61613`
- Crea lo stub gRPC verso `localhost:50051`
- Registra il listener `DispatcherListener`
- Si connette al broker con `conn.connect(wait=True)`
- Si iscrive a `/queue/richieste` con `ack='auto'`
- Loop infinito con `sleep(5)` per mantenere il processo attivo

---

### `dispatcherthread.py`

Thread che esegue una singola richiesta gRPC e pubblica la risposta su STOMP.

**Classe `DispatcherThread`:** estende `Thread`.
- **Costruttore `__init__(data, stub, conn)`:** riceve il body del messaggio STOMP, lo stub gRPC e la connessione STOMP

**`run()`:**
1. Parsa il body: `richiesta, id_articolo, prodotto = data.split("-")`
2. Converte `id_articolo` in `int`
3. In base a `richiesta`:
   - `"deposita"` → `stub.deposita(server_pb2.msg(id_articolo=id_articolo, prodotto=prodotto))`
   - `"preleva"` → `stub.preleva(server_pb2.msg(...))`
   - `"svuota"` → `stub.svuota(server_pb2.msg(...))`
   - altrimenti stampa errore e ritorna
4. Invia `result.response` come risposta STOMP: `conn.send(destination="/queue/risposte", body=result.response)`

---

### `client.py`

Genera richieste verso STOMP e ascolta le risposte.

**Classe `ClientListener`:** estende `stomp.ConnectionListener`.
- **`on_message(frame)`:** stampa la risposta ricevuta con `f"[CLIENT] Ricevuto messaggio di risposta: {frame.body}"` e fa l'ACK esplicito con `conn.ack(frame.headers['message-id'], 1)`

**Funzione `client()`:**
1. Si connette al broker STOMP su `127.0.0.1:61613`
2. Registra il `ClientListener`
3. Si connette con `conn.connect(wait=True)`
4. Invia **10 richieste di deposito** sulla coda `/queue/richieste`:
   ```python
   for i in range(10):
       prodotto = choice(["laptop", "smartphone"])
       id_articolo = randint(1, 100)
       conn.send(destination="/queue/richieste", body=f"deposita-{id_articolo}-{prodotto}")
   ```
5. Invia **5 richieste di prelievo**:
   ```python
   for i in range(5):
       prodotto = choice(prodotti)
       conn.send(destination="/queue/richieste", body=f"preleva-{0}-{prodotto}")
   ```
6. Invia **1 richiesta di svuotamento**:
   ```python
   conn.send(destination="/queue/richieste", body=f"svuota-{0}-{None}")
   ```
7. Si iscrive a `/queue/risposte` con `ack='client'` per ricevere le risposte
8. Loop infinito con `sleep(5)` in attesa delle risposte

---

### `server_pb2.py` e `server_pb2_grpc.py`

File autogenerati da `protoc` a partire da `server.proto`. Non vanno modificati a mano.

Per rigenerarli:
```bash
python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. server.proto
```

---

## Requisiti

- Python 3
- Broker ActiveMQ in esecuzione con endpoint STOMP su `127.0.0.1:61613`
- Librerie Python:

```bash
pip install grpcio grpcio-tools stomp.py
```

---

## Esecuzione

Apri **tre terminali** nella cartella `esercitazioneSTOMPgRPC/`.

**Terminale 1 — Avvia il server gRPC:**
```bash
python3 server.py
```
Output atteso:
```
[SERVER] Magazzino avviato sulla porta: 50051
```

**Terminale 2 — Avvia il Dispatcher:**
```bash
python3 dispatcher.py
```

**Terminale 3 — Avvia il client:**
```bash
python3 client.py
```

Il client invia le 16 richieste (10 depositi + 5 prelievi + 1 svuota) e poi rimane in ascolto delle risposte che arrivano su `/queue/risposte`.

---

## Concetti chiave

| Concetto | Dove si applica |
|---|---|
| Integrazione STOMP + gRPC | Il Dispatcher è il bridge: riceve via STOMP, chiama via gRPC |
| STOMP `ConnectionListener` | `DispatcherListener` e `ClientListener`: callback asincrona `on_message` |
| Thread per ogni richiesta | `DispatcherThread` gestisce una richiesta gRPC senza bloccare il listener STOMP |
| Body STOMP come stringa serializzata | Formato `"richiesta-id-prodotto"` — parsing manuale con `split("-")` |
| `Queue` bloccante lato gRPC | `queue.get()` in `preleva` blocca se la coda è vuota finché non arriva un deposito |
| `svuota` come operazione di reset | Drena entrambe le code con `get_nowait()` in loop |
| `ack='client'` con ACK esplicito | Il client fa `conn.ack(frame.headers['message-id'], 1)` dopo ogni risposta ricevuta |
