import socket,sys,time,os,json,ssl,threading,urllib.request,urllib.error
from cryptography.fernet import Fernet, InvalidToken

# Direccion del registry y su certificado (si es autofirmado, con --ca), se rellenan en el main
REGISTRY = ""
CA = None
# Clave simetrica que nos da la central al autenticarnos, None si no tenemos
CLAVE = None
# La clave buena guardada mientras usamos una falsa (opcion 5 del menu), None si no
CLAVE_BUENA = None
# True si la central nos contesta que no entiende lo que le mandamos (se lo decimos tambien al engine)
NO_COMPRENSIBLE = False
# True si la central nos ha revocado la clave, entonces no se reconecta solo
REVOCADA = False
# El menu lo pone a True para que el bucle del main cierre la conexion con la central y se autentique otra vez
RECONECTAR = False

STX = b'\x02'
ETX = b'\x03'
ENQ = b'\x05'
ACK = b'\x06'
NACK = b'\x15'
EOT = b'\x04'

def construir_trama(datos):
    lrc = 0
    for b in datos:
        lrc ^= b
    return STX + datos + ETX + bytes([lrc])

def enviar(sock, datos):
    # Mandamos la trama y esperamos 1 byte, si es NACK la mandamos otra vez
    trama = construir_trama(datos.encode())
    while True:
        sock.sendall(trama)
        resp = sock.recv(1)
        if resp == ACK:
            break
        elif not resp:
            raise ConnectionError("han cerrado la conexion")
        else:
            print("NACK, reenvio la trama")

def recibir(sock):
    buffer = b''
    while True:
        # La trama esta entera cuando tenemos el ETX y un byte mas, que es el LRC
        fin = buffer.find(ETX)
        if fin != -1 and len(buffer) >= fin + 2:
            datos = buffer[1:fin] # Nos saltamos el STX
            lrc = 0
            for b in datos:
                lrc ^= b
            if lrc == buffer[fin+1]:
                sock.sendall(ACK)
                return datos.decode()
            # Si el LRC no cuadra pedimos que la manden otra vez
            print("LRC mal, mando NACK")
            sock.sendall(NACK)
            buffer = b''
        # recv espera hasta que llegue algo
        trozo = sock.recv(1024)
        # Si el otro cierra bien llega un FIN de TCP y recv devuelve vacio, asi sabemos que ha cerrado
        if not trozo:
            raise ConnectionError("han cerrado la conexion")
        buffer += trozo

# ---- Registry ----
# La credencial nos la da el registry al darnos de alta y la guardamos en un fichero,
# asi si se reinicia el monitor no hay que volver a darse de alta.
# Va en una carpeta aparte para que en docker se pueda montar fuera y no se pierda al borrar el contenedor
CARPETA_CREDENCIALES = "credenciales"

def fichero_credencial(id_ws):
    return os.path.join(CARPETA_CREDENCIALES, "credencial_" + id_ws + ".txt")

def leer_credencial(id_ws):
    if not os.path.exists(fichero_credencial(id_ws)):
        return None
    with open(fichero_credencial(id_ws)) as f:
        return f.read().strip()

def guardar_credencial(id_ws, credencial):
    os.makedirs(CARPETA_CREDENCIALES, exist_ok=True)
    with open(fichero_credencial(id_ws), "w") as f:
        f.write(credencial)

def borrar_credencial(id_ws):
    if os.path.exists(fichero_credencial(id_ws)):
        os.remove(fichero_credencial(id_ws))

def crear_token(id_ws, credencial):
    # La credencial no se manda nunca, se manda el id cifrado con ella
    # Fernet mete la hora dentro, asi que el registry lo rechaza a los 60 segundos
    return Fernet(credencial.encode()).encrypt(id_ws.encode()).decode()

def peticion_registry(metodo, ruta, cuerpo=None, token=None):
    # Devuelve (codigo, json de la respuesta). Codigo 0 si el registry no responde
    datos = None
    if cuerpo is not None:
        datos = json.dumps(cuerpo).encode()
    peticion = urllib.request.Request(REGISTRY + ruta, data=datos, method=metodo)
    peticion.add_header("Content-Type", "application/json")
    if token is not None:
        peticion.add_header("Authorization", "Bearer " + token)
    # Con el certificado del registry comprobamos que hablamos con el de verdad (HTTPS)
    contexto = ssl.create_default_context(cafile=CA)
    try:
        with urllib.request.urlopen(peticion, timeout=5, context=contexto) as r:
            return r.status, json.loads(r.read().decode())
    except urllib.error.HTTPError as e:
        # 4xx o 5xx, el registry contesta pero no le ha gustado
        return e.code, json.loads(e.read().decode() or "{}")
    except (OSError, ValueError) as e:
        print("WM_Registry no responde:", e)
        return 0, {}

def alta_registry(id_ws, ubicacion):
    codigo, resp = peticion_registry("PUT", "/api/ws/" + id_ws, {"ubicacion": ubicacion})
    if codigo == 201:
        guardar_credencial(id_ws, resp["credencial"])
        print("Alta hecha en el registry, credencial guardada")
        return True
    if codigo != 0:
        print("El registry no me da de alta:", resp.get("error"))
    return False

def baja_registry(id_ws):
    credencial = leer_credencial(id_ws)
    if credencial is None:
        print("No tengo credencial, no estoy dado de alta")
        return False
    codigo, resp = peticion_registry("DELETE", "/api/ws/" + id_ws, token=crear_token(id_ws, credencial))
    if codigo == 200:
        borrar_credencial(id_ws)
        print("Baja hecha en el registry")
        return True
    if codigo != 0:
        print("El registry no me da de baja:", resp.get("error"))
    return False

# ---- Central ----

def conectar_central(ip, puerto, id_ws, ubicacion):
    # Una sola conexion que se queda abierta: saludo y AUTH
    # La central solo deja mandar ALERT y CLEAR por la misma conexion por la que se hizo el AUTH
    global CLAVE, CLAVE_BUENA, NO_COMPRENSIBLE
    # Sin credencial no podemos hacer el token, primero hay que darse de alta en el registry
    credencial = leer_credencial(id_ws)
    if credencial is None:
        print("No estoy dado de alta en el registry, no me puedo autenticar")
        return None
    try:
        central = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        # Si la central muere de golpe no llega nada, con el timeout si en 5 segundos no contesta salta un error y la damos por caida
        central.settimeout(5)
        central.connect((ip,puerto))
        central.sendall(ENQ)#hay alguin?
        if central.recv(1) != ACK:
            print("La central no ha contestado al saludo")
            central.close()
            return None
        # El alta ya no se hace aqui sino en el registry, a la central solo le mandamos el token
        enviar(central, "AUTH#" + id_ws + "#" + crear_token(id_ws, credencial))
        respuesta = recibir(central)
        campos = respuesta.split("#")
        if campos[0] != "OK_AUTH":
            # KO_AUTH#id#motivo
            print("La central no me deja entrar:", respuesta)
            central.close()
            return None
        # OK_AUTH#id#ubicacion#clave cifrada con nuestra credencial, solo nosotros la podemos abrir
        try:
            CLAVE = Fernet(credencial.encode()).decrypt(campos[3].encode()).decode()
            CLAVE_BUENA = None
            NO_COMPRENSIBLE = False
        except (InvalidToken, IndexError):
            print("No puedo descifrar la clave que me manda la central")
            central.close()
            return None
        print("Autenticado en la central, ubicacion:", campos[2])
        return central
    except OSError:
        print("No puedo hablar con la central")
        return None

def hablar_central(central, mensaje):
    # Se manda por la conexion que ya esta abierta, cifrado con la clave que nos dio la central
    global CLAVE, REVOCADA, NO_COMPRENSIBLE
    if central is None or CLAVE is None:
        return None
    try:
        enviar(central, Fernet(CLAVE.encode()).encrypt(mensaje.encode()).decode())
        respuesta = recibir(central)
    except OSError:
        print("Imposible conectar con WM_Central")
        central.close()
        return None
    try:
        texto = Fernet(CLAVE.encode()).decrypt(respuesta.encode()).decode()
        NO_COMPRENSIBLE = False
        return texto
    except InvalidToken:
        pass
    # Si no se descifra es que la central nos contesta en claro: KO_KEY o ERR
    if respuesta.startswith("KO_KEY"):
        # Nos han revocado la clave, no volvemos a entrar hasta que se reautentique desde el menu
        print("La central ha revocado mi clave, fuera de servicio hasta reautenticar")
        CLAVE = None
        REVOCADA = True
        central.close()
        return None
    # La central no entiende lo que le mandamos (claves distintas en cada lado)
    print("Mensajes con WM_Central no comprensibles:", respuesta)
    NO_COMPRENSIBLE = True
    return respuesta

def abrir_servidor(puerto):
    servidor = socket.socket(socket.AF_INET, socket.SOCK_STREAM)#crear socket
    servidor.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)#liberar socket rapidamente , por si es necessario al cerrar el monitor
    servidor.bind(('0.0.0.0', puerto))#asociar socketal puerto, para que escuche por cualquier tarjeta de red, que escuche todo
    servidor.listen(1)#el cocket empieza escuchar , solo 1 puede eperar en la cola
    servidor.settimeout(1)#el accept solo espera 1 segundo, si no el monitor se queda parado y no manda los HEART a la central duro, evitar quedarse parado 
    print("Esperando al engine en el puerto", puerto)
    return servidor

# ---- Menu ----
# Va en otro hilo para que el input no pare los latidos. El menu no toca el socket de la central,
# solo cambia RECONECTAR y el bucle del main es el que se vuelve a conectar

def menu(id_ws, ubicacion):
    global REVOCADA, RECONECTAR, CLAVE, CLAVE_BUENA
    while True:
        print("\n--- MENU", id_ws, "---")
        print("1. Alta en el registry")
        print("2. Baja en el registry")
        print("3. Volver a autenticarse en la central")
        print("4. Ver estado")
        print("5. Cambiar la clave por una falsa / volver a la buena")
        try:
            opcion = input().strip()
        except EOFError:
            # No hay teclado (docker sin -it), el monitor sigue pero sin menu
            print("Sin teclado, el menu no funciona")
            return
        if opcion == "1":
            if alta_registry(id_ws, ubicacion):
                REVOCADA = False
                RECONECTAR = True
        elif opcion == "2":
            if baja_registry(id_ws):
                # Sin credencial ya no nos podemos autenticar, asi que cortamos con la central
                RECONECTAR = True
        elif opcion == "3":
            if leer_credencial(id_ws) is None:
                print("Primero hay que darse de alta en el registry")
            else:
                REVOCADA = False
                RECONECTAR = True
        elif opcion == "4":
            print("Dado de alta en el registry:", leer_credencial(id_ws) is not None)
            print("Autenticado en la central:", CLAVE is not None)
            print("Clave revocada:", REVOCADA)
            print("Usando clave falsa:", CLAVE_BUENA is not None)
        elif opcion == "5":
            # Para probar: la clave cambia solo en la WS (monitor y engine), la central sigue con la buena
            if CLAVE is None:
                print("No tengo clave, primero hay que autenticarse")
            elif CLAVE_BUENA is None:
                CLAVE_BUENA = CLAVE
                CLAVE = Fernet.generate_key().decode()
                print("Ahora uso una clave falsa")
            else:
                CLAVE = CLAVE_BUENA
                CLAVE_BUENA = None
                print("Vuelvo a la clave buena")
        else:
            print("Opcion no valida")

def main():
    global RECONECTAR, CLAVE, REGISTRY, CA
    # WM_WS_M.py <puerto_engine> <ip_central:puerto> <url_registry> <id_ws> [ubicacion] [--ca certificado]
    uso = "Uso: python WM_WS_M.py <puerto_engine> <ip_central:puerto> <https://registry> <id_ws> [ubicacion] [--ca registry.crt]"
    args = sys.argv[1:]
    # El --ca puede ir en cualquier sitio, lo quitamos de la lista para que no lie al resto
    if "--ca" in args:
        i = args.index("--ca")
        if i + 1 >= len(args):
            print("Falta el fichero del certificado despues de --ca")
            sys.exit(1)
        CA = args[i + 1]
        del args[i:i + 2]
        if not os.path.exists(CA):
            print("No existe el certificado", CA)
            sys.exit(1)
    if len(args) != 4 and len(args) != 5:
        print(uso)
        sys.exit(1)

    puerto_engine = int(args[0])
    dir_central = args[1].split(":")
    ip_central = dir_central[0]
    puerto_central = int(dir_central[1])
    # Quitamos la / del final para que no salga // al juntar las rutas
    REGISTRY = args[2].rstrip("/")
    # La credencial viaja por aqui, asi que solo dejamos HTTPS
    if not REGISTRY.startswith("https://"):
        print("La direccion del registry tiene que empezar por https://")
        sys.exit(1)
    id_ws = args[3]
    # La ubicacion se manda al darse de alta en el registry, si no la pasan ponemos una cualquiera
    ubicacion = "Sin ubicacion"
    if len(args) == 5:
        ubicacion = args[4]
    # El # separa los campos de los mensajes, si va en el id o la ubicacion la central lo corta
    if "#" in id_ws or "#" in ubicacion:
        print("El id y la ubicacion no pueden llevar #, es el separador de los mensajes")
        sys.exit(1)

    print(f"Monitor {id_ws} --> central {ip_central}:{puerto_central}, registry {REGISTRY}, engine en {puerto_engine}")

    # Si la central no esta no nos cerramos, el bucle de mas abajo lo vuelve a intentar
    central = conectar_central(ip_central, puerto_central, id_ws, ubicacion)

    servidor = abrir_servidor(puerto_engine)
    # daemon para que al cerrar el monitor no se quede el hilo esperando al input
    threading.Thread(target=menu, args=(id_ws, ubicacion), daemon=True).start()
    engine = None # El socket del engine, None si todavia no se ha conectado
    clave_engine = None # La ultima clave que le hemos mandado al engine
    clave_pendiente = True # Para mandarsela al engine nada mas conectarse
    aviso_engine = False # Lo ultimo que le hemos dicho al engine de si la central nos entiende

    # Sin engine no se puede regar, asi que empezamos con averia hasta que conteste OK
    averia = True
    if central is not None:
        if hablar_central(central, "ALERT#" + id_ws + "#LEAK") is None:
            central = None#no hya conexion con central
    latidos = 0
    vueltas = 0
    ultimo_intento = time.time() # Para no intentar conectar con la central cada segundo si nos dice que no
    ultima_respuesta = ""
    while True:
        vueltas += 1

        # Desde el menu nos piden cerrar con la central (reautenticar, alta o baja)
        if RECONECTAR:
            RECONECTAR = False
            ultimo_intento = 0 # Lo ha pedido el usuario, se intenta ya sin esperar
            if central is not None:
                central.close()
                central = None
            CLAVE = None

        # Si se ha caido la central intentamos conectar otra vez, menos si nos han revocado la clave
        # o no estamos dados de alta (si no estaria todo el rato sacando el aviso)
        # Se prueba como mucho cada 5 segundos, si no saca el mismo error todo el rato
        if central is None and not REVOCADA and leer_credencial(id_ws) is not None and time.time() - ultimo_intento >= 5:
            ultimo_intento = time.time()
            central = conectar_central(ip_central, puerto_central, id_ws, ubicacion)
            if central is not None and averia:
                # La central se olvida de la averia al volver a autenticarnos, hay que repetirsela
                hablar_central(central, "ALERT#" + id_ws + "#LEAK")

        # Cada 5 vueltas le decimos a la central que seguimos vivos, si no corta a los 30 segundos
        if vueltas % 5 == 0 and central is not None:
            if hablar_central(central, "HEART#" + id_ws) is None:
                central = None

        if engine is None:
            # Miramos si ha llegado el engine, el accept espera 1 segundo como mucho
            try:
                engine, addr = servidor.accept()
                engine.settimeout(3) # Si muere de golpe no llega nada, asi que si en 3 segundos no contesta salta un error y lo damos por caido
                print("Engine conectado desde", addr)
                # Lo primero es decirle al engine que estacion es, el id solo lo sabe el monitor
                enviar(engine, "ID#" + id_ws + "#" + ubicacion)
                clave_pendiente = True
                aviso_engine = False # el engine nuevo empieza pensando que todo va bien
            except OSError:
                pass
            continue

        # Cada segundo le preguntamos al engine si esta bien
        latidos += 1
        try:
            # El engine necesita la misma clave para cifrar lo de kafka, se la mandamos al conectarse
            # y cada vez que cambie (nueva autenticacion o revocada, entonces va vacia)
            if clave_pendiente or CLAVE != clave_engine:
                enviar(engine, "CLAVE#" + (CLAVE or ""))
                clave_engine = CLAVE
                clave_pendiente = False
            # Si la central no nos entiende (claves distintas) el engine tambien lo tiene que enseñar
            if NO_COMPRENSIBLE != aviso_engine:
                enviar(engine, "AVISO#" + ("NO_COMPRENSIBLE" if NO_COMPRENSIBLE else "OK"))
                aviso_engine = NO_COMPRENSIBLE
            # Le mandamos tambien el numero para que el engine lleve la misma cuenta
            enviar(engine, "SALUD#" + str(latidos))
            respuesta = recibir(engine)
        except OSError:
            # No contesta o ha cerrado la conexion
            respuesta = "SIN_RESPUESTA"
        # Solo lo sacamos cuando cambia, si no el menu se pierde entre tantas lineas
        if respuesta != ultima_respuesta:
            print("Latido", latidos, respuesta)
            ultima_respuesta = respuesta

        if respuesta != "OK" and not averia:
            averia = True
            print("Averia, aviso a la central")
            respuesta_central = hablar_central(central, "ALERT#" + id_ws + "#LEAK")
            print("Respuesta de la central:", respuesta_central)
            if respuesta_central is None:
                central = None
        elif respuesta == "OK" and averia:
            averia = False
            print("Averia resuelta, aviso a la central")
            respuesta_central = hablar_central(central, "CLEAR#" + id_ws)
            print("Respuesta de la central:", respuesta_central)
            if respuesta_central is None:
                central = None

        if respuesta == "SIN_RESPUESTA":
            engine.close()
            engine = None
            print("Esperando al engine en el puerto", puerto_engine)
        time.sleep(1)

if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("Monitor apagado")
