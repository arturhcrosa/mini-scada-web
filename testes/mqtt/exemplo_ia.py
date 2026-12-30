import time
import paho.mqtt.client as mqtt

# Configurações do broker (use "localhost" se estiver rodando um Mosquitto local)
BROKER = "localhost"
PORT = 1883
KEEPALIVE = 60

# Tópicos de teste (evite tópicos muito genéricos em brokers públicos)
TOPIC_BASE = "meu_teste_mqtt_exemplo"
TOPIC_1 = f"{TOPIC_BASE}/sensor1"
TOPIC_2 = f"{TOPIC_BASE}/sensor2"
TOPIC_ALL = f"{TOPIC_BASE}/#"


# --- Callbacks (API VERSION2) ---

def on_connect(client, userdata, flags, reason_code, properties):
    nome = userdata["nome"]
    if reason_code == 0:
        print(f"[{nome}] Conectado ao broker ({BROKER}:{PORT})")
        # Se o cliente tiver tópicos configurados, inscreve no on_connect
        # para garantir reinscrição automática em reconexões
        for topico in userdata.get("topicos_sub", []):
            client.subscribe(topico, qos=1)
    else:
        print(f"[{nome}] Falha na conexão. Código: {reason_code}")


def on_disconnect(client, userdata, disconnect_flags, reason_code, properties):
    nome = userdata["nome"]
    print(f"[{nome}] Desconectado (código: {reason_code})")


def on_subscribe(client, userdata, mid, reason_code_list, properties):
    nome = userdata["nome"]
    print(f"[{nome}] Inscrição confirmada (mid={mid}, códigos={reason_code_list})")


def on_publish(client, userdata, mid, reason_code, properties):
    nome = userdata["nome"]
    print(f"[{nome}] Publicação confirmada pelo broker (mid={mid}, código={reason_code})")


def on_message(client, userdata, msg):
    nome = userdata["nome"]
    payload = msg.payload.decode("utf-8", errors="replace")
    print(f"[{nome}] RECEBEU | tópico='{msg.topic}' | qos={msg.qos} | msg='{payload}'")


def criar_cliente(nome: str, topicos_sub=None) -> mqtt.Client:
    """Cria e configura um cliente MQTT com ID único e callbacks da versão 2."""
    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id=f"{nome}_{int(time.time() * 1000)}",
        userdata={
            "nome": nome,
            "topicos_sub": topicos_sub or [],
        },
    )
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_subscribe = on_subscribe
    client.on_publish = on_publish
    client.on_message = on_message
    return client


def main():
    # 2 Subscribers (um em tópico específico, outro com wildcard '#')
    sub_1 = criar_cliente("SUB_1", topicos_sub=[TOPIC_1])
    sub_2 = criar_cliente("SUB_2", topicos_sub=[TOPIC_ALL])

    # 2 Publishers
    pub_1 = criar_cliente("PUB_1")
    pub_2 = criar_cliente("PUB_2")

    clientes = [sub_1, sub_2, pub_1, pub_2]

    try:
        # Conecta e inicia o loop de rede em background para os 4 clientes
        for c in clientes:
            c.connect(BROKER, PORT, keepalive=KEEPALIVE)
            c.loop_start()

        # Aguarda estabilização das conexões e inscrições dos subscribers
        time.sleep(2)

        # Publicações de teste
        mensagens = [
            (pub_1, TOPIC_1, "PUB_1 -> Temperatura: 24.5 C"),
            (pub_2, TOPIC_2, "PUB_2 -> Umidade: 60%"),
            (pub_1, TOPIC_1, "PUB_1 -> Temperatura: 24.8 C"),
            (pub_2, TOPIC_2, "PUB_2 -> Umidade: 58%"),
        ]

        for publisher, topico, texto in mensagens:
            info = publisher.publish(topico, payload=texto, qos=1)
            info.wait_for_publish(timeout=5)
            time.sleep(0.5)

        # Tempo extra para garantir o recebimento das últimas mensagens
        time.sleep(2)

    except KeyboardInterrupt:
        print("\nEncerrando teste...")
    finally:
        # Encerramento limpo: desconecta e para a thread de rede de cada cliente
        for c in clientes:
            c.disconnect()
            c.loop_stop()


if __name__ == "__main__":
    main()