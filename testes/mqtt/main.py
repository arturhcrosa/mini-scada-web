import paho.mqtt.client as mqtt
from paho.mqtt.enums import CallbackAPIVersion
import time

def main():

    ENDERECO_BROKER = "localhost"
    PORTA_BROKER = 1883

    sensor_temperatura = Cliente_MQTT("sensor de temperatura")
    sensor_umidade = Cliente_MQTT("sensor de umidade")
    clienteA = Cliente_MQTT("A")
    clienteB = Cliente_MQTT("B")
    clienteC = Cliente_MQTT("C")

    sensor_temperatura.conectar(ENDERECO_BROKER, PORTA_BROKER)
    sensor_umidade.conectar(ENDERECO_BROKER, PORTA_BROKER)
    clienteA.conectar(ENDERECO_BROKER, PORTA_BROKER)
    clienteB.conectar(ENDERECO_BROKER, PORTA_BROKER)
    clienteC.conectar(ENDERECO_BROKER, PORTA_BROKER)

    clienteA.inscrever("estufa/temperatura", 1)
    clienteB.inscrever("estufa/umidade", 1)
    clienteC.inscrever("estufa/#", 1)

    time.sleep(1)

    clienteC.publicar("estufa", "Eu vejo tudo MUAHAHAHA", 1)
    sensor_temperatura.publicar("estufa/temperatura", "23 C°", 1)
    sensor_umidade.publicar("estufa/umidade", "67%", 1)

    time.sleep(10)

    sensor_temperatura.desconectar()
    sensor_umidade.desconectar()
    clienteA.desconectar()
    clienteB.desconectar()
    clienteC.desconectar()

    time.sleep(1)


class Cliente_MQTT():

    """Cria um cliente MQTT usando a biblioteca paho-mqtt. Os callbacks
    foram criados com base na documentação oficial completa.
    """

    def __init__(self, client_name: str):
        self.name = client_name
        self.client = mqtt.Client(CallbackAPIVersion.VERSION2)
        self.client.on_connect = self._connect_callback
        self.client.on_connect_fail = self._connect_fail_callback
        self.client.on_disconnect = self._disconnect_callback
        self.client.on_message = self._message_callback
        self.client.on_publish = self._publish_callback
        self.client.on_subscribe = self._subscribe_callback
        self.client.on_unsubscribe = self._unsubscribe_callback

    def _connect_callback(self, client, userdata, connect_flags, reason_code, properties):
        if reason_code == 0:
            print(f"Sucesso: cliente {self.name} conectou ao broker.")
        elif reason_code == 1:
            print(f"Falha: conexão do cliente {self.name} recusada. Motivo: versão do protocolo incorreta.")
        elif reason_code == 2:
            print(f"Falha: conexão do cliente {self.name} recusada. Motivo: identificador do cliente inválido.")
        elif reason_code == 3:
            print(f"Falha: conexão do cliente {self.name} recusada. Motivo: servidor indisponível.")
        elif reason_code == 4:
            print(f"Falha: conexão do cliente {self.name} recusada. Motivo: usuário ou senha rejeitados pelo broker.")
        elif reason_code == 5:
            print(f"Falha: conexão do cliente {self.name} recusada. Motivo: conexão não autorizada pelo broker.")
        else:
            print(f"Falha: conexão do cliente {self.name} recusada. Motivo: desconhecido (reason_code = {reason_code}).")

    def _connect_fail_callback(self, client, userdata):
        print(f"Erro na conexão TCP entre o cliente {self.name} e o broker.")

    def _disconnect_callback(self, client, userdata, disconnect_flags, reason_code, properties):
        if reason_code == 0:
            print(f"Sucesso: cliente {self.name} desconectou do broker.")
        else:
            print(f"Falha: cliente {self.name} perdeu a conexão com o broker (reason_code = {reason_code}).")

    def _message_callback(self, client, userdata, message):
        print(
            f"""Aviso: cliente {self.name} recebeu uma mensagem (QoS = {message.qos}): """
            f"""[tópico: {message.topic}, mensagem: {message.payload.decode('utf-8', errors='replace')}]."""
        )

    def _publish_callback(self, client, userdata, mid, reason_code, properties):
        print(f"Sucesso: broker confirmou uma publicação do cliente {self.name}.")

    def _subscribe_callback(self, client, userdata, mid, reason_code_list, properties):
        print(f"Sucesso: inscrição do cliente {self.name} confirmada ({reason_code_list[-1]}).")

    def _unsubscribe_callback(self, client, userdata, mid, reason_code_list, properties):
        print(f"Sucesso: cliente {self.name} removeu uma inscrição ({reason_code_list[-1]}).")

    def conectar(self, broker_host: str, broker_port: int):
        self.client.connect(broker_host, broker_port)
        self.client.loop_start()

    def desconectar(self):
        self.client.disconnect()
        self.client.loop_stop()

    def inscrever(self, topic: str, qos: int):
        """QoS = Quality of Service

            QoS 0: PUBLISH (emissor envia, mas a entrega não é garantida)

            QoS 1: PUBLISH, PUBACK (é confirmada a chegada do pacote no receptor)

            QoS 2: PUBLISH, PUBREC, PUBREL, PUBCOMP (garante entrega única de pacote no receptor)
        """
        if (qos in [0, 1, 2]):
            self.client.subscribe(topic, qos)
        else:
            print(f"Falha: não foi possível inscrever o cliente {self.name} no tópico {topic}. Motivo: QoS inválido.")

    def publicar(self, topic: str, payload: str, qos: int):
        """QoS = Quality of Service

            QoS 0: PUBLISH (emissor envia, mas a entrega não é garantida)

            QoS 1: PUBLISH, PUBACK (é confirmada a chegada do pacote no receptor)

            QoS 2: PUBLISH, PUBREC, PUBREL, PUBCOMP (garante entrega única de pacote no receptor)
        """        
        if qos in [0, 1, 2]:
            try:
                self.client.publish(topic, payload, qos)
            except ValueError:
                print(f"Falha: cliente {self.name} não conseguiu publicar no tópico {topic}. Motivo: fila de envio cheia.")
            except RuntimeError:
                print(f"Falha: cliente {self.name} não conseguiu publicar no tópico {topic}. Motivo: desconhecido.")
        else:
            print(
                f"""Falha: não foi possível publicar a mensagem do cliente {self.name} no tópico {topic}. """ 
                """Motivo: QoS inválido."""
            )



if __name__ == "__main__":
    main()