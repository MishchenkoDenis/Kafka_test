import json
from confluent_kafka import Consumer

server = "127.0.0.1:9092"
TOPIC = "Transaction"

consumer = Consumer({
        "bootstrap.servers": server,
        "client.id": "consumer_1",
        "broker.address.family": "v4",
        "group.id": "transactionGroup",
        "auto.offset.reset": "earliest"
}
)


def main():
    consumer.subscribe([TOPIC])
    try:
        while(True):
            massage = consumer.poll(1.0)
            if massage is  None:
                continue
            elif massage.error():
                print(f"Ошибка: {massage.error()}")
                continue    
            else:
                massage_2 = json.loads(
                massage.value().decode("utf-8")
                )
                print(massage_2)
                print(f"Consumer: 1")
                print(f"Partition: {massage.partition()}")
                print(f"Offset: {massage.offset()}")
                print("-" * 50)
            
    except KeyboardInterrupt:
        print("Остановка консьюмера")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
