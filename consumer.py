from kafka import KafkaConsumer
import json
import fastavro
import io

with open('schema.avsc', 'r') as f:
    avro_schema = json.loads(f.read())

parsed_schema = fastavro.parse_schema(avro_schema)	
	
def deserialize_avro(data, schema):
    bytes_reader = io.BytesIO(data)
    return fastavro.schemaless_reader(bytes_reader, schema)

consumer = KafkaConsumer(
    'output-data',
    bootstrap_servers=['localhost:9092'],
    #value_deserializer=lambda m: json.loads(m.decode('utf-8')),
	value_deserializer=lambda m: deserialize_avro(m, parsed_schema),
    auto_offset_reset='earliest',
    consumer_timeout_ms=10000
)

count = 0
for message in consumer:
    data = message.value
    print(f"? {data['first_name']}, {data['last_name']}, {data['age']}")
    count += 1

print(f"Всего записей прошло фильтр: {count}")