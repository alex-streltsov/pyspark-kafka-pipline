from kafka import KafkaProducer
import json
import fastavro
import io

with open('schema.avsc', 'r') as f:
    avro_schema = json.loads(f.read())

parsed_schema = fastavro.parse_schema(avro_schema)	

def serialize_avro(data, schema):
    bytes_writer = io.BytesIO()
    fastavro.schemaless_writer(bytes_writer, schema, data)
    return bytes_writer.getvalue()
	
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    #value_serializer=lambda v: json.dumps(v).encode('utf-8')
	value_serializer=lambda v: serialize_avro(v, parsed_schema)
)

print("Ручной ввод JSON для отправки в Kafka")
print("Формат: {\"first_name\": \"Ivan\", \"last_name\": \"Ivanov\", \"age\": 25}")
print("Для выхода введите: exit")
print("-" * 70)

while True:
    user_input = input("\nВведите JSON: ").strip()
    
    if user_input.lower() == 'exit':
        print("Завершение работы...")
        break
    
    if not user_input:
        continue
    
    try:
        data = json.loads(user_input)
        producer.send('input-data', value=data)
        producer.flush()
        print(f"✓ Отправлено: {data}")
    except json.JSONDecodeError:
        print("✗ Ошибка: невалидный JSON! Попробуйте снова.")
    except Exception as e:
        print(f"✗ Ошибка отправки: {e}")

print("Готово!")