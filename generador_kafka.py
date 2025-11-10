# generador_kafka.py
from kafka import KafkaProducer
import json
import random
import time
from datetime import datetime, timedelta

def generar_accidente():
    """Genera un registro de accidente simulado"""
    fecha = datetime.now() - timedelta(days=random.randint(0, 365))
    
    direcciones = ["Av. Reforma", "Periférico", "Calzada Guadalupe", 
                   "Eje Central", "Insurgentes", "Viaducto"]
    sentidos = ["Norte", "Sur", "Este", "Oeste"]
    implicados = ["Automóvil", "Motocicleta", "Camión", "Peatón", "Ciclista"]
    entidades = ["Policía", "Cruz Roja", "Bomberos", "Protección Civil", "Ambulancia"]
    hipotesis = ["Exceso de velocidad", "Distracción", "No guardar distancia", 
                 "Invación de carril", "Falla mecánica"]
    
    return {
        "FECHA": fecha.strftime("%Y-%m-%d"),
        "HORA": f"{random.randint(0,23):02d}:{random.randint(0,59):02d}",
        "DIRECCION": random.choice(direcciones),
        "SENTIDO_VIAL": random.choice(sentidos),
        "IMPLICADOS": random.choice(implicados),
        "FUENTE": "Streaming",
        "ENTIDADES_APOYO": random.choice(entidades),
        "HIPOTESIS": random.choice(hipotesis),
        "ESTADO_PROCEDIMIENTO": "EN PROCESO",
        "TIMESTAMP": datetime.now().isoformat()
    }

def main():
    print("=== INICIANDO GENERADOR DE DATOS KAFKA ===")
    
    # Configurar producer
    producer = KafkaProducer(
        bootstrap_servers=['localhost:9092'],
        value_serializer=lambda x: json.dumps(x).encode('utf-8')
    )

    contador = 0
    print("Generando datos de accidentes viales...")
    
    try:
        while True:
            accidente = generar_accidente()
            producer.send('accidentes-viales', accidente)
            contador += 1
            print(f"📤 Evento {contador}: {accidente['FECHA']} - {accidente['DIRECCION']} - {accidente['IMPLICADOS']}")
            time.sleep(random.uniform(2, 5))  # Espera entre 2-5 segundos
            
    except KeyboardInterrupt:
        print(f"\n🛑 Generador detenido. Total de eventos enviados: {contador}")
    except Exception as e:
        print(f"❌ Error en el generador: {e}")
    finally:
        producer.close()
        print("🔚 Conexión Kafka cerrada")

if __name__ == "__main__":
    main()
