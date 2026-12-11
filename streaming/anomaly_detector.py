"""
=========================================================
SPEED LAYER: DETECTOR DE ANOMALÍAS EN TIEMPO REAL
=========================================================
Este módulo implementa la Speed Layer de la Arquitectura Lambda.

- Consume datos en tiempo real desde Kafka.
- Utiliza un modelo de Machine Learning (Isolation Forest) desde MLflow.
- Implementa una VENTANA DESLIZANTE para análisis continuo.
- Provee inmediatez en la detección de eventos críticos.
"""

import json
import os
import time
import pandas as pd
import numpy as np
import mlflow
import mlflow.sklearn
from mlflow.tracking import MlflowClient
import psycopg2
from kafka import KafkaConsumer
from collections import deque
from dotenv import load_dotenv

# Cargar variables de entorno
load_dotenv()

# --- CONFIGURACIÓN ---
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
TOPIC_INPUT = os.getenv("KAFKA_TOPIC_RAW", "ecg_raw")
MLFLOW_URI = os.getenv("MLFLOW_URI", "http://localhost:5001")
DB_CONFIG = {
    "host": os.getenv("DB_HOST", "localhost"),
    "port": os.getenv("DB_PORT", "5432"),
    "dbname": os.getenv("DB_NAME", "medical_iot"),
    "user": os.getenv("DB_USER", "admin"),
    "password": os.getenv("DB_PASSWORD", "admin")
}

# Parámetros del modelo
WINDOW_SIZE = 100  # Debe coincidir con el entrenamiento en batch/train_model.py

# Cada cuántas muestras se ejecuta la inferencia. El modelo evalúa una ventana
# de WINDOW_SIZE y cada predicción cuesta ~7-8 ms; hacerlo en cada muestra a
# 100 Hz hace que el detector no siga el ritmo del sensor y su atraso crezca
# hasta que Grafana deja de ver datos en su ventana "now-5m".
# Con este valor se infiere a ~10 Hz, suficiente para detectar anomalías que
# persisten en la ventana, y se siguen insertando TODAS las muestras en la BD.
INFERENCE_STRIDE = max(1, int(os.getenv("INFERENCE_STRIDE", "10")))

# --- GESTIÓN DE MODELO ---
def load_latest_model():
    print(f"[SPEED LAYER] Conectando a MLflow en {MLFLOW_URI}...")
    mlflow.set_tracking_uri(MLFLOW_URI)
    model_name = "model_ecg"
    
    try:
        client = MlflowClient(tracking_uri=MLFLOW_URI)
        # Buscar dinámicamente la versión más reciente del modelo registrado
        registered_versions = client.get_latest_versions(model_name)
        
        if registered_versions:
            highest_version = max(int(v.version) for v in registered_versions)
            model_uri = f"models:/{model_name}/{highest_version}"
            print(f"Detectada versión más reciente en MLflow: v{highest_version}")
        else:
            model_uri = f"models:/{model_name}/latest"
            
        model = mlflow.sklearn.load_model(model_uri)
        print(f"✅ Modelo '{model_name}' cargado exitosamente desde MLflow ({model_uri}).")
        return model
        
    except Exception as e:
        # Fallback a versión 1 si get_latest_versions falla pero el artefacto existe
        try:
            fallback_uri = f"models:/{model_name}/1"
            model = mlflow.sklearn.load_model(fallback_uri)
            print(f"✅ Modelo '{model_name}' (v1) cargado mediante fallback directo.")
            return model
        except Exception:
            pass
            
        print(f"⚠️ No se pudo cargar el modelo desde MLflow: {e}")
        print("Falla crítica: Asegúrate de haber ejecutado el entrenamiento primero (batch/train_model.py).")
        return None

# --- GESTIÓN DE BASE DE DATOS OPTIMIZADA ---
class DatabaseManager:
    """Gestiona una conexión persistente reutilizable a PostgreSQL con auto-reconexión"""

    def __init__(self, config):
        self.config = config
        self.conn = None
        self.intentos_reconexion = 0

    def get_connection(self):
        """Devuelve una conexión abierta. Si se perdió, la restablece automáticamente."""
        if self.conn is not None and self.conn.closed == 0:
            return self.conn

        self.intentos_reconexion += 1
        print(f"[DB] Conexión perdida o no establecida. "
              f"Reconectando a PostgreSQL (intento {self.intentos_reconexion})...")
        try:
            self.conn = psycopg2.connect(**self.config)
            print(f"[DB] Conexión a PostgreSQL restablecida correctamente.")
        except Exception as e:
            self.conn = None
            print(f"[DB] No se pudo establecer conexión con PostgreSQL: {e}")
            raise
        return self.conn

    def init_table(self):
        try:
            conn = self.get_connection()
            with conn.cursor() as cur:
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS cardiac_anomalies (
                        id SERIAL PRIMARY KEY,
                        patient_id VARCHAR(50),
                        timestamp TIMESTAMP,
                        ecg_value FLOAT,
                        is_anomaly BOOLEAN
                    );
                """)
            conn.commit()
            print("✅ Tabla 'cardiac_anomalies' verificada/inicializada en PostgreSQL.")
        except Exception as e:
            print(f"⚠️ Advertencia al inicializar tabla en DB: {e}")
            if self.conn:
                try:
                    self.conn.close()
                except Exception:
                    pass
                self.conn = None

    def save_anomaly(self, patient_id, timestamp, ecg_value, is_anomaly):
        try:
            conn = self.get_connection()  # reconecta automáticamente si la conexión se perdió
            with conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO cardiac_anomalies (patient_id, timestamp, ecg_value, is_anomaly)
                    VALUES (%s, %s, %s, %s)
                """, (patient_id, timestamp, ecg_value, is_anomaly))
            conn.commit()
        except Exception as e:
            print(f"Error guardando en DB: {e}")
            # Resetear la conexión si se interrumpió el socket TCP para forzar reconexión
            if self.conn:
                try:
                    self.conn.close()
                except Exception:
                    pass
            self.conn = None
            raise  # el bucle principal lo registra y continúa con el siguiente mensaje

    def close(self):
        if self.conn and not self.conn.closed:
            try:
                self.conn.close()
            except Exception:
                pass

# --- PROCESAMIENTO STREAMING ---
def run_anomaly_detector():
    model = load_latest_model()
    if not model:
        return

    # Inicializar gestor persistente de DB y crear tabla si no existe
    db = DatabaseManager(DB_CONFIG)
    db.init_table()

    print(f"[SPEED LAYER] Escuchando stream en {TOPIC_INPUT}...")
    
    try:
        consumer = KafkaConsumer(
            TOPIC_INPUT,
            bootstrap_servers=[KAFKA_BROKER],
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='latest' # En la Speed Layer nos interesa lo más reciente
        )
    except Exception as e:
        print(f"❌ Error conectando a Kafka: {e}")
        db.close()
        return

    # Diccionario para mantener ventanas deslizantes por paciente
    # Permite escalar a múltiples sensores simultáneos
    patient_buffers = {}
    # Muestras transcurridas desde la última inferencia de cada paciente
    patient_infer_counters = {}

    try:
        for message in consumer:
            try:
                data = message.value
                p_id = data['patient_id']
                val = data['ecg_value']
                ts = data['timestamp']

                if p_id not in patient_buffers:
                    patient_buffers[p_id] = deque(maxlen=WINDOW_SIZE)
                    patient_infer_counters[p_id] = 0
                
                # Agregar a la ventana deslizante
                patient_buffers[p_id].append(val)

                # Cuando la ventana está llena, guardamos la muestra y, según el
                # stride, ejecutamos la inferencia sobre la ventana actual.
                if len(patient_buffers[p_id]) == WINDOW_SIZE:
                    patient_infer_counters[p_id] += 1
                    is_anomaly = False

                    if patient_infer_counters[p_id] >= INFERENCE_STRIDE:
                        patient_infer_counters[p_id] = 0
                        # Convertir buffer a formato esperado por el modelo (1, WINDOW_SIZE)
                        input_data = np.array(list(patient_buffers[p_id])).reshape(1, -1)

                        # Predict: Isolation Forest devuelve -1 para anomalía, 1 para normal
                        prediction = model.predict(input_data)
                        is_anomaly = bool(prediction[0] == -1)

                        if is_anomaly:
                            print(f"🚨 ANOMALÍA DETECTADA | Paciente: {p_id} | Valor: {val:.4f}")
                    
                    # Guardamos TODAS las muestras para que Grafana dibuje la línea
                    # completa; solo las evaluadas pueden quedar marcadas como anomalía.
                    db.save_anomaly(p_id, ts, val, is_anomaly)
            except Exception as e:
                print(f"⚠️ Error procesando mensaje de Kafka, se continúa con el siguiente: {e}")
    except KeyboardInterrupt:
        print("\n[SPEED LAYER] Deteniendo detector...")
    finally:
        db.close()

if __name__ == "__main__":
    run_anomaly_detector()