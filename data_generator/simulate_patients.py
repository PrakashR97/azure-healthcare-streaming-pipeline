import time
import json
import random
import uuid
from datetime import datetime
from azure.eventhub import EventHubProducerClient, EventData

# Unga Event Hub data-ingest-policy connection string
CONNECTION_STR = os.environ["EVENTHUB_CONNECTION_STRING"]
EVENTHUB_NAME = "patient-admissions"


def generate_patient_event():
    event_types = ["ADMISSION", "DISCHARGE", "TRANSFER"]
    diagnoses = ["COVID-19", "Diabetes", "Hypertension", "Fracture", "Flu"]
    
    return {
        "event_id": str(uuid.uuid4()),
        "patient_id": f"PAT-{random.randint(1000, 9999)}",
        "hospital_id": f"HOSP-{random.randint(1, 5)}",
        "event_type": random.choice(event_types),
        "diagnosis_code": random.choice(diagnoses),
        "claim_amount": round(random.uniform(100.0, 5000.0), 2),
        "event_timestamp": datetime.utcnow().isoformat() + "Z"
    }

def send_events():
    producer = EventHubProducerClient.from_connection_string(
        conn_str=CONNECTION_STR, 
        eventhub_name=EVENTHUB_NAME
    )
    
    with producer:
        print("Starting real-time data stream... Press Ctrl+C to stop.")
        while True:
            event_data_batch = producer.create_batch()
            for _ in range(3):
                patient_data = generate_patient_event()
                event_data_batch.add(EventData(json.dumps(patient_data)))
                print(f"Sent: {patient_data['patient_id']} | {patient_data['event_type']} | {patient_data['diagnosis_code']}")
            
            producer.send_batch(event_data_batch)
            time.sleep(2)

if __name__ == "__main__":
    send_events()