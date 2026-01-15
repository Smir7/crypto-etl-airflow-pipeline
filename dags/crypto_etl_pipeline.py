import os
import requests
import pandas as pd
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from sqlalchemy import create_engine, text

DB_CONN = 'postgresql+psycopg2://airflow:airflow@postgres:5432/airflow'
TEMP_FILE = '/tmp/crypto_data.csv'


def extract_and_transform():
    print("Начинаю сбор данных из CoinGecko...")
    url = "https://api.coingecko.com/api/v3/simple/price"
    params = {
        'ids': 'bitcoin,ethereum,the-open-network',
        'vs_currencies': 'usd',
        'include_24hr_vol': 'true'
    }

    try:
        response = requests.get(url, params=params, timeout=10)
        response.raise_for_status()
        data = response.json()

        if not data:
            raise ValueError("API вернуло пустой ответ!")

        processed_data = []
        for coin_id, values in data.items():
            if values['usd'] <= 0:
                print(f"Warning: Некорректная цена для {coin_id}")
                continue

            processed_data.append({
                'coin_name': coin_id,
                'price_usd': values['usd'],
                'volume_24h': values['usd_24h_vol'],
                'updated_at': datetime.now()
            })

        df = pd.DataFrame(processed_data)
        df.to_csv(TEMP_FILE, index=False)
        print(f"Данные (строк: {len(df)}) сохранены во временный файл.")

    except Exception as e:
        print(f"Ошибка на этапе Extract/Transform: {e}")
        raise


def load_to_postgres():
    print("Подключение к БД и загрузка...")
    if not os.path.exists(TEMP_FILE):
        raise FileNotFoundError("Временный файл не найден!")

    engine = create_engine(DB_CONN)
    df = pd.read_csv(TEMP_FILE)

    df.to_sql('crypto_rates', engine, if_exists='append', index=False)

    with engine.begin() as conn:
        conn.execute(text("CREATE INDEX IF NOT EXISTS idx_coin_name ON crypto_rates (coin_name);"))
    print("Данные записаны, индекс проверен.")


default_args = {
    'owner': 'olga',
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
        'crypto_etl_pipeline',
        default_args=default_args,
        description='Масштабируемый ETL-пайплайн криптовалют',
        schedule_interval='*/30 * * * *',
        start_date=datetime(2025, 1, 1),
        catchup=False
) as dag:
    extract_task = PythonOperator(
        task_id='extract_and_transform',
        python_callable=extract_and_transform
    )

    load_task = PythonOperator(
        task_id='load_to_postgres',
        python_callable=load_to_postgres
    )

    extract_task >> load_task