import datetime

import requests
from airflow.sdk import dag, task, PokeReturnValue, BaseHook
import pendulum

@dag(
    dag_id='flightdeck_pipeline_dag',
    start_date=pendulum.datetime(2025, 11, 16, tz="UTC"),
    schedule="0 1 * * *",
    catchup=False,
    tags=['flightdeck', 'etl'],
)
def flightdeck_pipeline_dag():

    @task.sensor(poke_interval=30, timeout=300)
    def is_api_available() -> PokeReturnValue:
        import requests
        url = "https://auth.opensky-network.org/auth/realms/opensky-network/"
        r = requests.get(url)
        if r.status_code == 200:
            condition = True
        else:
            condition = False

        return PokeReturnValue(is_done=condition)

    @task
    def get_opensky_token():
        conn = BaseHook.get_connection("opensky_oauth")
        CLIENT_ID = conn.login
        CLIENT_SECRET = conn.password

        if not CLIENT_ID or not CLIENT_SECRET:
            raise ValueError("OpenSky CLIENT_ID or CLIENT_SECRET are not set in 'opensky_oauth' connection.")

        TOKEN_URL = "https://auth.opensky-network.org/auth/realms/opensky-network/protocol/openid-connect/token"
        headers = {"Content-Type": "application/x-www-form-urlencoded"}
        payload = {
            "grant_type": "client_credentials",
            "client_id": CLIENT_ID,
            "client_secret": CLIENT_SECRET
        }

        response = requests.post(TOKEN_URL, headers=headers, data=payload, timeout=10)
        response.raise_for_status()
        access_token = response.json().get("access_token")

        if not access_token:
            raise ValueError("OpenSky access token is invalid.")

        print("Successfully obtained access token!")
        return access_token

    @task
    def extract_raw_flights(access_token: str):
        pass

    @task
    def transform_and_enrich_data():
        pass

    @task
    def load_dimensions():
        pass

    @task
    def load_facts():
        pass

    @task
    def data_validation():
        pass

    is_api_available()
    get_opensky_token()

flightdeck_pipeline_dag()