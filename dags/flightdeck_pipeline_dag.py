import datetime
import pandas as pd
import requests
from airflow.providers.smtp.hooks.smtp import SmtpHook
from airflow.sdk import dag, task, PokeReturnValue, BaseHook
import pendulum
from airflow.utils.email import send_email

YOUR_EMAIL_RECIPIENTS = [""]


# --- 2. DEFINE CUSTOM EMAIL CALLBACK FUNCTIONS ---

def send_failure_email(context):

    ti = context["task_instance"]
    dag_id = ti.dag_id
    task_id = ti.task_id

    log_url = ti.log_url
    exception = context.get("exception")

    subject = f"[Airflow] TASK FAILED: {dag_id}.{task_id}"
    html_content = f"""
    <h3>Task Failure Alert</h3>
    <p>A task in your DAG has failed. Please investigate.</p>
    <br>
    <p><strong>DAG:</strong> {dag_id}</p>
    <p><strong>Task:</strong> {task_id}</p>
    <p><strong>Log URL:</strong> <a href="{log_url}">Click Here for Logs</a></p>
    <br>
    <p><strong>Error:</strong></p>
    <pre><code>{exception}</code></pre>
    """

    print(f"Sending failure email for {dag_id}.{task_id}")
    send_email(
        to=YOUR_EMAIL_RECIPIENTS,
        subject=subject,
        html_content=html_content
    )


def send_success_email(context):
    ti = context["task_instance"]
    dag_id = ti.dag_id
    task_id = ti.task_id

    log_url = ti.log_url

    subject = f"[Airflow] TASK SUCCEEDED: {dag_id}.{task_id}"
    html_content = f"""
    <h3>Task Success Notification</h3>
    <p>A task in your DAG has succeeded.</p>
    <br>
    <p><strong>DAG:</strong> {dag_id}</p>
    <p><strong>Task:</strong> {task_id}</p>
    <p><strong>Log URL:</strong> <a href="{log_url}">Click Here for Logs</a></p>
    """

    print(f"Sending success email for {dag_id}.{task_id}")
    send_email(
        to=YOUR_EMAIL_RECIPIENTS,
        subject=subject,
        html_content=html_content
    )

@dag(
    dag_id='flightdeck_pipeline_dag',
    start_date=pendulum.datetime(2025, 11, 16, tz="UTC"),
    schedule="0 1 * * *",
    catchup=False,
    default_args={
        "owner": "airflow",
        "on_failure_callback": send_failure_email,
        "on_success_callback": send_success_email,
    },
    tags=['flightdeck', 'etl'],
)
def flightdeck_pipeline_dag():

    @task.sensor(poke_interval=30, timeout=300)
    def is_api_available() -> PokeReturnValue:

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
    def extract_raw_flights(access_token: str) -> list:
        today = datetime.datetime.now(datetime.timezone.utc)
        start_time = today.replace(hour=0, minute=0, second=0, microsecond=0) - datetime.timedelta(days=1)
        end_time = start_time + datetime.timedelta(days=1)

        begin_unix = int(start_time.timestamp())
        end_unix = int(end_time.timestamp())

        print(f"Step 2: Fetching flights for Airport from {start_time} to {end_time}...")

        url = f"https://opensky-network.org/api/flights/arrival"
        params = {"airport": "EGLL", "begin": begin_unix, "end": end_unix}
        headers = {"Authorization": f"Bearer {access_token}"}

        response = requests.get(url, params=params, headers=headers, timeout=30)
        response.raise_for_status()
        raw_flights_data = response.json()

        if not raw_flights_data:
            print("No flights found for this period.")
            return []

        print(f"✅ Success! Found {len(raw_flights_data)} flights.")
        return raw_flights_data

    @task
    def extract_aircraft_metadata(access_token: str, raw_flight_data: list) -> list:

        if not raw_flight_data:
            return []

        df = pd.DataFrame(raw_flight_data)
        icao_ids_to_fetch = df['icao24'].dropna().unique()

        print(f"Step 3: Found {len(icao_ids_to_fetch)} unique aircraft. Fetching metadata...")
        new_aircraft_metadata = []
        headers = {"Authorization": f"Bearer {access_token}"}

        for icao in icao_ids_to_fetch[10:20]:
            try:
                url = f"https://opensky-network.org/api/metadata/aircraft/icao/{icao}"
                response = requests.get(url, headers=headers, timeout=5)
                if response.status_code == 200:
                    new_aircraft_metadata.append(response.json())
            except requests.exceptions.RequestException as e:
                print(f"Could not fetch metadata for {icao}: {e}")

        print(f"✅ Success! Fetched metadata for {len(new_aircraft_metadata)} aircraft.")
        return new_aircraft_metadata

    @task
    def task_to_test():
        SHOULD_FAIL = False

        print(f"Testing with SHOULD_FAIL = {SHOULD_FAIL}")

        if SHOULD_FAIL:
            print("This task is set to fail deliberately.")
            raise Exception("Deliberate failure to test custom email!")
        else:
            print("This task is set to succeed.")
            return "Success! Check your email."


    # @task
    # def transform_and_enrich_data():
    #     pass
    #
    # @task
    # def load_dimensions():
    #     pass
    #
    # @task
    # def load_facts():
    #     pass
    #
    # @task
    # def data_validation():
    #     pass

    task_to_test()

    # token = is_api_available() >> get_opensky_token()
    # flight_data = extract_raw_flights(token)
    # extract_aircraft_metadata(token, flight_data)

flightdeck_pipeline_dag()