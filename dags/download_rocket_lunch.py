import json
from pathlib import Path
import requests
from requests.exceptions import ConnectionError, MissingSchema

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG


def _get_pictures():
    # Folder inside DAG folder
    dag_folder = Path(__file__).parent
    images_folder = dag_folder / "images"  # create 'images' folder
    images_folder.mkdir(parents=True, exist_ok=True)

    # Read launches.json from DAG folder
    launches_file = dag_folder / "launches.json"
    if not launches_file.exists():
        raise FileNotFoundError(f"{launches_file} not found!")


    with open(launches_file) as f:
        launches = json.load(f)
        image_urls = []
        for launch in launches["results"]:
            image_url = launch["image"]
            image_urls.append(image_url)

        for image_url in image_urls:
            try:
                response = requests.get(image_url)
                image_filename = image_url.split("/")[-1]
                target_file = images_folder / image_filename
                with open(target_file, "wb") as f:
                    f.write(response.content)
                print(f"Downloaded {image_url} to {target_file}")
            except MissingSchema:
                print(f"{image_url} appears to be an invalid URL.")
            except ConnectionError:
                raise ConnectionError(f"Could not connect to {image_url}.")


with DAG(
    dag_id="download_rocket",
    start_date=pendulum.today("UTC").add(days=-3),
    schedule='@daily'
):
    dag_folder = Path(__file__).parent

    # BashOperator downloads launches.json **into the DAG folder**
    download_launches = BashOperator(
        task_id="download_launches",
        bash_command=f"curl -o {dag_folder}/launches.json -L 'https://ll.thespacedevs.com/2.0.0/launch/upcoming'"
    )

    get_pictures = PythonOperator(
        task_id="get_pictures",
        python_callable=_get_pictures
    )

    notify = BashOperator(
        task_id="notify",
        bash_command=f'echo "There are now $(ls {dag_folder}/images | wc -l) images."'
    )

    download_launches >> get_pictures >> notify


