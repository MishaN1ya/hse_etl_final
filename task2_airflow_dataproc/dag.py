import uuid
import datetime
from airflow import DAG
from airflow.utils.trigger_rule import TriggerRule
from airflow.providers.yandex.operators.yandexcloud_dataproc import (
    DataprocCreateClusterOperator,
    DataprocCreatePysparkJobOperator,
    DataprocDeleteClusterOperator,
)

YC_FOLDER_ID        = "b1glnb1v610hndhsn056"
YC_SUBNET_ID        = "e9b00aua99hg6vfvmeu6"
YC_ZONE             = "ru-central1-a"
YC_SA_ID            = "ajedh0cm03e24v97l0ad"
YC_SSH_PUBLIC_KEY   = "ssh-rsa AAAAB3NzaC1yc2EAAAADAQABAAABgQDRuKClP8B1bPO5Bo51LIxLq/qrRoR8Sli2x4rzAYgQWgRntukqOVMj4/IiGW4meOVXmcO4TCz+v12R4vSiv29QmO5y/Chsju75EeSpofkJoZ4cu/Arv+N5ECnn9Z8qwlBcP8QRADrBVZgO5zvzmkCz5S1LKpqd2ugNoSeDTnoFZiR6L72PeULJ36qGT3iZT+dkFa2rux20MEMFniD/MXK4VyUDP2eqwcW9Hp13FAG5qVgULoT4Ca8p97G9QBa5trPyhw4l8xg+ySNNc14dcP25J+FzL45ZMF883vJszScl3w7f2KcvZJP02ochR3lVaygw1MxSLSwX3TG7kKL2AmZxnKiR+HdgmCeqib/9atUNY6pUt7mAuJ7bcVEBLUImTcUQO5qp/vcYrefsWyMfW+4SnLa5EMkzzJnsRVS435P2vqokhigYtjDl1SW7FMMOll6l+37ZccN6tlaLkwc0HfuGqcz72MHT/BIfqzz0Bk/4oqvBsZ3ugVtlJNWIfgjPBD0= rokat@Rokat"
YC_BUCKET           = "etl-module-misha"
YC_SECURITY_GROUP   = "enptf03i31c1a8h3nm6q"
YC_DP_LOGS_BUCKET   = "etl-module-misha"
YC_CONNECTION_ID    = "yandexcloud_default"

with DAG(
    dag_id="dataproc_applications_etl",
    schedule_interval="@daily",
    start_date=datetime.datetime(2026, 5, 1),
    catchup=False,
    tags=["dataproc", "etl", "module4"],
) as dag:

    create_cluster = DataprocCreateClusterOperator(
        task_id="create_cluster",
        folder_id=YC_FOLDER_ID,
        cluster_name=f"tmp-spark-{uuid.uuid4().hex[:8]}",
        cluster_description="Temporary Spark cluster for applications ETL",
        subnet_id=YC_SUBNET_ID,
        s3_bucket=YC_DP_LOGS_BUCKET,
        service_account_id=YC_SA_ID,
        ssh_public_keys=YC_SSH_PUBLIC_KEY,
        zone=YC_ZONE,
        cluster_image_version="2.1",
        masternode_resource_preset="s3-c2-m8",
        masternode_disk_type="network-ssd",
        masternode_disk_size=50,
        computenode_resource_preset="s3-c4-m16",
        computenode_disk_type="network-ssd",
        computenode_disk_size=50,
        computenode_count=1,
        services=["HDFS", "YARN", "SPARK"],
        security_group_ids=[YC_SECURITY_GROUP],
        connection_id=YC_CONNECTION_ID,
    )

    run_spark = DataprocCreatePysparkJobOperator(
        task_id="run_pyspark",
        main_python_file_uri=f"s3a://{YC_BUCKET}/scripts/pyspark_job.py",
        args=[
            f"s3a://{YC_BUCKET}/input/applications.csv",
            f"s3a://{YC_BUCKET}/output/applications_agg",
        ],
        connection_id=YC_CONNECTION_ID,
    )

    delete_cluster = DataprocDeleteClusterOperator(
        task_id="delete_cluster",
        trigger_rule=TriggerRule.ALL_DONE,
        connection_id=YC_CONNECTION_ID,
    )

    create_cluster >> run_spark >> delete_cluster
