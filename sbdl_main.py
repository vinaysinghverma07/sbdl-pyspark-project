import os
import sys
import uuid
import traceback

from pyspark.sql.functions import struct, col, to_json

from lib import utils, ConfigLoader, utils, DataLoader, Transformations
from lib.logger import log4j

# Force Spark worker processes to use the exact python.exe from your active .venv
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


try:
    if __name__ == "__main__":
        if len(sys.argv)<3:
            print("Usage: sbdl {local,qa,prod} {load date} : Arguments are missing")
            sys.exit(-1)

        job_run_env =  sys.argv[1].upper()
        load_date = sys.argv[2]
        job_run_id = "SBDL-" + str(uuid.uuid4())

        print("Initializing SBDL Job in " + job_run_env + " Job ID: " + job_run_id)
        conf = ConfigLoader.get_config(job_run_env)
        enable_hive = True if conf["enable.hive"] == "true" else False
        hive_db = conf["hive.database"]

        print("Creating Spark Session")
        spark = utils.get_spark_session(job_run_env)

        logger = log4j(spark)

        logger.info("job_run_env: {}".format(job_run_env))
        # logger.info(f"job_run_env: {job_run_env}")
        logger.info("load_date: {}".format(load_date))
        logger.info("job_run_id: {}".format(job_run_id))
        logger.info("Initializing SBDL Job in " + job_run_env + " Job ID: " + job_run_id)
        logger.info("Created Spark Session")

        logger.info("Reading SBDL Account DF")
        accounts_df = DataLoader.read_accounts(spark, job_run_env, enable_hive, hive_db)
        contract_df = Transformations.get_contract(accounts_df)

        logger.info("Reading SBDL Party DF")
        parties_df = DataLoader.read_parties(spark, job_run_env, enable_hive, hive_db)
        relations_df = Transformations.get_relations(parties_df)

        logger.info("Reading SBDL Address DF")
        address_df = DataLoader.read_address(spark, job_run_env, enable_hive, hive_db)
        relation_address_df = Transformations.get_address(address_df)

        logger.info("Join Party Relations and Address")
        party_address_df = Transformations.join_party_address(relations_df, relation_address_df)

        logger.info("Join Account and Parties")
        data_df = Transformations.join_contract_party(contract_df, party_address_df)

        logger.info("Apply Header and create Event")
        final_df = Transformations.apply_header(spark, data_df)
        logger.info("Preparing to send data to Kafka")
        kafka_kv_df = final_df.select(col("payload.contractIdentifier.newValue").alias("key"),
                                      to_json(struct("*")).alias("value"))

        input("Press Any Key")
        # kafka_kv_df.write.format("noop").mode("overwrite").save("test_data\noop")

        # Keep it in vault or other secure place, authorize application to extract it from there
        api_key = conf["kafka.api_key"]
        api_secret = conf["kafka.api_secret"]

        kafka_kv_df.write \
            .format("kafka") \
            .option("kafka.bootstrap.servers", conf["kafka.bootstrap.servers"]) \
            .option("topic", conf["kafka.topic"]) \
            .option("kafka.security.protocol", conf["kafka.security.protocol"]) \
            .option("kafka.sasl.jaas.config", conf["kafka.sasl.jaas.config"].format(api_key, api_secret)) \
            .option("kafka.sasl.mechanism", conf["kafka.sasl.mechanism"]) \
            .option("kafka.client.dns.lookup", conf["kafka.client.dns.lookup"]) \
            .save()

        logger.info("Finished sending data to Kafka")


        logger.info("Finished creating spark session and closing it now")

except Exception as e:
    job_run_env =  sys.argv[1].upper()
    spark = utils.get_spark_session(job_run_env)
    logger = log4j(spark)
    logger.error(f"SBDL Job failed with error: {str(e)}\n{traceback.format_exc()}")
    raise
