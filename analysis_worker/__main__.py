"""Run the Analysis Worker as a RabbitMQ consumer."""

import logging
from functools import partial

from dotenv import load_dotenv

from shared.mq import consume_queue, publish_message
from shared.s3 import S3Storage
from shared.schemas import QUEUE_ANALYSIS_JOBS, AnalysisJobMessage

from .jobs import process_analysis_job
from .llm import PROJECT_ENV_FILE, create_analysis_model


def main() -> None:
    load_dotenv(PROJECT_ENV_FILE)
    storage = S3Storage()
    model = create_analysis_model()
    publish = partial(publish_message, confirm_delivery=True)
    handler = partial(process_analysis_job, storage=storage, publish=publish, model=model)
    consume_queue(QUEUE_ANALYSIS_JOBS, AnalysisJobMessage, handler, max_retries=0)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
