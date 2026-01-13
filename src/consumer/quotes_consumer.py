import logging

from src.consumer.quotes.config import QuoteConsumerConfig
from src.consumer.quotes.consumer import KafkaQuoteConsumer
from src.tools.loggin_utils import configure_logging

configure_logging()
logger = logging.getLogger(__name__)


def run(topics: list[str]) -> None:
    config = QuoteConsumerConfig.from_env()
    config.validate()
    config.log_effective(logger)
    consumer = KafkaQuoteConsumer(config)
    consumer.run(topics)


if __name__ == "__main__":
    run([QuoteConsumerConfig.quotes_topic])
