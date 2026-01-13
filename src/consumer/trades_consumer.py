import logging

from src.consumer.trades.config import TradeConsumerConfig
from src.consumer.trades.consumer import AlpacaTradesConsumer
from src.tools.loggin_utils import configure_logging

configure_logging()

logger = logging.getLogger(__name__)


def run(topics: list[str]) -> None:
    config = TradeConsumerConfig.from_env()
    config.validate()
    config.log_effective(logger)
    consumer = AlpacaTradesConsumer(config)
    consumer.run(topics)


if __name__ == "__main__":
    run([TradeConsumerConfig.trades_topic])
