
import logging
import time
from datetime import datetime
from zoneinfo import ZoneInfo


class ISTFormatter(logging.Formatter):

    converter = staticmethod(
        lambda timestamp: datetime.fromtimestamp(
            timestamp,
            tz=ZoneInfo("Asia/Kolkata")
        ).timetuple()
    )


def get_logger(name: str) -> logging.Logger:

    logger = logging.getLogger(name)

    if logger.handlers:
        return logger

    logger.setLevel(logging.INFO)

    handler = logging.StreamHandler()

    formatter = ISTFormatter(
        "%(asctime)s | %(levelname)s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S"
    )

    handler.setFormatter(formatter) 
    logger.addHandler(handler)

    return logger
