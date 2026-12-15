import io
import logging
import logging.config
import sys
import time

for stream in (sys.stdout, sys.stderr):
    if isinstance(stream, io.TextIOWrapper):
        stream.reconfigure(encoding="utf-8")


class FailFastStreamHandler(logging.StreamHandler):
    def handleError(self, record):
        super().handleError(record)
        sys.exit(1)


logging_configuration_dict = {
    "disable_existing_loggers": False,
    "formatters": {
        "blank": {"format": "%(message)s"},
        "simple": {
            "datefmt": "%Y-%m-%dT%H:%M:%SZ",
            "format": "%(levelname)s - %(asctime)s - %(message)s",
        },
    },
    "handlers": {
        "console": {
            "class": "logging.StreamHandler",
            "formatter": "simple",
            "level": "DEBUG",
            "stream": "ext://sys.stderr",
        },
        "console_blank_describe": {
            "()": FailFastStreamHandler,
            "formatter": "blank",
            "level": "DEBUG",
            "stream": "ext://sys.stdout",
        },
        "console_blank": {
            "class": "logging.StreamHandler",
            "formatter": "blank",
            "level": "DEBUG",
            "stream": "ext://sys.stdout",
        },
    },
    "loggers": {
        "copernicusmarine_describe_logger": {
            "handlers": ["console_blank_describe"],
            "level": "INFO",
            "propagate": False,
        },
        "copernicusmarine_blank_logger": {
            "handlers": ["console_blank"],
            "level": "INFO",
            "propagate": False,
        },
        "copernicusmarine": {
            "handlers": ["console"],
            "level": "INFO",
        },
    },
    "version": 1,
}

logging.config.dictConfig(logging_configuration_dict)
logging.Formatter.converter = time.gmtime
