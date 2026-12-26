import logging

from app.database import upgrade_database
from app.logging_config import configure_logging


def main() -> None:
    configure_logging()
    logging.getLogger(__name__).info(
        "Applying database migrations.",
        extra={"event": "database.migrations_started"},
    )
    upgrade_database()
    logging.getLogger(__name__).info(
        "Database migrations completed.",
        extra={"event": "database.migrations_completed"},
    )


if __name__ == "__main__":
    main()
