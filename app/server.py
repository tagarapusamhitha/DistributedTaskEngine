import argparse

import uvicorn

from app.config import settings


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the DistributedTaskEngine API")
    parser.add_argument(
        "--reload",
        action="store_true",
        help="Enable the development reloader; forces a single process",
    )
    args = parser.parse_args()
    uvicorn.run(
        "app.main:app",
        host=settings.api_host,
        port=settings.api_port,
        workers=1 if args.reload else settings.api_workers,
        reload=args.reload,
    )


if __name__ == "__main__":
    main()
