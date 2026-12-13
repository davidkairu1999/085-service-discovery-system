"""Run the fixed local registry, service instances or an actual discovery client."""

import argparse
import asyncio
import json
import os
import socket

from .models import Configuration, DiscoveryError


def validate_listener(fd, port):
    duplicate = None
    try:
        duplicate = os.dup(fd)
        with socket.socket(fileno=duplicate) as listener:
            duplicate = None
            if (
                listener.family != socket.AF_INET
                or listener.getsockopt(socket.SOL_SOCKET, socket.SO_TYPE) != socket.SOCK_STREAM
                or listener.getsockname() != ("127.0.0.1", port)
            ):
                raise DiscoveryError("invalid_listener", 422)
            listener.listen(32)
    except (OSError, TypeError, ValueError) as error:
        raise DiscoveryError("invalid_listener", 422) from error
    finally:
        if duplicate is not None:
            os.close(duplicate)


async def command_client(configuration, request):
    from .client import Client

    async with Client(configuration) as client:
        value = await (client.request() if request else client.discover())
        return value.model_dump()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    subs = parser.add_subparsers(dest="command", required=True)
    for name in ("registry", "instance", "discover", "request"):
        command = subs.add_parser(name)
        command.add_argument("--registry-port", type=int, required=True)
        command.add_argument("--alpha-port", type=int, required=True)
        command.add_argument("--beta-port", type=int, required=True)
        if name in ("registry", "instance"):
            command.add_argument("--fd", type=int, help=argparse.SUPPRESS)
        if name == "instance":
            command.add_argument("--instance", choices=("alpha", "beta"), required=True)
            command.add_argument("--lease-report-fd", type=int, help=argparse.SUPPRESS)
    args = parser.parse_args()
    try:
        configuration = Configuration(args.registry_port, args.alpha_port, args.beta_port)
        if args.command in ("discover", "request"):
            print(
                json.dumps(
                    asyncio.run(command_client(configuration, args.command == "request")), indent=2
                )
            )
            return
        import uvicorn

        from .api import instance_app, registry_app

        port = (
            configuration.registry_port
            if args.command == "registry"
            else configuration.alpha_port
            if args.instance == "alpha"
            else configuration.beta_port
        )
        if args.fd is not None:
            if args.fd < 3:
                raise DiscoveryError("invalid_listener", 422)
            validate_listener(args.fd, port)
        app = (
            registry_app(configuration)
            if args.command == "registry"
            else instance_app(configuration, args.instance, report_fd=args.lease_report_fd)
        )
        uvicorn.run(
            app,
            host="127.0.0.1",
            port=port,
            fd=args.fd,
            loop="asyncio",
            http="h11",
            ws="none",
            workers=1,
            access_log=False,
            log_level="warning",
            timeout_graceful_shutdown=2,
            limit_concurrency=16,
            timeout_keep_alive=1,
            backlog=32,
        )
    except DiscoveryError as error:
        parser.exit(1, json.dumps({"status": "FAIL", "error": error.code}) + "\n")


if __name__ == "__main__":
    main()
