"""Serve real local API handlers on an ephemeral loopback port for Phase 4.

Created by Anton on 2026-11-30.
"""

import json
import sys
import threading
import time
from http.server import ThreadingHTTPServer
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import urlopen


def main():
    consumer, database, packages, queries = sys.argv[1:]
    if consumer == "haltewecker":
        import static_departures_api as api

        api.STATIC_DATA_ROOT = packages
        api.Handler.external_static_data = api.ExternalStaticData(packages, database=api.Database(database))
        handler = type("FixtureHandler", (api.Handler,), {"database": api.Database(database)})
    else:
        from services.routerecall_api import RouteRecallHandler, RouteRecallRepository

        handler = type("FixtureHandler", (RouteRecallHandler,), {
            "repository": RouteRecallRepository(database, Path(packages)),
        })
    with ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
        thread.start()
        responses, seconds = [], []
        try:
            for query in json.loads(queries):
                start = time.monotonic()
                try:
                    response = urlopen(f"http://127.0.0.1:{server.server_port}{query}", timeout=4)
                except HTTPError as error:
                    response = error
                with response:
                    responses.append([response.code, json.load(response)])
                seconds.append(time.monotonic() - start)
        finally:
            server.shutdown()
            thread.join()
    print(json.dumps({"responses": responses, "seconds": seconds}))


if __name__ == "__main__":
    main()
