import logging
import os
import threading
import time
from datetime import datetime, timezone

import psycopg2
from psycopg2.extras import execute_values
from twelvedata import TDClient


class WebsocketPipeline:
    DB_TABLE = "crypto_ticks"
    DB_COLUMNS = ["time", "symbol", "price", "day_volume"]
    MAX_BATCH_SIZE = 10

    def __init__(self, conn):
        self.conn = conn
        self.current_batch = []
        self.insert_counter = 0
        self.stopping = False
        self.batch_lock = threading.RLock()

    def _insert_values(self, data):
        if self.conn is None or self.conn.closed:
            logging.error("Cannot insert batch: database connection is closed")
            return False

        sql = f"""
        INSERT INTO {self.DB_TABLE} ({','.join(self.DB_COLUMNS)})
        VALUES %s;"""
        try:
            with self.conn.cursor() as cursor:
                execute_values(cursor, sql, data)
            self.conn.commit()
        except psycopg2.Error:
            logging.exception("Database batch insert failed; batch retained for retry")
            try:
                self.conn.rollback()
            except psycopg2.Error:
                logging.exception("Database rollback failed")
            return False

        return True

    def _flush_batch(self):
        with self.batch_lock:
            if not self.current_batch:
                return True

            if not self._insert_values(self.current_batch):
                return False

            self.current_batch = []
            self.insert_counter += 1
            logging.info("Batch insert #%s", self.insert_counter)
            return True

    def _on_event(self, event):
        if event["event"] != "price":
            return

        timestamp = datetime.fromtimestamp(event["timestamp"], tz=timezone.utc)
        data = (timestamp, event["symbol"], event["price"], event.get("day_volume"))
        with self.batch_lock:
            if self.stopping:
                return

            self.current_batch.append(data)
            logging.info("Current batch size: %s", len(self.current_batch))
            if len(self.current_batch) >= self.MAX_BATCH_SIZE:
                self._flush_batch()

    def start(self, symbols):
        td = TDClient(apikey=os.environ["TD_API_KEY"])
        ws = td.websocket(on_event=self._on_event)
        ws.subscribe(symbols)

        try:
            ws.connect()
            while True:
                receiver = ws.event_receiver
                if receiver is not None and not receiver.is_alive():
                    logging.warning("Websocket receiver stopped; reconnecting")
                    ws.connect()

                ws.heartbeat()
                time.sleep(10)
        except KeyboardInterrupt:
            logging.info("Shutdown requested")
        finally:
            with self.batch_lock:
                self.stopping = True
            try:
                ws.disconnect()
            finally:
                self._flush_batch()


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    conn = psycopg2.connect(
        database="tsdb",
        host=os.environ["DB_HOST"],
        user="tsdbadmin",
        password=os.environ["DB_PASSWORD"],
        port=os.environ["DB_PORT"],
    )
    try:
        pipeline = WebsocketPipeline(conn)
        pipeline.start(symbols=["BTC/USD", "ETH/USD"])
    finally:
        conn.close()


if __name__ == "__main__":
    main()
