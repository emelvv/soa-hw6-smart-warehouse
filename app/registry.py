"""Small Schema Registry client using the standard Confluent Avro wire format."""

import io
import json
import struct
from pathlib import Path

import fastavro
import requests


SCHEMA_DIR = Path(__file__).resolve().parent.parent / "schemas"
SCHEMA_FILES = {
    "received_v1": ("warehouse.ProductReceived", "product_received_v1.avsc"),
    "received_v2": ("warehouse.ProductReceived", "product_received_v2.avsc"),
    "warehouse_event": ("warehouse.WarehouseEvent", "warehouse_event.avsc"),
}


class Registry:
    def __init__(self, url: str):
        self.url = url.rstrip("/")
        self.http = requests.Session()
        self.schemas: dict[int, dict] = {}
        self.ids: dict[str, int] = {}

    def _request(self, method: str, path: str, **kwargs):
        response = self.http.request(method, self.url + path, timeout=10, **kwargs)
        response.raise_for_status()
        return response.json()

    def register_all(self) -> dict[str, int]:
        self._request(
            "PUT", "/config/warehouse.ProductReceived", json={"compatibility": "BACKWARD"}
        )
        for name, (subject, filename) in SCHEMA_FILES.items():
            schema_text = (SCHEMA_DIR / filename).read_text(encoding="utf-8")
            data = self._request(
                "POST", f"/subjects/{subject}/versions",
                json={"schema": schema_text, "schemaType": "AVRO"},
            )
            schema_id = int(data["id"])
            self.ids[name] = schema_id
            self.schemas[schema_id] = fastavro.parse_schema(json.loads(schema_text))
        return dict(self.ids)

    def encode(self, schema_name: str, event: dict) -> bytes:
        schema_id = self.ids[schema_name]
        output = io.BytesIO()
        output.write(struct.pack(">BI", 0, schema_id))
        fastavro.schemaless_writer(output, self.schemas[schema_id], event)
        return output.getvalue()

    def decode(self, payload: bytes) -> dict:
        if len(payload) < 5 or payload[0] != 0:
            raise ValueError("payload is not Confluent Avro wire format")
        schema_id = struct.unpack(">I", payload[1:5])[0]
        schema = self.schemas.get(schema_id)
        if schema is None:
            try:
                data = self._request("GET", f"/schemas/ids/{schema_id}")
            except requests.HTTPError as exc:
                if exc.response is not None and exc.response.status_code == 404:
                    raise ValueError(f"unknown Avro schema ID {schema_id}") from exc
                raise
            schema = fastavro.parse_schema(json.loads(data["schema"]))
            self.schemas[schema_id] = schema
        event = fastavro.schemaless_reader(io.BytesIO(payload[5:]), schema)
        if schema_id == self.ids.get("received_v1"):
            # Writer V1 had no supplier_id. Its V2 reader default is null.
            event["supplier_id"] = None
        elif schema_id == self.ids.get("received_v2"):
            # V2 carries the actual supplier_id and it is retained in history.
            event.setdefault("supplier_id", None)
        else:
            event.setdefault("supplier_id", None)
        event.setdefault("to_zone_id", None)
        event.setdefault("order_id", None)
        event.setdefault("items", None)
        return event
