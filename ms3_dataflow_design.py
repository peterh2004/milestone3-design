import argparse
import json
import math
from typing import Any, Dict

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, SetupOptions, StandardOptions


# -------- Helpers --------

def _is_missing(v: Any) -> bool:
    """Treat None, empty string, 'none', 'nan' as missing."""
    if v is None:
        return True
    if isinstance(v, str):
        s = v.strip().lower()
        if s == "" or s == "none" or s == "nan" or s == "null":
            return True
        return False
    try:
        return isinstance(v, float) and math.isnan(v)
    except Exception:
        return False


def parse_pubsub_json(msg_bytes: bytes) -> Dict[str, Any]:
    """Pub/Sub provides bytes; decode into a dict."""
    return json.loads(msg_bytes.decode("utf-8"))


def validate_required_fields(rec: Dict[str, Any]) -> bool:
    """
    Filter stage: eliminate records with missing measurements.
    Requires temperature and pressure to be present and not missing.
    """
    required = ["temperature", "pressure"]
    for k in required:
        if k not in rec or _is_missing(rec[k]):
            return False
    return True


def convert_units(rec: Dict[str, Any]) -> Dict[str, Any]:
    """
    Convert:
      P(psi) = P(kPa) / 6.895
      T(F)   = T(C) * 1.8 + 32
    Adds pressure_psi and temperature_f fields.
    """
    p_kpa = float(rec["pressure"])
    t_c = float(rec["temperature"])

    rec["pressure_psi"] = p_kpa / 6.895
    rec["temperature_f"] = (t_c * 1.8) + 32.0
    return rec


def to_pubsub_bytes(rec: Dict[str, Any]) -> bytes:
    return json.dumps(rec).encode("utf-8")


# -------- Pipeline --------

def run():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input_topic", required=True,
                        help="projects/<PROJECT>/topics/<RAW_TOPIC>")
    parser.add_argument("--output_topic", required=True,
                        help="projects/<PROJECT>/topics/<CLEAN_TOPIC>")
    known_args, pipeline_args = parser.parse_known_args()

    pipeline_options = PipelineOptions(pipeline_args)
    pipeline_options.view_as(SetupOptions).save_main_session = True
    pipeline_options.view_as(StandardOptions).streaming = True

    with beam.Pipeline(options=pipeline_options) as p:
        (
            p
            | "ReadFromPubSub" >> beam.io.ReadFromPubSub(topic=known_args.input_topic)
            | "ParseJSON" >> beam.Map(parse_pubsub_json)
            | "FilterMissing" >> beam.Filter(validate_required_fields)
            | "ConvertUnits" >> beam.Map(convert_units)
            | "ToBytes" >> beam.Map(to_pubsub_bytes)
            | "WriteToPubSub" >> beam.io.WriteToPubSub(topic=known_args.output_topic)
        )


if __name__ == "__main__":
    run()
