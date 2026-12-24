"""Choosing where Pub/Sub is: the emulator or Google Cloud, and there the global or a regional endpoint.

``google.cloud`` is imported inside the functions here and in the modules that use them, so that ``show`` and
``replay --push`` start without loading gRPC.
"""

from __future__ import annotations

import os
import socket

_api_endpoint: str | None = None


def use_emulator(host: str | None) -> None:
    """Point the Pub/Sub clients at an emulator; they read PUBSUB_EMULATOR_HOST when created."""
    if host is not None:
        if not host:  # e.g. an unset shell variable; going on would mean Google Cloud
            raise ConnectionError("the emulator address is empty")
        os.environ["PUBSUB_EMULATOR_HOST"] = host


def connect(emulator: str | None) -> None:
    """Choose the emulator or Google Cloud and check that it can be used at all.

    The Pub/Sub clients keep retrying when the emulator is down or the credentials have expired, so without
    this check a command would hang for minutes and then fail with a gRPC error.
    """
    use_emulator(emulator)
    if host := os.environ.get("PUBSUB_EMULATOR_HOST"):
        _check_emulator(host)
    else:
        _check_credentials()


def _check_emulator(address: str) -> None:
    host, _, port = address.rpartition(":")
    if not host or "/" in host or not port.isdigit():
        raise ConnectionError(f"the emulator address must be HOST:PORT, got {address!r}")
    try:
        socket.create_connection((host.strip("[]"), int(port)), timeout=3).close()
    except (OSError, OverflowError) as e:
        raise ConnectionError(
            f"no Pub/Sub emulator answers at {address} ({e}); start it, or unset PUBSUB_EMULATOR_HOST"
            " to use Google Cloud"
        ) from e


def _check_credentials() -> None:
    import google.auth
    from google.auth import exceptions
    from google.auth.transport.requests import Request

    login = "run `gcloud auth application-default login`"
    try:
        credentials, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/pubsub"])
        credentials.refresh(Request())
    except exceptions.DefaultCredentialsError:
        raise PermissionError(f"no Google Cloud credentials: {login}, or pass --emulator") from None
    except exceptions.RefreshError as e:
        raise PermissionError(
            f"Google Cloud did not accept your credentials: {login} ({e.args[0]})"
        ) from None
    except exceptions.TransportError as e:
        raise ConnectionError(f"cannot reach Google Cloud: {e}") from None


def use_region(region: str | None) -> None:
    """Send the clients created from now on to the regional endpoint of ``region`` (None: the global one).

    Topics whose message storage policy enforces it in transit accept publish and pull only there.
    """
    global _api_endpoint
    _api_endpoint = f"{region}-pubsub.googleapis.com:443" if region else None


def client_options() -> dict | None:
    return {"api_endpoint": _api_endpoint} if _api_endpoint else None


def required_region(topic: str) -> str | None:
    """The region a topic's storage policy forces publish and pull into, or None if any endpoint works.

    Returns None as well when the topic cannot be read (missing, or no ``pubsub.topics.get`` permission),
    so the command goes on and reports the real error, if any, from the call that needs the topic.
    """
    from google.api_core import exceptions
    from google.cloud import pubsub_v1

    with pubsub_v1.PublisherClient(client_options=client_options()) as publisher:
        try:
            policy = publisher.get_topic(request={"topic": topic}).message_storage_policy
        except (exceptions.NotFound, exceptions.PermissionDenied):
            return None
    if policy.enforce_in_transit and policy.allowed_persistence_regions:
        return policy.allowed_persistence_regions[0]
    return None


def subscription_topic(subscription: str) -> str | None:
    """The subscription's topic, or None when it cannot be read (``roles/pubsub.subscriber`` cannot)."""
    from google.api_core import exceptions
    from google.cloud import pubsub_v1

    subscriber = pubsub_v1.SubscriberClient(client_options=client_options())
    try:
        topic = subscriber.get_subscription(request={"subscription": subscription}).topic
        return None if topic == "_deleted-topic_" else topic
    except (exceptions.NotFound, exceptions.PermissionDenied):
        return None
    finally:
        subscriber.close()
