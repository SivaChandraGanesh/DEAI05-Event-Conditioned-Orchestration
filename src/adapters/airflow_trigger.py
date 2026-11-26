"""Optional real Apache Airflow REST API (v1) trigger adapter for DEAI-05.

Uses Python standard-library networking (``urllib`` / ``json`` / ``base64``)
so core models and engine modules retain zero third-party dependencies.
Targets pinned Apache Airflow ``2.10.5`` REST API v1 endpoints:
  - ``GET  /api/v1/health``
  - ``GET  /api/v1/dags/{dag_id}``
  - ``POST /api/v1/dags/{dag_id}/dagRuns``
  - ``GET  /api/v1/dags/{dag_id}/dagRuns/{dag_run_id}``
  - ``GET  /api/v1/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances``
"""

from __future__ import annotations

import base64
from dataclasses import dataclass, field
import http.client
import json
import math
import os
import socket
from typing import Any, Callable, Dict, List, Mapping, Optional, Tuple
from types import MappingProxyType
import urllib.error
import urllib.parse
import urllib.request


AIRFLOW_TARGET_VERSION = "2.10.5"
AIRFLOW_API_VERSION = "v1"

ENV_AIRFLOW_URL = "DEAI05_AIRFLOW_URL"
ENV_AIRFLOW_USER = "DEAI05_AIRFLOW_USER"
ENV_AIRFLOW_PASSWORD = "DEAI05_AIRFLOW_PASSWORD"
ENV_AIRFLOW_DAG_ID = "DEAI05_AIRFLOW_DAG_ID"
ENV_AIRFLOW_DAG_MAP = "DEAI05_AIRFLOW_DAG_MAP"
ENV_AIRFLOW_TIMEOUT = "DEAI05_AIRFLOW_TIMEOUT_SECONDS"


class AirflowTriggerError(RuntimeError):
    """Base error raised when Airflow DAG-run submission cannot be confirmed."""


class AirflowConfigurationError(AirflowTriggerError, ValueError):
    """Raised when Airflow URL, credentials, timeout, or DAG mapping is invalid."""


class AirflowAuthenticationError(AirflowTriggerError):
    """Raised on HTTP 401/403 authentication or authorization failures."""


class AirflowDagNotFoundError(AirflowTriggerError):
    """Raised when the configured DAG does not exist in Airflow (HTTP 404)."""


class AirflowPausedDagError(AirflowTriggerError):
    """Raised when the target DAG is paused and ``fail_on_paused=True``."""


class AirflowMetadataConflictError(AirflowTriggerError):
    """Raised when an existing Airflow DAG run with ``dag_run_id`` has mismatched metadata."""


class AirflowDispatchTimeoutError(AirflowTriggerError):
    """Raised when Airflow times out and post-timeout run verification could not confirm creation."""


class AirflowUnavailableError(AirflowTriggerError):
    """Raised when Airflow is unreachable or returns unexpected server errors."""


def _redact_url_userinfo(url: str) -> str:
    """Strip any embedded userinfo from URLs before formatting errors/logs."""
    try:
        parsed = urllib.parse.urlsplit(url)
        if parsed.username is not None or parsed.password is not None:
            host = parsed.hostname or ""
            port = f":{parsed.port}" if parsed.port is not None else ""
            return urllib.parse.urlunsplit(
                (parsed.scheme, f"<redacted>@{host}{port}", parsed.path, "", "")
            )
    except Exception:
        pass
    return url


@dataclass(frozen=True)
class AirflowTriggerConfig:
    """Validated immutable configuration for ``AirflowTriggerAdapter``."""

    base_url: str
    username: str = field(repr=False)
    password: str = field(repr=False)
    dag_id: Optional[str] = None
    dag_mapping: Mapping[str, str] = field(default_factory=dict)
    timeout_seconds: float = 10.0
    fail_on_paused: bool = True

    def __post_init__(self) -> None:
        if not isinstance(self.base_url, str) or not self.base_url.strip():
            raise AirflowConfigurationError("Airflow base_url must be a non-empty URL.")
        cleaned_url = self.base_url.strip().rstrip("/")
        parsed = urllib.parse.urlsplit(cleaned_url)
        if parsed.scheme not in ("http", "https") or not parsed.netloc:
            raise AirflowConfigurationError(
                f"Airflow base_url must use http:// or https://, got {_redact_url_userinfo(self.base_url)!r}."
            )
        if parsed.username is not None or parsed.password is not None:
            raise AirflowConfigurationError(
                "Do not embed credentials directly in base_url; pass username and password separately."
            )
        object.__setattr__(self, "base_url", cleaned_url)

        if not isinstance(self.username, str) or not self.username.strip():
            raise AirflowConfigurationError("Airflow username must be a non-empty string.")
        if not isinstance(self.password, str) or self.password == "":
            raise AirflowConfigurationError("Airflow password must be a non-empty string.")

        if self.dag_id is not None:
            if not isinstance(self.dag_id, str) or not self.dag_id.strip():
                raise AirflowConfigurationError("Airflow dag_id must be a non-empty string when set.")
            object.__setattr__(self, "dag_id", self.dag_id.strip())

        if not isinstance(self.dag_mapping, Mapping):
            raise AirflowConfigurationError("Airflow dag_mapping must be a mapping.")
        cleaned_map: Dict[str, str] = {}
        for k, v in self.dag_mapping.items():
            if not isinstance(k, str) or not k.strip() or not isinstance(v, str) or not v.strip():
                raise AirflowConfigurationError(
                    f"Invalid Airflow dag_mapping entry: {k!r} -> {v!r}."
                )
            cleaned_map[k.strip()] = v.strip()
        object.__setattr__(self, "dag_mapping", MappingProxyType(cleaned_map))

        if (
            isinstance(self.timeout_seconds, bool)
            or not isinstance(self.timeout_seconds, (int, float))
            or not math.isfinite(self.timeout_seconds)
            or self.timeout_seconds <= 0.0
        ):
            raise AirflowConfigurationError(
                f"Airflow timeout_seconds must be a finite positive number, got {self.timeout_seconds!r}."
            )
        object.__setattr__(self, "timeout_seconds", float(self.timeout_seconds))

    def resolve_dag_id(self, pipeline_name: str) -> str:
        """Resolve the Airflow ``dag_id`` mapped to ``pipeline_name``."""
        mapped = self.dag_mapping.get(pipeline_name) or self.dag_id
        if not mapped:
            raise AirflowConfigurationError(
                f"No Airflow dag_id configured for pipeline '{pipeline_name}'."
            )
        return mapped

    @classmethod
    def from_env(
        cls,
        *,
        base_url: Optional[str] = None,
        username: Optional[str] = None,
        password: Optional[str] = None,
        dag_id: Optional[str] = None,
        dag_mapping: Optional[Mapping[str, str]] = None,
        timeout_seconds: Optional[float] = None,
        fail_on_paused: bool = True,
    ) -> "AirflowTriggerConfig":
        """Construct ``AirflowTriggerConfig`` from explicit values or environment variables."""
        resolved_url = base_url if base_url is not None else os.environ.get(ENV_AIRFLOW_URL, "")
        resolved_user = username if username is not None else os.environ.get(ENV_AIRFLOW_USER, "")
        resolved_pass = password if password is not None else os.environ.get(ENV_AIRFLOW_PASSWORD, "")
        resolved_dag = dag_id if dag_id is not None else os.environ.get(ENV_AIRFLOW_DAG_ID)

        if dag_mapping is not None:
            resolved_map: Mapping[str, str] = dag_mapping
        else:
            raw_map = os.environ.get(ENV_AIRFLOW_DAG_MAP)
            if raw_map:
                try:
                    parsed_map = json.loads(raw_map)
                except json.JSONDecodeError as exc:
                    raise AirflowConfigurationError(
                        f"{ENV_AIRFLOW_DAG_MAP} must be valid JSON object."
                    ) from exc
                if not isinstance(parsed_map, dict):
                    raise AirflowConfigurationError(
                        f"{ENV_AIRFLOW_DAG_MAP} must decode to a JSON object."
                    )
                resolved_map = parsed_map
            else:
                resolved_map = {}

        if timeout_seconds is not None:
            resolved_timeout = timeout_seconds
        else:
            raw_to = os.environ.get(ENV_AIRFLOW_TIMEOUT)
            if raw_to is not None:
                try:
                    resolved_timeout = float(raw_to)
                except ValueError as exc:
                    raise AirflowConfigurationError(
                        f"Invalid {ENV_AIRFLOW_TIMEOUT} value: {raw_to!r}."
                    ) from exc
            else:
                resolved_timeout = 10.0

        return cls(
            base_url=resolved_url,
            username=resolved_user,
            password=resolved_pass,
            dag_id=resolved_dag,
            dag_mapping=resolved_map,
            timeout_seconds=resolved_timeout,
            fail_on_paused=fail_on_paused,
        )


@dataclass(frozen=True)
class AirflowTriggerResult:
    """Structured result returned by ``AirflowTriggerAdapter.trigger_with_details()``."""

    dag_id: str
    dag_run_id: str
    state: str
    reconciled_existing: bool
    conf: Dict[str, Any]


HttpTransport = Callable[
    [str, str, Dict[str, str], Optional[bytes], float],
    Tuple[int, Dict[str, Any]],
]


def _default_urllib_transport(
    method: str,
    url: str,
    headers: Dict[str, str],
    body: Optional[bytes],
    timeout_seconds: float,
) -> Tuple[int, Dict[str, Any]]:
    """Standard-library HTTP JSON transport over ``urllib.request`` with bounded timeout."""
    req = urllib.request.Request(url=url, data=body, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout_seconds) as resp:
            raw_text = resp.read().decode("utf-8", errors="replace")
            payload = json.loads(raw_text) if raw_text.strip() else {}
            return int(resp.status), payload
    except urllib.error.HTTPError as exc:
        raw_text = exc.read().decode("utf-8", errors="replace")
        try:
            payload = json.loads(raw_text) if raw_text.strip() else {}
        except json.JSONDecodeError:
            payload = {"detail": raw_text[:200]}
        return int(exc.code), payload
    except (TimeoutError, socket.timeout) as exc:
        raise AirflowDispatchTimeoutError(
            f"Airflow HTTP {method} request timed out after {timeout_seconds:.1f}s "
            f"calling {_redact_url_userinfo(url)}."
        ) from exc
    except urllib.error.URLError as exc:
        if isinstance(exc.reason, (TimeoutError, socket.timeout)):
            raise AirflowDispatchTimeoutError(
                f"Airflow HTTP {method} request timed out after {timeout_seconds:.1f}s "
                f"calling {_redact_url_userinfo(url)}."
            ) from exc
        raise AirflowUnavailableError(
            f"Cannot connect to Airflow at {_redact_url_userinfo(url)}: {type(exc.reason).__name__}."
        ) from exc
    except http.client.HTTPException as exc:
        raise AirflowUnavailableError(
            f"Airflow HTTP protocol error calling {_redact_url_userinfo(url)}: {type(exc).__name__}."
        ) from exc


class AirflowTriggerAdapter:
    """Idempotent Apache Airflow REST API v1 trigger adapter.

    Maps each DEAI-05 logical ``run_id`` directly to Airflow ``dag_run_id``.
    On HTTP 409 Conflict, timeout, or ambiguous 5xx server response, queries
    ``GET /api/v1/dags/{dag_id}/dagRuns/{dag_run_id}`` and verifies ``dag_id``,
    ``dag_run_id``, and ``conf`` metadata before confirming acceptance.
    """

    def __init__(
        self,
        config: AirflowTriggerConfig,
        *,
        transport: Optional[HttpTransport] = None,
    ) -> None:
        self._config = config
        self._transport = transport or _default_urllib_transport
        self._last_result: Optional[AirflowTriggerResult] = None

    @property
    def config(self) -> AirflowTriggerConfig:
        return self._config

    @property
    def last_result(self) -> Optional[AirflowTriggerResult]:
        return self._last_result

    def _auth_headers(self, *, has_body: bool = False) -> Dict[str, str]:
        token = base64.b64encode(
            f"{self._config.username}:{self._config.password}".encode("utf-8")
        ).decode("ascii")
        headers = {
            "Accept": "application/json",
            "Authorization": f"Basic {token}",
        }
        if has_body:
            headers["Content-Type"] = "application/json"
        return headers

    def _endpoint(self, path: str) -> str:
        return f"{self._config.base_url}/api/{AIRFLOW_API_VERSION}{path}"

    def _request_json(
        self,
        method: str,
        path: str,
        payload: Optional[Dict[str, Any]] = None,
    ) -> Tuple[int, Dict[str, Any]]:
        url = self._endpoint(path)
        body = json.dumps(payload, separators=(",", ":"), ensure_ascii=True).encode("utf-8") if payload is not None else None
        headers = self._auth_headers(has_body=body is not None)
        status, parsed = self._transport(
            method, url, headers, body, self._config.timeout_seconds
        )
        if not isinstance(parsed, dict):
            raise AirflowUnavailableError(
                f"Unexpected non-object JSON response from Airflow endpoint {path} (HTTP {status})."
            )
        return status, parsed

    def check_health(self) -> Dict[str, Any]:
        """Inspect ``GET /api/v1/health`` to check Airflow scheduler and metadatabase status."""
        status, data = self._request_json("GET", "/health")
        if status in (401, 403):
            raise AirflowAuthenticationError(
                f"Airflow authentication rejected by /health (HTTP {status})."
            )
        if status != 200:
            raise AirflowUnavailableError(
                f"Airflow health check failed with HTTP {status}."
            )
        return data

    def get_dag(self, dag_id: str) -> Dict[str, Any]:
        """Fetch DAG metadata via ``GET /api/v1/dags/{dag_id}``."""
        encoded_dag = urllib.parse.quote(dag_id, safe="")
        status, data = self._request_json("GET", f"/dags/{encoded_dag}")
        if status in (401, 403):
            raise AirflowAuthenticationError(
                f"Airflow authentication/authorization failed inspecting DAG '{dag_id}' (HTTP {status})."
            )
        if status == 404:
            raise AirflowDagNotFoundError(
                f"Airflow DAG '{dag_id}' does not exist (HTTP 404)."
            )
        if status != 200:
            raise AirflowUnavailableError(
                f"Unexpected HTTP {status} inspecting Airflow DAG '{dag_id}'."
            )
        return data

    def get_dag_run(self, dag_id: str, dag_run_id: str) -> Optional[Dict[str, Any]]:
        """Fetch DAG run metadata via ``GET /api/v1/dags/{dag_id}/dagRuns/{dag_run_id}``."""
        encoded_dag = urllib.parse.quote(dag_id, safe="")
        encoded_run = urllib.parse.quote(dag_run_id, safe="")
        status, data = self._request_json("GET", f"/dags/{encoded_dag}/dagRuns/{encoded_run}")
        if status in (401, 403):
            raise AirflowAuthenticationError(
                f"Airflow authentication failed retrieving DAG run '{dag_run_id}' (HTTP {status})."
            )
        if status == 404:
            return None
        if status != 200:
            raise AirflowUnavailableError(
                f"Unexpected HTTP {status} retrieving Airflow DAG run '{dag_id}/{dag_run_id}'."
            )
        return data

    def get_task_instances(self, dag_id: str, dag_run_id: str) -> List[Dict[str, Any]]:
        """Retrieve task instances for a triggered DAG run."""
        encoded_dag = urllib.parse.quote(dag_id, safe="")
        encoded_run = urllib.parse.quote(dag_run_id, safe="")
        status, data = self._request_json(
            "GET", f"/dags/{encoded_dag}/dagRuns/{encoded_run}/taskInstances"
        )
        if status in (401, 403):
            raise AirflowAuthenticationError(
                f"Airflow authentication failed reading taskInstances (HTTP {status})."
            )
        if status != 200:
            raise AirflowUnavailableError(
                f"Unexpected HTTP {status} retrieving taskInstances for '{dag_id}/{dag_run_id}'."
            )
        raw_items = data.get("task_instances", [])
        if not isinstance(raw_items, list):
            raise AirflowUnavailableError("Unexpected task_instances response shape.")
        return raw_items

    @staticmethod
    def build_expected_conf(
        pipeline_name: str,
        run_id: str,
        dataset_versions: Dict[str, str],
        *,
        partition_key: Optional[str] = None,
        trigger_key: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Build deterministic correlation payload transmitted in Airflow ``dag_run.conf``."""
        return {
            "pipeline_name": pipeline_name,
            "logical_run_id": run_id,
            "dataset_versions": {str(k): str(v) for k, v in sorted(dataset_versions.items())},
            "partition_key": partition_key,
            "trigger_key": trigger_key,
        }

    def _verify_dag_run_record(
        self,
        record: Dict[str, Any],
        *,
        expected_dag_id: str,
        expected_run_id: str,
        expected_conf: Dict[str, Any],
    ) -> AirflowTriggerResult:
        actual_dag = record.get("dag_id")
        actual_run = record.get("dag_run_id")
        actual_conf = record.get("conf")
        actual_state = str(record.get("state") or "unknown")

        if actual_dag != expected_dag_id or actual_run != expected_run_id:
            raise AirflowMetadataConflictError(
                f"Airflow DAG run mismatch: expected dag={expected_dag_id!r}, "
                f"run_id={expected_run_id!r}; got dag={actual_dag!r}, run_id={actual_run!r}."
            )

        if not isinstance(actual_conf, dict):
            raise AirflowMetadataConflictError(
                f"Existing Airflow DAG run '{expected_run_id}' lacks matching conf metadata."
            )

        for key in ("pipeline_name", "logical_run_id", "dataset_versions", "partition_key"):
            if actual_conf.get(key) != expected_conf.get(key):
                raise AirflowMetadataConflictError(
                    f"Existing Airflow DAG run '{expected_run_id}' has conflicting '{key}' metadata: "
                    f"expected={expected_conf.get(key)!r}, actual={actual_conf.get(key)!r}."
                )

        if expected_conf.get("trigger_key") is not None:
            if actual_conf.get("trigger_key") != expected_conf.get("trigger_key"):
                raise AirflowMetadataConflictError(
                    f"Existing Airflow DAG run '{expected_run_id}' has conflicting 'trigger_key' metadata."
                )

        return AirflowTriggerResult(
            dag_id=expected_dag_id,
            dag_run_id=expected_run_id,
            state=actual_state,
            reconciled_existing=True,
            conf=dict(actual_conf),
        )

    def _reconcile_existing_or_raise(
        self,
        *,
        dag_id: str,
        run_id: str,
        expected_conf: Dict[str, Any],
        trigger_error: Optional[AirflowTriggerError],
    ) -> AirflowTriggerResult:
        """Query existing DAG run after 409 Conflict or ambiguous timeout/5xx outcome."""
        try:
            existing = self.get_dag_run(dag_id, run_id)
        except AirflowTriggerError as verify_exc:
            if trigger_error is not None:
                raise type(trigger_error)(
                    f"{trigger_error} Verification lookup also failed: {verify_exc}"
                ) from verify_exc
            raise

        if existing is None:
            if trigger_error is not None:
                raise trigger_error
            raise AirflowUnavailableError(
                f"Airflow reported conflict for '{dag_id}/{run_id}' but GET returned HTTP 404."
            )

        return self._verify_dag_run_record(
            existing,
            expected_dag_id=dag_id,
            expected_run_id=run_id,
            expected_conf=expected_conf,
        )

    def trigger_with_details(
        self,
        pipeline_name: str,
        run_id: str,
        dataset_versions: Dict[str, str],
        *,
        partition_key: Optional[str] = None,
        trigger_key: Optional[str] = None,
    ) -> AirflowTriggerResult:
        """Submit or idempotently reconcile a DAG run with structured details."""
        dag_id = self._config.resolve_dag_id(pipeline_name)
        dag_meta = self.get_dag(dag_id)
        if self._config.fail_on_paused and bool(dag_meta.get("is_paused", False)):
            raise AirflowPausedDagError(
                f"Airflow DAG '{dag_id}' is currently paused (is_paused=true); "
                f"refusing trigger so logical run '{run_id}' stays PENDING."
            )

        expected_conf = self.build_expected_conf(
            pipeline_name,
            run_id,
            dataset_versions,
            partition_key=partition_key,
            trigger_key=trigger_key,
        )
        encoded_dag = urllib.parse.quote(dag_id, safe="")
        request_body = {
            "dag_run_id": run_id,
            "conf": expected_conf,
        }

        try:
            status, resp_data = self._request_json(
                "POST", f"/dags/{encoded_dag}/dagRuns", payload=request_body
            )
        except AirflowDispatchTimeoutError as timeout_exc:
            result = self._reconcile_existing_or_raise(
                dag_id=dag_id,
                run_id=run_id,
                expected_conf=expected_conf,
                trigger_error=timeout_exc,
            )
            self._last_result = result
            return result
        except AirflowUnavailableError as unavail_exc:
            result = self._reconcile_existing_or_raise(
                dag_id=dag_id,
                run_id=run_id,
                expected_conf=expected_conf,
                trigger_error=unavail_exc,
            )
            self._last_result = result
            return result

        if status in (200, 201):
            verified = self._verify_dag_run_record(
                resp_data,
                expected_dag_id=dag_id,
                expected_run_id=run_id,
                expected_conf=expected_conf,
            )
            result = AirflowTriggerResult(
                dag_id=verified.dag_id,
                dag_run_id=verified.dag_run_id,
                state=verified.state,
                reconciled_existing=False,
                conf=verified.conf,
            )
            self._last_result = result
            return result

        if status == 409:
            result = self._reconcile_existing_or_raise(
                dag_id=dag_id,
                run_id=run_id,
                expected_conf=expected_conf,
                trigger_error=None,
            )
            self._last_result = result
            return result

        if status in (401, 403):
            raise AirflowAuthenticationError(
                f"Airflow rejected DAG run trigger for '{dag_id}' (HTTP {status})."
            )
        if status == 404:
            raise AirflowDagNotFoundError(
                f"Airflow DAG '{dag_id}' was not found on trigger (HTTP 404)."
            )
        if status >= 500:
            result = self._reconcile_existing_or_raise(
                dag_id=dag_id,
                run_id=run_id,
                expected_conf=expected_conf,
                trigger_error=AirflowUnavailableError(
                    f"Airflow server error HTTP {status} triggering '{dag_id}/{run_id}'."
                ),
            )
            self._last_result = result
            return result

        raise AirflowUnavailableError(
            f"Unexpected Airflow response HTTP {status} triggering '{dag_id}/{run_id}'."
        )

    def trigger(
        self,
        pipeline_name: str,
        run_id: str,
        dataset_versions: Dict[str, str],
        *,
        partition_key: Optional[str] = None,
        trigger_key: Optional[str] = None,
    ) -> str:
        """Orchestrator-compatible trigger entry point returning a deterministic summary string."""
        res = self.trigger_with_details(
            pipeline_name,
            run_id,
            dataset_versions,
            partition_key=partition_key,
            trigger_key=trigger_key,
        )
        prefix = (
            "AIRFLOW_DAG_RUN_RECONCILED"
            if res.reconciled_existing
            else "AIRFLOW_DAG_RUN_TRIGGERED"
        )
        return f"{prefix}:dag_id={res.dag_id}:dag_run_id={res.dag_run_id}:state={res.state}"


__all__ = [
    "AIRFLOW_API_VERSION",
    "AIRFLOW_TARGET_VERSION",
    "AirflowAuthenticationError",
    "AirflowConfigurationError",
    "AirflowDagNotFoundError",
    "AirflowDispatchTimeoutError",
    "AirflowMetadataConflictError",
    "AirflowPausedDagError",
    "AirflowTriggerAdapter",
    "AirflowTriggerConfig",
    "AirflowTriggerError",
    "AirflowTriggerResult",
    "AirflowUnavailableError",
    "ENV_AIRFLOW_DAG_ID",
    "ENV_AIRFLOW_DAG_MAP",
    "ENV_AIRFLOW_PASSWORD",
    "ENV_AIRFLOW_TIMEOUT",
    "ENV_AIRFLOW_URL",
    "ENV_AIRFLOW_USER",
    "HttpTransport",
]

