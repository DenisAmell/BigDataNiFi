"""Разворачивает поток NiFi через REST API: импорт -> параметры -> запуск.

Делает то же, что можно сделать руками в UI (см. README):
  1. импортирует группу процессоров из FLOW_FILE (если её ещё нет);
  2. записывает параметры (адреса Kafka и PostgreSQL, пароль) в parameter context;
  3. включает controller services и запускает процессоры.

Идемпотентно: уже импортированный поток не копируется, а только донастраивается и запускается.

Переменные окружения:
  NIFI_API, NIFI_USER, NIFI_PASSWORD, FLOW_FILE,
  KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC, KAFKA_GROUP_ID, JDBC_URL, JDBC_USER, JDBC_PASSWORD
"""

import json
import os
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

API = os.environ["NIFI_API"]
FLOW_FILE = os.environ["FLOW_FILE"]
PARAMETERS = {
    "kafka.bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
    "kafka.topic": os.environ["KAFKA_TOPIC"],
    "kafka.group.id": os.environ["KAFKA_GROUP_ID"],
    "jdbc.url": os.environ["JDBC_URL"],
    "jdbc.user": os.environ["JDBC_USER"],
    "jdbc.password": os.environ["JDBC_PASSWORD"],
}
SENSITIVE = {"jdbc.password"}

# у NiFi самоподписанный сертификат, создаваемый при старте контейнера
SSL_CONTEXT = ssl._create_unverified_context()
token = ""


def send(method: str, path: str, body: bytes | None = None, content_type: str = "application/json") -> bytes:
    headers = {"Content-Type": content_type}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    request = urllib.request.Request(API + path, method=method, data=body, headers=headers)
    try:
        with urllib.request.urlopen(request, context=SSL_CONTEXT, timeout=60) as response:
            return response.read()
    except urllib.error.HTTPError as exc:
        raise RuntimeError(f"{method} {path}: HTTP {exc.code}: {exc.read().decode(errors='replace')[:1000]}") from exc


def call(method: str, path: str, payload: dict | None = None) -> dict:
    body = json.dumps(payload).encode() if payload is not None else None
    return json.loads(send(method, path, body) or b"{}")


def wait(description: str, condition, timeout: int = 180, details=lambda: ""):
    """Ждёт, пока condition() вернёт истинное значение; по таймауту печатает details()."""
    deadline = time.monotonic() + timeout
    while True:
        result = condition()
        if result:
            return result
        if time.monotonic() > deadline:
            raise SystemExit(f"timeout: {description}\n{details()}".rstrip())
        time.sleep(2)


def login() -> None:
    global token
    credentials = urllib.parse.urlencode({
        "username": os.environ["NIFI_USER"], "password": os.environ["NIFI_PASSWORD"]}).encode()

    def attempt():
        try:
            return send("POST", "/access/token", credentials, "application/x-www-form-urlencoded").decode()
        except (RuntimeError, OSError) as exc:
            print(f"NiFi is not ready yet: {exc}")
            return None

    token = wait("login to NiFi", attempt)


def find_group(root_id: str, name: str) -> str | None:
    groups = call("GET", f"/process-groups/{root_id}/process-groups")["processGroups"]
    return next((g["id"] for g in groups if g["component"]["name"] == name), None)


def import_flow(root_id: str, name: str) -> str:
    """POST .../process-groups/upload — то же, что кнопка «Browse» при создании группы в UI."""
    boundary = uuid.uuid4().hex
    parts = []
    for field, value in {"groupName": name, "positionX": "0", "positionY": "0",
                         "clientId": str(uuid.uuid4())}.items():
        parts.append(f'--{boundary}\r\nContent-Disposition: form-data; name="{field}"\r\n'
                     f'Content-Type: text/plain; charset=UTF-8\r\n\r\n{value}\r\n'.encode())
    with open(FLOW_FILE, "rb") as fh:
        parts.append(f'--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="flow.json"\r\n'
                     f'Content-Type: application/json\r\n\r\n'.encode() + fh.read() + b"\r\n")
    parts.append(f"--{boundary}--\r\n".encode())
    response = send("POST", f"/process-groups/{root_id}/process-groups/upload",
                    b"".join(parts), f"multipart/form-data; boundary={boundary}")
    return json.loads(response)["id"]


def set_parameters(group_id: str) -> None:
    group = call("GET", f"/process-groups/{group_id}")
    context_id = group["component"]["parameterContext"]["id"]
    context = call("GET", f"/parameter-contexts/{context_id}")
    current = {p["parameter"]["name"]: p["parameter"].get("value")
               for p in context["component"]["parameters"]}
    # значение пароля NiFi не отдаёт, поэтому его пишем всегда, остальное — только при отличии
    changed = [{"parameter": {"name": n, "value": v, "sensitive": n in SENSITIVE}}
               for n, v in PARAMETERS.items() if n in SENSITIVE or current.get(n) != v]
    request = call("POST", f"/parameter-contexts/{context_id}/update-requests", {
        "id": context_id, "revision": context["revision"],
        "component": {"id": context_id, "parameters": changed}})["request"]
    path = f"/parameter-contexts/{context_id}/update-requests/{request['requestId']}"

    def complete():
        state = call("GET", path)["request"]
        return state if state["complete"] else None

    state = wait("update parameters", complete)
    call("DELETE", path)
    if state.get("failureReason"):
        raise SystemExit(f"parameters were not updated: {state['failureReason']}")


def services(group_id: str) -> list[dict]:
    found = call("GET", f"/flow/process-groups/{group_id}/controller-services")["controllerServices"]
    return [s["component"] for s in found if s["component"]["parentGroupId"] == group_id]


def processors(group_id: str) -> list[dict]:
    return call("GET", f"/process-groups/{group_id}/processors")["processors"]


def errors(components: list[dict]) -> str:
    return "\n".join(f"  {c['name']}: {e}" for c in components for e in c.get("validationErrors") or [])


def stop(group_id: str) -> None:
    """Параметры включённых сервисов менять нельзя. Сообщения при остановке ждут в очередях и в Kafka."""
    call("PUT", f"/flow/process-groups/{group_id}", {"id": group_id, "state": "STOPPED"})
    wait("processors to stop",
         lambda: all(p["component"]["state"] == "STOPPED"
                     and not p["status"]["aggregateSnapshot"]["activeThreadCount"]
                     for p in processors(group_id)))
    call("PUT", f"/flow/process-groups/{group_id}/controller-services",
         {"id": group_id, "state": "DISABLED"})
    wait("controller services to be disabled",
         lambda: all(s["state"] == "DISABLED" for s in services(group_id)))


def start(group_id: str) -> None:
    wait("controller services to become valid",
         lambda: all(s["validationStatus"] == "VALID" for s in services(group_id)),
         details=lambda: errors(services(group_id)))
    call("PUT", f"/flow/process-groups/{group_id}/controller-services",
         {"id": group_id, "state": "ENABLED"})
    wait("controller services to be enabled",
         lambda: all(s["state"] == "ENABLED" for s in services(group_id)))
    wait("processors to become valid",
         lambda: all(p["component"]["validationStatus"] == "VALID" for p in processors(group_id)),
         details=lambda: errors([p["component"] for p in processors(group_id)]))
    call("PUT", f"/flow/process-groups/{group_id}", {"id": group_id, "state": "RUNNING"})
    wait("processors to start",
         lambda: all(p["component"]["state"] == "RUNNING" for p in processors(group_id)))


def main() -> int:
    with open(FLOW_FILE, encoding="utf-8") as fh:
        name = json.load(fh)["flowContents"]["name"]
    login()
    root_id = call("GET", "/flow/process-groups/root")["processGroupFlow"]["id"]
    group_id = find_group(root_id, name)
    if group_id:
        print(f"flow '{name}' already exists: {group_id}, restarting it")
    else:
        group_id = import_flow(root_id, name)
        print(f"flow '{name}' imported: {group_id}")
    stop(group_id)
    set_parameters(group_id)
    print(f"parameters set: {', '.join(PARAMETERS)}")
    start(group_id)
    for p in processors(group_id):
        print(f"  {p['component']['state']:8} {p['component']['name']}")
    print("flow is running")
    return 0


if __name__ == "__main__":
    sys.exit(main())
