# pyflow - lab 3

Silnik wykonawczy dla workflowu opartego o DAG. Dostępne są wykonanie
synchroniczne (`run`) oraz asynchroniczne (`async_run`).

## API

Funkcja zadania ma postać `function(inputs, params)`. `inputs` zawiera wyniki
bezpośrednich zależności, a `params` konfigurację zadania.

```python
from pyflow import Task, Workflow, run

workflow = Workflow()
workflow.add_task(Task("first", lambda inputs, params: 2))
workflow.add_task(
    Task("second", lambda inputs, params: inputs["first"] + params["value"],
         dependencies={"first"}, params={"value": 3})
)

result = run(workflow)
assert result.outputs["second"] == 5
print(result.report())
```

`RunResult` zawiera `outputs`, `task_states`, `succeeded` oraz czas całego
przebiegu. Stan zadania może być `PENDING`, `RUNNING`, `SUCCEEDED`, `FAILED`
albo `SKIPPED`; stan zawiera także wynik, błąd, liczbę prób i czas wykonania.

Po ostatecznym błędzie silnik stosuje politykę fail-fast między warstwami:
zadanie jest oznaczane `FAILED`, pozostałe zadania `SKIPPED`, a
`TaskExecutionError` jest zgłaszany z oryginalnym wyjątkiem jako przyczyną.
Wynik częściowego przebiegu jest dostępny jako `exception.result`.

## Wykonanie asynchroniczne

`async_run(workflow, max_concurrency=4)` uruchamia zadania z tej samej
warstwy współbieżnie, a kolejną warstwę dopiero po zakończeniu bieżącej.
Funkcje asynchroniczne są oczekiwane, a synchroniczne uruchamiane przez
`asyncio.to_thread`. Wynik synchronicznego callable'a, który jest awaitable
(np. wrapper dekoratora), również zostaje oczekiwany.

Zadanie może ustawić `retries` (dodatkowe próby, domyślnie `0`) i `timeout`
(limit sekund dla pojedynczej próby albo `None`). Retry używa exponential
backoffu `base_delay * 2**attempt`; parametr `base_delay=0` pozwala testować
bez oczekiwania. Błędy konfiguracji workflowu nie są ponawiane. Cancellation
jest propagowane i nie jest zamieniane na błąd zadania. Timeout synchronicznej
funkcji przerywa oczekiwanie silnika, ale nie może zatrzymać już działającego
wątku.

## Przykład CSV

Przykład `examples/csv_workflow.py` wykonuje przepływ CSV -> czyszczenie ->
agregacja -> JSON bez dostępu do sieci.

## Instalacja i testy

Wymagany Python 3.11+. Tworzenie środowiska i instalacja pakietu:

```bash
python -m venv .venv
.venv\Scripts\activate
pip install -e .[dev]
pytest
```
