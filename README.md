# pyflow - lab 2

Synchroniczny silnik wykonawczy dla workflowu opartego o DAG.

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
albo `SKIPPED`; stan zawiera także wynik, błąd i czas wykonania.

Po pierwszym błędzie silnik stosuje politykę fail-fast: zadanie jest oznaczane
`FAILED`, wszystkie pozostałe zadania są `SKIPPED`, a `TaskExecutionError` jest
zgłaszany z oryginalnym wyjątkiem jako przyczyną. Wynik częściowego przebiegu
jest dostępny jako `exception.result`.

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
