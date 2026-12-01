# PyFlow

PyFlow to mały silnik workflow oparty na DAG-u. Udostępnia synchroniczne i
asynchroniczne API oraz CLI do walidacji, planowania i uruchamiania workflowów.

## Instalacja

Wymagany jest Python 3.11 lub nowszy. Użytkownik może zainstalować pakiet
lokalnie poleceniem:

```bash
python -m pip install .
```

W trybie deweloperskim, wraz z testami:

```bash
python -m pip install -e ".[dev]"
python -m pytest
```

## CLI

Plik workflowu jest modułem Pythona zawierającym funkcję `build_workflow()`,
która zwraca obiekt `Workflow`. Przykładowy moduł znajduje się w
`examples/csv_workflow.py`.

```bash
pyflow --help
pyflow validate examples/csv_workflow.py
pyflow plan examples/csv_workflow.py
pyflow run examples/csv_workflow.py --max-concurrency 4
```

Te same polecenia można uruchomić bez instalowania entry pointu przez
`python -m pyflow`. Opcja `--verbose` dopisuje diagnostykę do logów, np.
`pyflow run examples/csv_workflow.py --verbose`. Błąd definicji lub ładowania
workflowu kończy się kodem `2`, a nieudane wykonanie kodem `1`; sukces zwraca
`0`. Domyślny komunikat błędu jest krótki, a szczegóły diagnostyczne są
logowane na poziomie DEBUG w trybie verbose.

## Definicja workflowu i API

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

Każde zadanie dodaje się do `Workflow` jako `Task(name, function)`.
Zależności przekazuje się w `dependencies`, a konfigurację zadania w `params`.
Workflow musi być acykliczny i wszystkie zależności muszą wskazywać
zarejestrowane zadania.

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

## Przykład CSV -> JSON

`examples/csv_workflow.py` wykonuje przepływ CSV -> czyszczenie i walidacja ->
agregacja -> JSON bez dostępu do sieci. Dane wejściowe są w
`examples/records.csv`, a oczekiwany wynik w `examples/report.json`. Uruchom
przykład z katalogu głównego repozytorium poleceniem:

```bash
pyflow run examples/csv_workflow.py
```

## Testy

```bash
python -m pytest
```

Testy CLI wywołują publiczną funkcję wejściową bez dostępu do sieci i nie
porównują dokładnych czasów wykonania.

## Architektura i ograniczenia

Workflow przechowuje zadania i ich zależności, a moduł grafu wylicza
deterministyczne porządki i warstwy. Wykonawca synchroniczny zachowuje proste
wykonanie sekwencyjne; wykonawca asynchroniczny używa warstw i semafora, by
ograniczyć współbieżność. CLI ładuje moduł definicji bez dodatkowych zależności.

Wykonanie jest lokalne i synchroniczne lub asynchroniczne w obrębie jednego
procesu; projekt nie zapewnia trwałego przechowywania wyników ani wykonania
rozproszonego. Timeout anuluje oczekiwanie na zadanie asynchroniczne, ale nie
może zatrzymać synchronicznej funkcji, która już działa w wątku.
