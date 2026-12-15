# configgen – jeden plik YAML do ustawiania systemu

Wszystkie parametry agentów, tryb pracy, adresy maszyn i ustawienia benchmarków są w jednym pliku `deploy/config.yaml`. Narzędzie uzupełnia brakujące wartości domyślnymi z kodu, sprawdza całość i generuje wszystko, co trzeba wgrać i uruchomić. Kod agentów i dispatchera się nie zmienia, nadal czytają zmienne środowiskowe.

## Użycie (na VM, w katalogu repozytorium)

```
cp deploy/config.example.yaml deploy/config.yaml     # raz, potem tylko edycja
go run ./tools/configgen                             # sprawdza config i generuje deploy/generated/
bash deploy/generated/build.sh                       # buduje programy na Raspberry Pi
SSH_PASS=<hasło pi> bash deploy/generated/deploy.sh  # wgrywa agentów i restartuje usługę
```

Po zmianie parametru (np. `claim_window`) wystarczy powtórzyć te trzy komendy.

Benchmarki na tych samych ustawieniach:

```
set -a; . deploy/generated/bench.env; set +a
TASK_CMD="..." ./bench/run_b3.sh
```

| Flaga | Domyślnie | Co robi |
| --- | --- | --- |
| `-config` | `deploy/config.yaml` | plik YAML lub JSON |
| `-out` | `deploy/generated` | folder wynikowy (nadpisywany przy każdym uruchomieniu) |
| `-check` | `false` | tylko sprawdza config, nic nie zapisuje |

`deploy/config.yaml` i `deploy/generated/` są w `.gitignore`, bo zawierają hasło do brokera.

## Plik konfiguracyjny

Pełny przykład ze wszystkimi parametrami i ich domyślnymi wartościami jest w `deploy/config.example.yaml`. Wymagane jest tylko `id` każdego klastra, a do wgrywania także `host`. Najkrótszy config:

```yaml
broker: {host: 192.168.1.120}
clusters:
  - {id: rpi-1, host: 192.168.1.100}
  - {id: rpi-2, host: 192.168.1.110}
```

Wartości są brane po kolei z:
1. domyślnych z kodu (`pkg/protocol`, `internal/config`, `internal/objective`, `internal/model`),
2. sekcji globalnych (`mode`, `broker`, `dispatcher`, `agent`, w tym `agent.scoring` dla wyboru funkcji celu `reliability` / `legacy`, wag, rozmiaru okna `success_window_size` i stałych Laplace'a `laplace_alpha`, `laplace_beta`),
3. sekcji danego klastra (`clusters[].mode`, `clusters[].agent`), więc jeden klaster może mieć np. `allow_local_execution: false` albo inną funkcję celu w `agent.scoring.objective`.

Tryby:

| `mode` | Program na Raspberry | Co jest generowane |
| --- | --- | --- |
| `distributed` (domyślnie, też `decentralized`) | `distributed_agent` (Etap II, DRAB) | agenci ze wszystkimi parametrami DRAB |
| `centralized` | `centralized_agent` (Etap I, licytację prowadzi dispatcher) | agenci + dispatcher |

## Co sprawdza

Błędy (nic nie zostanie wygenerowane):
- nieznany tryb, strategia albo architektura,
- literówka w nazwie parametru, np. `biding_window`,
- powtórzone `id` klastra albo `id` ze znakami, które psują tematy MQTT (`/`, `+`, `#`, spacja),
- czasy równe 0 lub ujemne i `max_attempts` < 1. Sam agent w takiej sytuacji po cichu bierze wartość domyślną, a tu widać to od razu.

Ostrzeżenia:
- klastry w różnych trybach (agent centralny i rozproszony się nie dogadają),
- `broker.host` ustawiony na `localhost`, czyli agenci na Raspberry nie połączą się z brokerem,
- klaster bez `host` (pomijany przez `deploy.sh` i `bench.env`),
- parametry DRAB, które się wykluczają, np. `queue_timeout` krótszy niż `bidding_window`.

## Wynik

```
deploy/generated/
├── resolved.yaml                  # pełna konfiguracja, wszystkie wartości wpisane
├── build.sh                       # buduje programy i kopiuje je do folderów maszyn
├── deploy.sh                      # wgrywa agentów na Raspberry Pi i restartuje usługę
├── bench.env                      # MODE, WORKERS, DISPATCHER, BROKER (z hasłem MQTT) dla bench/
├── rpi-1/
│   ├── agent.env                  # zmienne środowiskowe agenta
│   ├── k8s-mqtt-agent.service     # usługa systemd (czyta agent.env)
│   └── agent                      # binarka właściwego programu, po build.sh
├── rpi-2/ ...
└── dispatcher/                    # tylko w trybie centralized
    ├── dispatcher.env
    ├── run.sh                     # start w tle z logiem dispatcher.log
    └── dispatcher-bin             # binarka, po build.sh
```

`deploy.sh` dla każdego klastra zatrzymuje usługę `k8s-mqtt-agent`, usuwa folder `k8s-mqtt-agent.service.d` (jego ustawienia nadpisałyby wygenerowaną konfigurację), kopiuje binarkę, `agent.env` i plik usługi do `install_dir` i uruchamia usługę od nowa. Hasło z `SSH_PASS` służy do ssh i sudo, tak jak w `bench/common.sh`.

Hasło w `MQTT_BROKER` jest zapisane jako `%40` zamiast `@`. W pliku `agent.env` nie trzeba podwajać `%`, bo systemd nie rozwija tam znaków `%` (w przeciwieństwie do linii `Environment=` w samym pliku usługi).

W trybie `centralized` dispatcher uruchamia się na VM komendą `bash deploy/generated/dispatcher/run.sh`.

## Testy

```
go test ./tools/configgen
```
