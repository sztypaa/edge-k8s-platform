# K8s Control Plane MQTT Agent

Agent monitorujący zdarzenia z API Kubernetes i wysyłający je w formacie JSON do zewnętrznego brokera MQTT.
Zoptymalizowany pod kątem działania na architekturze ARM64 (K3s na Raspberry Pi).

## Wymagania
- Środowisko uruchomieniowe: Kubernetes / K3s
- Broker: RabbitMQ (z wtyczką MQTT), Mosquitto lub EMQX

## Konfiguracja (Zmienne środowiskowe)
- `MQTT_BROKER` - adres serwera (np. `tcp://100.92.5.77:1883`)
- `CLUSTER_ID` - identyfikator węzła dodawany do tematu MQTT
- `KUBECONFIG` - ścieżka do autoryzacji (domyślnie InClusterConfig lub `~/.kube/config`)

## Architektura projektu

```text
edge-k8s-platform/
├── centralized_agent/         # Osobny program agenta Etapu I (współpracujący z dispatcherem: CFP, ACK/RES)
├── distributed_agent/         # Osobny program agenta Etapu II DRAB (zdecentralizowana tablica aukcyjna, bez dispatchera)
├── pkg/
│   ├── protocol/              # Wspólny protokół komunikacyjny (DTO, stałe, tematy MQTT, handler HTTP /submit)
│   ├── mqttutil/              # Wspólna konfiguracja połączeń i publikacji MQTT
│   └── envutil/               # Wspólne wczytywanie zmiennych środowiskowych
├── internal/                  # Wspólne wewnętrzne komponenty obu agentów K8s (zależne od k8s.io)
│   ├── config/                # Wspólna konfiguracja bazowa i parametry funkcji celu / okna Laplace'a
│   ├── model/                 # Modele wewnętrzne agenta (ClusterResources, ReservationTracker, ExecutionTracker)
│   ├── objective/             # Wymienne funkcje celu agenta (reliability, legacy + wstrzykiwanie własnych)
│   └── k8s/                   # Integracja z Kubernetes API (client, metrics-server, cache, pod executor)
├── dispatcher/                # Niezależny moduł licytatora
│   ├── go.mod                
│   ├── dispatcher.go          # Centralny serwer HTTP/MQTT rozstrzygający licytacje
│   └── strategy/              # Wymienne strategie licytatora (fallback ranking, re-auction)
├── tools/configgen/           # Generator konfiguracji wdrożenia z pliku YAML/JSON (deploy/config.example.yaml)
├── bench/                     # Generator obciążenia i benchmarki B1–B6 (oba tryby)
└── tests/                     # Integracyjny zestaw testowy (agent centralny; drab_test.go dla agentów rozproszonych)
```

### Przepływ działania systemu i protokół dwufazowy (Two-Phase Dispatch)
1. **Zgłoszenie zadania**: Klient wysyła `TaskCFP` przez HTTP `/submit` lub MQTT `clusterless/requests/submit`.
2. **Zapytanie ofertowe (`clusterless/auction/cfp`)**:
   - Dispatcher ogłasza aukcję. Agenci na klastrach sprawdzają stan wolnych zasobów i cache'u obrazu, publikując oferty `BidPayload` na `clusterless/auction/bids`.
3. **Wybór kandydata i protokół ACK / RES (`clusterless/execute/<CLUSTER_ID>` oraz `clusterless/auction/ack`)**:
   - Licytator typuje zwycięzcę według `Score` (opis niżej) i przesyła mu zadanie.
   - Wytypowany agent w sekcji krytycznej ponownie weryfikuje dostępność zasobów (`tryAcceptAndReserve`):
     - **Akceptacja (`ACK`)**: Klaster rezerwuje zasoby w `ReservationTracker`, wysyła `AckPayload{Status: "ACK"}` i uruchamia jednorazowy Pod.
     - **Rezygnacja (`RES`)**: W przypadku wygrania kilku aukcji równolegle i braku miejsca na kolejne zadanie, klaster natychmiast odsyła `AckPayload{Status: "RES", Reason: "..."}` bez blokowania zasobów.
4. **Wymienne strategie licytatora (cel badawczy)**:
   - **`fallback` (`RankingFallbackStrategy`, domyślna)**: Licytator generuje ranking ofert. W razie rezygnacji klastra natychmiast przekazuje zadanie kolejnemu kandydatowi z posortowanej listy.
   - **`reauction` (`ReauctionStrategy`)**: W razie rezygnacji licytator restartuje licytację (nowy CFP), dzięki czemu pobiera świeże oferty uwzględniające już nowe obciążenie klastrów.
   - Strategia jest wybierana przy uruchomieniu aplikacji i pozostaje stała w czasie jej działania. Konfiguracja odbywa się przez flagę startową CLI `-strategy` (np. `go run ./dispatcher -strategy=reauction`) lub zmienną środowiskową `DISPATCHER_STRATEGY=fallback|reauction`.
5. **Wynik zadania (`clusterless/results`)**: Po zakończeniu Poda agent zwalnia rezerwację i publikuje `TaskResult`.

### Funkcja celu (`Score`)

Funkcje celu są wydzielone w pakiecie `internal/objective` (typ `objective.Func`). W systemie dostępne są dwa wbudowane warianty przełączane w `deploy/config.yaml` (`agent.scoring.objective`) lub zmienną `OBJECTIVE_FUNCTION`: rozszerzony **`reliability`** (domyślny) oraz pierwotny **`legacy`**. Własną funkcję celu można też wstrzyknąć bezpośrednio w kodzie Go opcją konstruktora `WithObjective(fn)` (w `centralized_agent` i `distributed_agent`).

#### Wariant bazowy (`legacy`)

Każda składowa jest ułamkiem od 0 do 1, więc wynik nie zależy od wielkości klastra:

```text
cpu    = (wolne CPU - CPU zadania) / CPU klastra          (obcięte do 0..1)
mem    = (wolna pamięć - pamięć zadania) / pamięć klastra (obcięte do 0..1)
cached = 1, jeśli obraz jest już na węźle, inaczej 0

Score = 1000 * (0.4 * cpu + 0.2 * mem + 0.4 * cached)
```

Przykłady (zadanie 500m CPU, 256 MiB, klaster 4 CPU, 4 GiB):

| Klaster | Score |
| --- | --- |
| pusty, bez obrazu | 537 |
| w połowie zajęty, z obrazem | 637 |
| prawie pełny, z obrazem | 412 |

Obraz na węźle oznacza szybszy start (bez pobierania), dlatego ma dużą wagę, ale nie wygrywa z klastrem, który jest prawie pełny. Oferta zawiera też `total_cpu_milli` i `total_mem_mib`, żeby dało się sprawdzić wynik.

#### Wariant rozszerzony z niezawodnością i jakością łącza (`reliability`, domyślny)

Rozszerza wariant bazowy o dwa parametry:
1. **Jakość połączenia z brokerem (`LinkQuality`)** — stała deklarowana dla klastra przy starcie (`0 = wired`, `1 = wifi`, `2 = unstable`), przeliczana na współczynnik `linkFactor` z `[0, 1]` (domyślnie `1.0 / 0.5 / 0.0`, waga `w_link = 0.2`).
2. **Wskaźnik powodzenia (`SuccessRate`)** — każdy agent utrzymuje w pamięci okno przesuwne ostatnich `N` zadań (`ExecutionTracker` w `internal/model/history.go`) i liczy niezawodność z wygładzaniem Laplace'a:

```text
SuccessRate = (s + alpha) / (n + alpha + beta)
```

Domyślnie `alpha = 1`, `beta = 0`, więc nowy klaster (puste okno) startuje z maksymalnym `SuccessRate = 1`. Wartość spada dopiero po porażkach: do `1/2` po pierwszej, a do `1/(N+1)` przy pełnym oknie samych porażek. Klaster bez porażek zostaje na `1`.

`SuccessRate` obniżają wyłącznie faktyczne awarie po stronie klastra lub łącza: zadania niewykonane poprawnie (`Failed`, `Timeout`, `FailedToCreate`) oraz rozłączenie z brokerem MQTT po wysłaniu najlepszej oferty (odmowa `RES` / wycofanie oferty przy równoległym wyścigu o zasoby nie obniża wyniku). Agent zapisuje też na dysku log ostatnich `N` zadań, czyli tyle, ile mieści okno (`success_window_size`). Dzięki temu po restarcie odtwarza dotychczasowy stan okna zamiast startować od wartości domyślnej. Plik to `SUCCESS_HISTORY_FILE`, domyślnie `task_history.log` obok binarki agenta, czyli `<install_dir>/task_history.log`. Każdy zapis jest atomowy: plik tymczasowy, `fsync`, `rename` i `fsync` katalogu, więc po awarii lub odcięciu zasilania plik zawiera poprzedni albo nowy stan, nigdy częściowy.

Wzór końcowy (`w_sr = 0.25`, `Scale = 1000`):

```text
BaseNorm = (w_cpu * cpu + w_mem * mem + w_img * cached + w_link * linkFactor) / (w_cpu + w_mem + w_img + w_link)
Score    = Scale * ((1 - w_sr) * BaseNorm + w_sr * SuccessRate)
```

Wszystkie wagi, współczynniki jakości łącza, rozmiar okna `N` oraz stałe Laplace'a są zdefiniowane w `internal/objective/objective.go` i `internal/model/history.go` oraz konfigurowalne w `deploy/config.example.yaml` i `tools/configgen`.

## Wdrożenie fizyczne (ARM64)
Repozytorium zawiera gotową paczkę `rpi-agent-deploy.tar.gz` (binarka + usługa systemd).

1. Pobierz i rozpakuj archiwum na Raspberry Pi.
2. Nadaj uprawnienia do wykonywania: `chmod +x agent`.
3. Dostosuj zmienne środowiskowe w pliku `k8s-mqtt-agent.service`.
4. Skopiuj plik usługi do `/etc/systemd/system/`.
5. Uruchom i włącz autostart: `sudo systemctl enable --now k8s-mqtt-agent`.